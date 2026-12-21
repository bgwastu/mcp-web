use crate::sources;
use anyhow::{Context, Result, anyhow, bail, ensure};
use htmd::{
    element_handler::{Context as Place, ContextKind, Element, HandlerResult, Handlers},
    node::{Node, NodeType},
};
use reqwest::{Client, Response, Url};
use serde_json::{Value, json};
use std::{
    env,
    net::IpAddr,
    time::{Duration, Instant},
};
use tokio::sync::Semaphore;
use uuid::Uuid;

const RENDERED_HTML: &str = r#"(async () => {
    const status = performance.getEntriesByType('navigation')[0]?.responseStatus || 0;
    if (status >= 400) return { status };
    // The browser shows its own PDF viewer, whose toolbar is not the document.
    if (document.getElementById('viewerContainer')) return { pdf: true };
    if (!document.body) return null;

    let root = document.documentElement;
    if (document.body.classList.contains('notion-body')) {
        root = document.querySelector('main.notion-frame');
        const content = root?.querySelector('.notion-page-content');
        if (!content) {
            if (location.hostname !== 'app.notion.com') return null;
            const published = [...document.querySelectorAll('a.notion-link[rel~="noopener"]')]
                .find(link => link.protocol === 'https:' && link.hostname.endsWith('.notion.site'));
            return published ? { publishedUrl: published.href } : null;
        }

        // Synced blocks and database views can appear after the page content mounts.
        await new Promise(resolve => {
            const finish = () => {
                observer.disconnect();
                clearTimeout(quiet);
                clearTimeout(deadline);
                resolve();
            };
            const observer = new MutationObserver(() => {
                clearTimeout(quiet);
                quiet = setTimeout(finish, 750);
            });
            let quiet = setTimeout(finish, 750);
            const deadline = setTimeout(finish, 2500);
            observer.observe(content, { childList: true, characterData: true, subtree: true });
        });
        if (!content.isConnected) return null;
    }
    if (!(root === document.documentElement ? document.body : root).innerText.trim()) return null;

    const page = root.cloneNode(true);
    page.querySelectorAll('script,style,template,svg,iframe,noscript').forEach(node => node.remove());
    return { html: page.outerHTML, url: location.href };
})()"#;

/// A failure that no other way of reading the page can fix, so the caller reports it as is.
#[derive(Debug)]
pub struct Unreadable(pub String);
impl std::fmt::Display for Unreadable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for Unreadable {}

/// The least time a browser render needs to open a page and read it once.
const MIN_RENDER: Duration = Duration::from_secs(8);

pub struct Reader {
    pub http: Client,
    browser: Client,
    base: Url,
    slots: Semaphore,
    tabs: std::sync::Arc<Semaphore>,
    pub github_token: Option<String>,
}
fn public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v) => {
            !(v.is_private()
                || v.is_loopback()
                || v.is_link_local()
                || v.is_unspecified()
                || v.is_multicast()
                || v.is_broadcast()
                || v.octets()[0] == 0
                || (v.octets()[0] == 100 && (64..128).contains(&v.octets()[1]))
                || v.octets()[0] >= 240)
        }
        IpAddr::V6(v) => v
            .to_ipv4_mapped()
            .map_or(v.segments()[0] & 0xe000 == 0x2000, |a| {
                public_ip(IpAddr::V4(a))
            }),
    }
}
fn public_url(u: &Url) -> bool {
    matches!(u.scheme(), "http" | "https")
        && u.username().is_empty()
        && u.password().is_none()
        && u.host().is_some_and(|h| match h {
            url::Host::Domain(d) => {
                d.contains('.')
                    && !["localhost", "local", "internal"]
                        .iter()
                        .any(|x| d.trim_end_matches('.').ends_with(&format!(".{x}")))
            }
            url::Host::Ipv4(ip) => public_ip(IpAddr::V4(ip)),
            url::Host::Ipv6(ip) => public_ip(IpAddr::V6(ip)),
        })
}
/// Unwrap Google's result links and drop tracking parameters.
pub fn source_url(raw: &str) -> Result<Url> {
    let mut url = Url::parse(raw)?;
    for _ in 0..4 {
        ensure!(public_url(&url), "Invalid source URL");
        if matches!(url.host_str(), Some("google.com" | "www.google.com"))
            && url.path() == "/url"
            && let Some((_, target)) = url.query_pairs().find(|(k, v)| {
                (k == "url" || k == "q") && (v.starts_with("https://") || v.starts_with("http://"))
            })
        {
            url = Url::parse(&target)?;
            continue;
        }
        if let Some(query) = url.query() {
            let signed = url.query_pairs().any(|(k, _)| {
                matches!(
                    k.to_ascii_lowercase().as_str(),
                    "signature"
                        | "sig"
                        | "x-amz-signature"
                        | "x-goog-signature"
                        | "policy"
                        | "key-pair-id"
                )
            });
            if !signed {
                let kept: Vec<_> = query
                    .split('&')
                    .filter(|pair| {
                        let name = pair
                            .split('=')
                            .next()
                            .unwrap_or_default()
                            .to_ascii_lowercase();
                        !name.starts_with("utm_")
                            && !matches!(
                                name.as_str(),
                                "gclid"
                                    | "dclid"
                                    | "fbclid"
                                    | "msclkid"
                                    | "mc_cid"
                                    | "mc_eid"
                                    | "gbraid"
                                    | "wbraid"
                                    | "igshid"
                                    | "srsltid"
                            )
                    })
                    .collect();
                let clean = kept.join("&");
                if clean != query {
                    url.set_query((!clean.is_empty()).then_some(&clean));
                }
            }
        }
        return Ok(url);
    }
    bail!("Too many redirect wrappers")
}

pub async fn bytes(mut r: Response, max: usize) -> Result<Vec<u8>> {
    ensure!(
        r.status().is_success(),
        "Source returned HTTP {}",
        r.status()
    );
    ensure!(
        r.content_length().unwrap_or(0) <= max as u64,
        "Source exceeds the read limit"
    );
    let mut buf = Vec::new();
    while let Some(c) = r.chunk().await? {
        ensure!(buf.len() + c.len() <= max, "Source exceeds the read limit");
        buf.extend_from_slice(&c);
    }
    Ok(buf)
}
/// The items of a JSON array, or none if it is not one.
pub fn list(v: &Value) -> &[Value] {
    v.as_array().map(Vec::as_slice).unwrap_or_default()
}

pub async fn json_body(r: Response) -> Result<Value> {
    Ok(serde_json::from_slice(&bytes(r, 6_000_000).await?)?)
}
impl Reader {
    pub fn new() -> Result<Self> {
        let http = Client::builder()
            .user_agent(concat!("mcp-web/", env!("CARGO_PKG_VERSION")))
            .timeout(Duration::from_secs(18))
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        let mut headers = reqwest::header::HeaderMap::new();
        if let Ok(k) = env::var("CAMOFOX_API_KEY") {
            let mut h = reqwest::header::HeaderValue::from_str(&format!("Bearer {k}"))?;
            h.set_sensitive(true);
            headers.insert(reqwest::header::AUTHORIZATION, h);
        }
        let browser = Client::builder()
            .no_proxy()
            .default_headers(headers)
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(50))
            .build()?;
        let base = Url::parse(
            &env::var("CAMOFOX_URL").unwrap_or_else(|_| "http://127.0.0.1:9377".into()),
        )?;
        Ok(Self {
            http,
            browser,
            base,
            slots: Semaphore::new(32),
            tabs: std::sync::Arc::new(Semaphore::new(3)),
            github_token: env::var("GITHUB_TOKEN").ok().filter(|v| !v.is_empty()),
        })
    }
    pub fn url(raw: &str) -> Result<Url> {
        let u = if raw.contains("://") {
            Url::parse(raw)?
        } else {
            Url::parse(&format!("https://{raw}"))?
        };
        ensure!(public_url(&u), "Provide a public HTTP or HTTPS URL");
        Ok(u)
    }
    async fn validate(u: &Url) -> Result<()> {
        ensure!(public_url(u), "A public HTTP or HTTPS URL is required");
        if let Some(url::Host::Domain(h)) = u.host() {
            let ips: Vec<_> = tokio::time::timeout(
                Duration::from_secs(4),
                tokio::net::lookup_host((h, u.port_or_known_default().unwrap_or(443))),
            )
            .await
            .with_context(|| format!("Looking up {h} timed out"))?
            .with_context(|| format!("This server could not resolve {h}"))?
            .collect();
            ensure!(
                !ips.is_empty() && ips.iter().all(|a| public_ip(a.ip())),
                "URL must resolve to public addresses"
            );
        }
        Ok(())
    }
    pub async fn plain(&self, url: Url) -> Result<String> {
        Ok(self.plain_page(url).await?.0)
    }
    /// The page as text, and whether that text can be taken as it is: a file or plain
    /// data always can, while a page converted from HTML may be an empty shell.
    async fn plain_page(&self, mut url: Url) -> Result<(String, bool)> {
        for _ in 0..6 {
            Self::validate(&url).await?;
            let res = self
                .http
                .get(url.clone())
                .header(
                    "Accept",
                    "text/markdown,text/html,application/json,text/plain,*/*;q=0.5",
                )
                .send()
                .await?;
            if res.status().is_redirection() {
                url = url.join(
                    res.headers()
                        .get("location")
                        .context("Missing redirect target")?
                        .to_str()?,
                )?;
                continue;
            }
            let mime = res
                .headers()
                .get("content-type")
                .and_then(|h| h.to_str().ok())
                .unwrap_or("")
                .to_lowercase();
            let kind = file_kind(&mime, &url);
            // Servers often send documents as generic binary, so those are read and checked below.
            let generic = is_generic(&mime);
            if !(kind.is_some()
                || generic
                || mime.starts_with("text/")
                || ["json", "xml", "yaml", "toml", "javascript"]
                    .iter()
                    .any(|v| mime.contains(v)))
            {
                return Err(unsupported(&mime));
            }
            let body = bytes(
                res,
                if kind.is_some() || generic {
                    FILE_LIMIT
                } else {
                    5_000_000
                },
            )
            .await?;
            if let Some(ext) = kind.or_else(|| sniff(&body).filter(|_| generic)) {
                return Ok((document(ext, body).await?, true));
            }
            if generic {
                return Err(unsupported(&mime));
            }
            let raw = String::from_utf8_lossy(&body).into_owned();
            if !mime.contains("html") {
                // A feed is read as a list, anything else as the text it is.
                return Ok((crate::feed::read(&body).unwrap_or(raw), true));
            }
            return Ok((markdown(raw, &url).await?, false));
        }
        bail!("Too many redirects")
    }
    pub async fn health(&self) -> bool {
        self.browser
            .get(self.base.join("tabs").unwrap())
            .query(&[("userId", "mcp-web")])
            .timeout(Duration::from_secs(2))
            .send()
            .await
            .is_ok_and(|r| r.status().is_success())
    }
    async fn rendered(&self, u: &Url, deadline: Instant) -> Result<String> {
        let budget = time_left(deadline);
        ensure!(
            budget >= MIN_RENDER,
            "Too little time was left to open the browser. Retry shortly."
        );
        // A render can hold a tab for about 20 seconds, so parallel fetches have to queue,
        // but never so long that the render itself no longer fits.
        let permit = tokio::time::timeout(
            Duration::from_secs(25).min(budget - MIN_RENDER),
            self.tabs.clone().acquire_owned(),
        )
        .await
        .context("Browser is busy. Retry shortly.")??;
        let api = self.browser.clone();
        let base = self.base.clone();
        let url = u.clone();
        // The task owns the tab until deletion even if its caller disconnects.
        tokio::spawn(async move{
            let _permit=permit;
            let created=api.post(base.join("tabs")?).timeout(time_left(deadline).clamp(Duration::from_secs(1), Duration::from_secs(50))).json(&json!({"userId":"mcp-web","sessionKey":Uuid::new_v4().to_string(),"url":url.as_str()})).send().await?;
            if !created.status().is_success() {
                return Err(open_failure(created).await);
            }
            let tab=json_body(created).await?;
            let id=tab["tabId"].as_str().context("Browser returned no tab")?;
            ensure!(id.bytes().all(|b|b.is_ascii_alphanumeric()||b"-_".contains(&b)),"Invalid browser tab");
            let tab=base.join(&format!("tabs/{id}"))?;
            let now=Instant::now();
            // Look at least once, even when opening the page used up the time.
            let until=(now+Duration::from_secs(15)).min(deadline).max(now+Duration::from_secs(1));
            let result=async{
                let eval=base.join(&format!("tabs/{id}/evaluate"))?;
                let mut followed_published_link = false;
                let mut error_status = None;
                while Instant::now()<until{
                    let r = api.post(eval.clone())
                        .timeout(Duration::from_secs(5))
                        .json(&json!({"userId": "mcp-web", "expression": RENDERED_HTML}))
                        .send().await?;
                    if let Ok(v) = json_body(r).await {
                        let snapshot = &v["result"];
                        error_status = snapshot["status"].as_u64();
                        if snapshot["pdf"] == true {
                            bail!("The PDF could not be downloaded directly and the browser cannot read it. The site may be blocking automated access.");
                        }
                        // Bot checks answer 403, 429 or 503 and may clear, so only a missing page ends early.
                        if let Some(status @ (404 | 410)) = error_status {
                            bail!("Page returned HTTP {status}. It does not exist or was removed.");
                        }
                        if let Some(html) = snapshot["html"].as_str() {
                            if let Some(loc) = snapshot["url"].as_str() {
                                Self::validate(&Url::parse(loc)?).await?;
                            }
                            let base = snapshot["url"]
                                .as_str()
                                .and_then(|location| Url::parse(location).ok())
                                .unwrap_or_else(|| url.clone());
                            return markdown(html.to_owned(), &base).await;
                        }
                        if !followed_published_link
                            && let Some(link) = snapshot["publishedUrl"].as_str()
                        {
                            let published = Url::parse(link)?;
                            ensure!(
                                published.scheme() == "https"
                                    && published.domain().is_some_and(|d| d.ends_with(".notion.site")),
                                "Invalid published Notion URL"
                            );
                            Self::validate(&published).await?;
                            api.post(base.join(&format!("tabs/{id}/navigate"))?)
                                .timeout(Duration::from_secs(10))
                                .json(&json!({"userId": "mcp-web", "url": published.as_str()}))
                                .send().await?
                                .error_for_status()?;
                            followed_published_link = true;
                            continue;
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(450)).await;
                }
                match error_status {
                    Some(status @ (401 | 403 | 429)) => bail!("The site blocked automated access (HTTP {status}). Retrying is unlikely to help; use another source."),
                    Some(status) => bail!("Page returned HTTP {status}"),
                    None => bail!("Browser could not read this page: no readable content appeared"),
                }
            }.await;
            let _=api.delete(tab).query(&[("userId","mcp-web")]).timeout(Duration::from_secs(4)).send().await;
            result
        }).await?
    }
    /// Stages give up at `deadline` with their own error, ahead of the caller's overall timeout.
    pub async fn read(&self, u: Url, deadline: Instant) -> Result<String> {
        let _slot = tokio::time::timeout(Duration::from_secs(4), self.slots.acquire())
            .await
            .context("Page reader is busy")??;
        ensure!(public_url(&u), "A public HTTP or HTTPS URL is required");
        // Source readers only call fixed API hosts, so they must not depend on resolving the page's own host.
        match sources::read(self, &u).await {
            Ok(Some(s)) if !s.trim().is_empty() => return Ok(s),
            Err(e) if e.is::<Unreadable>() || e.is::<sources::Partial>() => return Err(e),
            _ => {}
        }
        Self::validate(&u).await?;
        let plain = tokio::time::timeout(
            time_left(deadline).min(Duration::from_secs(25)),
            self.plain_page(u.clone()),
        )
        .await
        .unwrap_or_else(|_| Err(anyhow!("The page took too long to answer")));
        let thin = match plain {
            Ok((text, true)) => return Ok(text),
            Ok((text, false)) if is_answer(&text) => return Ok(text),
            Err(e) if e.is::<Unreadable>() => return Err(e),
            Ok((text, false)) => Some(text),
            Err(_) => None,
        };
        match self.rendered(&u, deadline).await {
            Ok(text) => Ok(text),
            // A short page the browser could not improve on may be all there is.
            Err(e) => match thin {
                Some(text) if is_page(&text) => Ok(text),
                _ => Err(e),
            },
        }
    }
}
fn time_left(deadline: Instant) -> Duration {
    deadline.saturating_duration_since(Instant::now())
}
/// The browser service answers with its own HTTP error when a site cannot be opened.
async fn open_failure(response: Response) -> anyhow::Error {
    let status = response.status().as_u16();
    let body: Value = response.json().await.unwrap_or_default();
    match body["error"].as_str() {
        Some(reason) if reason != "Internal server error" => {
            anyhow!("Browser could not open this page: {reason}")
        }
        _ if status == 500 => anyhow!(
            "Browser could not open this page. The site refused the connection or is unreachable from this server."
        ),
        _ => anyhow!("Browser service is unavailable (HTTP {status})"),
    }
}
/// Files are largest when they are binary documents, which are read whole and then converted.
const FILE_LIMIT: usize = 15_000_000;
/// The converted text is cut here, so a huge spreadsheet cannot fill the response or the cache.
const TEXT_LIMIT: usize = 1_000_000;
/// Less than this of text from an HTML page is probably a shell that a browser fills in.
const THIN: usize = 200;

/// Whether the text of an HTML page is the page.
fn is_answer(text: &str) -> bool {
    text.chars().count() >= THIN
}
/// A short text that is still a page: it has something to say, and does not ask for JavaScript.
fn is_page(text: &str) -> bool {
    text.chars().count() >= 60 && !text.to_lowercase().contains("javascript")
}
fn is_generic(mime: &str) -> bool {
    mime.is_empty()
        || mime.contains("octet-stream")
        || mime.contains("zip")
        || mime.starts_with("binary/")
}
fn unsupported(mime: &str) -> anyhow::Error {
    let kind = match mime.split(';').next().unwrap_or_default().trim() {
        "" => "unknown",
        "application/octet-stream" => "binary data",
        kind => kind,
    };
    Unreadable(format!("Cannot read this content type: {kind}")).into()
}
/// The kind of file to convert to text, from its media type or else the name in the URL.
fn file_kind(mime: &str, url: &Url) -> Option<&'static str> {
    const BY_TYPE: [(&str, &str); 6] = [
        ("pdf", "pdf"),
        ("wordprocessingml.document", "docx"),
        ("spreadsheetml.sheet", "xlsx"),
        ("presentationml.presentation", "pptx"),
        ("ms-excel", "xls"),
        ("ipynb", "ipynb"),
    ];
    if mime.contains("html") {
        return None;
    }
    if let Some((_, ext)) = BY_TYPE.iter().find(|(t, _)| mime.contains(t)) {
        return Some(ext);
    }
    let name = url.path_segments()?.next_back()?;
    let ext = name.rsplit_once('.')?.1.to_ascii_lowercase();
    // Notebooks are usually served as plain text, the others only as generic binary.
    match ext.as_str() {
        "ipynb" => Some("ipynb"),
        "pdf" if is_generic(mime) => Some("pdf"),
        "docx" if is_generic(mime) => Some("docx"),
        "xlsx" if is_generic(mime) => Some("xlsx"),
        "xls" if is_generic(mime) => Some("xls"),
        "pptx" if is_generic(mime) => Some("pptx"),
        _ => None,
    }
}
/// The kind of a file with no useful media type or name, from its first bytes.
fn sniff(body: &[u8]) -> Option<&'static str> {
    if body.starts_with(b"%PDF-") {
        Some("pdf")
    } else if body.starts_with(b"PK\x03\x04") {
        anytomd::detection::detect_zip_format(body)
    } else {
        None
    }
}
/// A file as text.
async fn document(ext: &'static str, body: Vec<u8>) -> Result<String> {
    let mut text = if ext == "pdf" {
        pdf_text(body).await?
    } else {
        convert(ext, body).await?
    };
    if text.len() > TEXT_LIMIT {
        let mut end = TEXT_LIMIT;
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        text.truncate(end);
        text.push_str("\n\n[The rest of this file is not shown.]");
    }
    Ok(text)
}
// A timed-out blocking parser keeps its permit until it actually stops.
static PARSERS: Semaphore = Semaphore::const_new(4);

async fn parser_slot() -> Result<tokio::sync::SemaphorePermit<'static>> {
    tokio::time::timeout(Duration::from_secs(4), PARSERS.acquire())
        .await
        .map_err(|_| Unreadable("Document readers are busy. Retry shortly.".into()))?
        .map_err(Into::into)
}

async fn convert(ext: &'static str, body: Vec<u8>) -> Result<String> {
    let permit = parser_slot().await?;
    // A hostile file can stall the parser, which cannot be stopped, so only the wait is bounded.
    let converted = tokio::time::timeout(
        Duration::from_secs(25),
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let options = anytomd::ConversionOptions {
                max_input_bytes: FILE_LIMIT,
                max_uncompressed_zip_bytes: 100_000_000,
                ..Default::default()
            };
            anytomd::convert_bytes(&body, ext, &options)
        }),
    )
    .await
    .map_err(|_| Unreadable(format!("This {ext} file took too long to read")))?
    .map_err(|_| Unreadable(format!("This {ext} file could not be read")))?
    .map_err(|e| Unreadable(format!("This {ext} file could not be read: {e}")))?;
    let text = converted.markdown.trim();
    if text.is_empty() {
        return Err(Unreadable(format!("This {ext} file has no text to read")).into());
    }
    Ok(text.to_owned())
}
/// The browser would show its PDF viewer instead of the document, so PDFs are read as text here.
async fn pdf_text(body: Vec<u8>) -> Result<String> {
    let permit = parser_slot().await?;
    // A hostile file can stall the parser, which cannot be stopped, so only the wait is bounded.
    let parsed = tokio::time::timeout(
        Duration::from_secs(25),
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            pdf_extract::extract_text_from_mem(&body)
        }),
    )
    .await
    .map_err(|_| Unreadable("This PDF took too long to read".into()))?
    .map_err(|_| Unreadable("This PDF could not be read".into()))?
    .map_err(|e| Unreadable(format!("This PDF could not be read: {e}")))?;
    let mut text = String::new();
    let mut blank = false;
    for line in parsed.lines().map(str::trim_end) {
        if blank && line.is_empty() {
            continue;
        }
        blank = line.is_empty();
        text.push_str(line);
        text.push('\n');
    }
    let text = text.trim();
    if text.is_empty() {
        return Err(
            Unreadable("This PDF has no text to read. It may be a scan of images.".into()).into(),
        );
    }
    Ok(text.to_owned())
}
/// The part of a page asked for: from character `offset`, at most `max` characters long,
/// and cut at the end of a line when one falls in the second half. A page that goes on
/// says where. Asked for nothing in particular it is returned whole, so whoever receives
/// it decides how much of it to keep.
pub fn window(page: &str, offset: usize, max: Option<usize>) -> Result<String> {
    if offset == 0 && max.is_none() {
        return Ok(page.to_owned());
    }
    ensure!(max != Some(0), "Use max_chars of 1 or more");
    let total = page.chars().count();
    ensure!(
        offset == 0 || offset < total,
        "The offset is past the end: the page has {total} characters"
    );
    let at = |n: usize| page.char_indices().nth(n).map_or(page.len(), |(i, _)| i);
    let from = at(offset);
    let mut end = max.map_or(total, |m| offset.saturating_add(m).min(total));
    let mut part = &page[from..at(end)];
    if end < total
        && let Some(line) = part.rfind('\n').filter(|&i| i >= part.len() / 2)
    {
        part = &part[..=line];
        end = offset + part.chars().count();
    }
    let mut text = part.to_owned();
    if end < total {
        text.truncate(text.trim_end().len());
        text.push_str(&format!("\n\n[Continue with offset {end} of {total}.]"));
    }
    Ok(text)
}

/// Links to a place on the same page (`[§](#examples)`, `[name](#method.name)`) lead
/// nowhere once the page is text, so only their words stay.
pub fn without_anchors(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(found) = rest.find("](#") {
        let line = rest[..found].rfind('\n').map_or(0, |i| i + 1);
        let open = rest[line..found].rfind('[').map(|i| line + i);
        let close = rest[found..]
            .find([')', ' ', '\n'])
            .map(|i| found + i)
            .filter(|&i| rest.as_bytes()[i] == b')');
        match (open, close) {
            (Some(open), Some(close))
                if !rest[open + 1..found].contains(']') && !rest[..open].ends_with('!') =>
            {
                out.push_str(&rest[..open]);
                let label = &rest[open + 1..found];
                let after = &rest[close + 1..];
                if label.is_empty() || label == "§" {
                    // Nothing is left of the link, so the space after it goes too.
                    let at_start = out.is_empty() || out.ends_with([' ', '\n']);
                    rest = if at_start {
                        after.strip_prefix(' ').unwrap_or(after)
                    } else {
                        after
                    };
                } else {
                    out.push_str(label);
                    rest = after;
                }
            }
            _ => {
                out.push_str(&rest[..found + 3]);
                rest = &rest[found + 3..];
            }
        }
    }
    out.push_str(rest);
    out
}

/// Whether a node shows words. Pictures, icons and spacing are not words.
fn shows_text(node: &Node<'_>) -> bool {
    match node.node_type() {
        NodeType::Text => node.text().is_some_and(|text| !text.trim().is_empty()),
        NodeType::Element => {
            !matches!(
                node.tag_name(),
                Some("img" | "svg" | "script" | "style" | "template")
            ) && node.children().iter().any(|child| shows_text(&child))
        }
        _ => false,
    }
}

/// Where a link leads as one URL a reader can use, or none when it leads nowhere that can
/// be followed from text: a place on the same page, a script, a mail address.
fn destination(base: &Url, href: &str) -> Option<String> {
    let href = href.trim();
    if href.is_empty() || href.starts_with('#') {
        return None;
    }
    let url = base.join(href).ok()?;
    if !matches!(url.scheme(), "http" | "https") {
        return None;
    }
    let (mut here, mut there) = (base.clone(), url.clone());
    here.set_fragment(None);
    there.set_fragment(None);
    if here == there {
        return None;
    }
    // A parenthesis that has no partner ends the link early.
    let mut depth = 0i32;
    let balanced = url.as_str().chars().all(|c| {
        depth += match c {
            '(' => 1,
            ')' => -1,
            _ => 0,
        };
        depth >= 0
    }) && depth == 0;
    let url = url.to_string();
    Some(if balanced {
        url
    } else {
        url.replace('(', "%28").replace(')', "%29")
    })
}

/// A link as its words and one clean URL. The converter's own would write `\&` for every
/// `&` in the address, keep the link's title and a line break inside the words as `&#10;`,
/// and leave a relative address as it is, which nothing reading the text can follow. A link
/// with no words, such as a picture, has nothing to show and goes.
fn link_markdown(base: &Url, handlers: &dyn Handlers, link: &Element) -> Option<HandlerResult> {
    if !shows_text(link.node) {
        return None;
    }
    let inline = Place {
        kind: ContextKind::Inline,
        ..link.context
    };
    let words = handlers.walk_children_content(link.node, inline);
    let words = words.split_whitespace().collect::<Vec<_>>().join(" ");
    let href = link.node.attr("href");
    match destination(base, href.as_deref().unwrap_or_default()) {
        // What marks a place on the page (`§`, `¶`, `#`) is nothing without the place.
        None if matches!(words.as_str(), "" | "§" | "¶" | "#") => None,
        None => Some(words.into()),
        Some(url) => Some(format!("[{words}]({url})").into()),
    }
}

/// `html` as Markdown, with links made absolute against `base`.
async fn markdown(html: String, base: &Url) -> Result<String> {
    // Notion's initial HTML can convert to a nonempty title before any page blocks are present.
    ensure!(
        !html.contains(r#"<body class="notion-body">"#) || html.contains("notion-page-content"),
        "Notion content requires browser rendering"
    );
    let base = base.clone();
    tokio::task::spawn_blocking(move || {
        let text = htmd::HtmlToMarkdown::builder()
            .skip_tags(vec![
                "script", "style", "noscript", "nav", "svg", "template", "iframe", "footer",
                "aside", "button", "dialog",
            ])
            // Pictures cannot be seen here. What one says in words stays; where it is does not.
            .add_handler(vec!["img"], |_: &dyn Handlers, image: &Element| {
                let alt = image.node.attr("alt")?;
                let alt = alt.split_whitespace().collect::<Vec<_>>().join(" ");
                (alt.chars().count() >= 12 && alt.contains(' '))
                    .then(|| format!("[image: {alt}]").into())
            })
            .add_handler(vec!["a"], move |handlers: &dyn Handlers, link: &Element| {
                link_markdown(&base, handlers, link)
            })
            .build()
            .convert(html.as_str())?;
        Ok(without_anchors(&text))
    })
    .await?
}

#[cfg(test)]
mod tests {
    use super::{
        Reader, Unreadable, document, file_kind, is_answer, is_page, markdown, pdf_text, sniff,
        window,
    };
    use axum::{
        Json, Router,
        http::StatusCode,
        routing::{delete, post},
    };
    use reqwest::Url;
    use serde_json::{Value, json};
    use std::{
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::{Duration, Instant},
    };

    fn soon() -> Instant {
        Instant::now() + Duration::from_secs(55)
    }

    /// A stand-in browser service that returns each snapshot in turn, then repeats the last.
    async fn render(create: (StatusCode, Value), snapshots: Vec<Value>) -> (String, usize) {
        let polls = Arc::new(AtomicUsize::new(0));
        let count = polls.clone();
        let app = Router::new()
            .route(
                "/tabs",
                post(move || {
                    let create = create.clone();
                    async move { (create.0, Json(create.1)) }
                }),
            )
            .route(
                "/tabs/{id}/evaluate",
                post(move || {
                    let n = count.fetch_add(1, Ordering::SeqCst);
                    let result = snapshots[n.min(snapshots.len() - 1)].clone();
                    async move { Json(json!({"result": result})) }
                }),
            )
            .route("/tabs/{id}", delete(|| async {}));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mut reader = Reader::new().unwrap();
        reader.base = Url::parse(&format!("http://{address}")).unwrap();
        let page = Url::parse("https://example.com/").unwrap();
        let text = reader
            .rendered(&page, soon())
            .await
            .unwrap_or_else(|e| e.to_string());
        (text, polls.load(Ordering::SeqCst))
    }
    fn tab() -> (StatusCode, Value) {
        (StatusCode::OK, json!({"tabId": "t1"}))
    }

    #[tokio::test]
    async fn missing_page_fails_on_first_look() {
        let (text, polls) = render(tab(), vec![json!({"status": 404})]).await;
        assert!(text.starts_with("Page returned HTTP 404"), "{text}");
        assert_eq!(polls, 1);
    }

    #[tokio::test]
    async fn bot_check_may_clear() {
        let page = json!({"html": "<h1>Open role</h1>"});
        let (text, polls) = render(tab(), vec![json!({"status": 403}), page]).await;
        assert!(text.contains("# Open role"), "{text}");
        assert_eq!(polls, 2);
    }

    #[tokio::test]
    async fn lasting_block_is_reported() {
        let (text, polls) = render(tab(), vec![json!({"status": 403})]).await;
        assert!(
            text.starts_with("The site blocked automated access (HTTP 403)"),
            "{text}"
        );
        assert!(polls > 1);
    }

    #[tokio::test]
    async fn open_failure_names_the_cause() {
        let certificate = json!({"error": "SSL certificate error: SSL_ERROR_BAD_CERT_DOMAIN"});
        let (text, _) = render((StatusCode::BAD_GATEWAY, certificate), vec![Value::Null]).await;
        assert!(text.ends_with("SSL_ERROR_BAD_CERT_DOMAIN"), "{text}");

        let hidden = json!({"error": "Internal server error"});
        let (text, _) = render(
            (StatusCode::INTERNAL_SERVER_ERROR, hidden),
            vec![Value::Null],
        )
        .await;
        assert!(text.contains("unreachable from this server"), "{text}");
    }

    #[tokio::test]
    async fn unresolvable_host_is_named() {
        let reader = Reader::new().unwrap();
        let page = Url::parse("https://no-such-host.invalid/").unwrap();
        let error = reader.read(page, soon()).await.unwrap_err().to_string();
        assert!(error.contains("no-such-host.invalid"), "{error}");
        assert!(!error.contains("name resolution"), "{error}");
    }

    #[tokio::test]
    async fn render_without_time_stops_before_opening_a_tab() {
        let reader = Reader::new().unwrap();
        let page = Url::parse("https://example.com/").unwrap();
        let late = Instant::now() + Duration::from_secs(2);
        let error = reader.rendered(&page, late).await.unwrap_err().to_string();
        assert!(error.starts_with("Too little time"), "{error}");
    }

    #[tokio::test]
    async fn pdf_viewer_is_not_the_document() {
        let (text, polls) = render(tab(), vec![json!({"pdf": true})]).await;
        assert!(
            text.starts_with("The PDF could not be downloaded"),
            "{text}"
        );
        assert_eq!(polls, 1);
    }

    /// A one-page PDF with a standard font, built with correct byte offsets.
    fn pdf(text: &str) -> Vec<u8> {
        let stream = format!("BT /F1 24 Tf 72 700 Td ({text}) Tj ET");
        let objects = [
            "<< /Type /Catalog /Pages 2 0 R >>".to_owned(),
            "<< /Type /Pages /Kids [3 0 R] /Count 1 >>".to_owned(),
            "<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents 4 0 R /Resources << /Font << /F1 5 0 R >> >> >>".to_owned(),
            format!("<< /Length {} >>\nstream\n{stream}\nendstream", stream.len()),
            "<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>".to_owned(),
        ];
        let mut file = String::from("%PDF-1.4\n");
        let mut offsets = Vec::new();
        for (i, object) in objects.iter().enumerate() {
            offsets.push(file.len());
            file += &format!("{} 0 obj\n{object}\nendobj\n", i + 1);
        }
        let xref = file.len();
        file += &format!("xref\n0 {}\n0000000000 65535 f \n", objects.len() + 1);
        for offset in offsets {
            file += &format!("{offset:010} 00000 n \n");
        }
        file += &format!(
            "trailer\n<< /Size {} /Root 1 0 R >>\nstartxref\n{xref}\n%%EOF\n",
            objects.len() + 1
        );
        file.into_bytes()
    }

    #[tokio::test]
    async fn pdf_text_is_extracted() {
        let text = pdf_text(pdf("Quarterly report")).await.unwrap();
        assert_eq!(text, "Quarterly report");
    }

    #[tokio::test]
    async fn unreadable_pdfs_say_why() {
        let broken = pdf_text(b"%PDF-1.4 not really".to_vec()).await;
        let broken = broken.unwrap_err();
        assert!(broken.is::<Unreadable>());
        assert!(broken.to_string().starts_with("This PDF could not be read"));

        let blank = pdf_text(pdf("")).await.unwrap_err();
        assert!(blank.to_string().contains("no text"), "{blank}");
    }

    #[tokio::test]
    async fn source_readers_run_before_the_dns_check() {
        // A Reddit page the archive cannot give is refused by the Reddit reader, so no lookup
        // of reddit.com happens, and no browser waits on a page that blocks it.
        let reader = Reader::new().unwrap();
        let page = Url::parse("https://www.reddit.com/r/rust/top/?t=week").unwrap();
        let error = reader.read(page, soon()).await.unwrap_err().to_string();
        assert!(error.contains("cannot be read here"), "{error}");
    }

    #[tokio::test]
    async fn notion_shell_requires_rendering() {
        let shell = r#"<html><head><title>Notion</title></head><body class="notion-body">
            <noscript>JavaScript must be enabled in order to use Notion.</noscript>
            <div id="notion-app"></div></body></html>"#;
        assert!(markdown(shell.to_owned(), &base()).await.is_err());

        let page = r#"<main class="notion-frame"><h1>Tasks</h1>
            <div class="notion-page-content"><p>Keep a daily task list.</p></div></main>"#;
        let result = markdown(page.to_owned(), &base()).await.unwrap();
        assert!(result.contains("# Tasks"));
        assert!(result.contains("Keep a daily task list."));
    }

    /// A zip archive of stored files, which is all a minimal Office document needs.
    fn archive(files: &[(&str, &str)]) -> Vec<u8> {
        use std::io::Write;
        let mut zip = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
        let options = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Stored);
        for (name, content) in files {
            zip.start_file(*name, options).unwrap();
            zip.write_all(content.as_bytes()).unwrap();
        }
        zip.finish().unwrap().into_inner()
    }
    const CONTENT_TYPES: &str = r#"<?xml version="1.0" encoding="UTF-8"?><Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"><Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/><Default Extension="xml" ContentType="application/xml"/></Types>"#;
    fn rels(kind: &str, target: &str) -> String {
        format!(
            r#"<?xml version="1.0" encoding="UTF-8"?><Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/{kind}" Target="{target}"/></Relationships>"#
        )
    }
    fn docx(text: &str) -> Vec<u8> {
        let body = format!(
            r#"<?xml version="1.0" encoding="UTF-8"?><w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main"><w:body><w:p><w:r><w:t>{text}</w:t></w:r></w:p></w:body></w:document>"#
        );
        archive(&[
            ("[Content_Types].xml", CONTENT_TYPES),
            ("_rels/.rels", &rels("officeDocument", "word/document.xml")),
            ("word/document.xml", &body),
        ])
    }
    fn xlsx() -> Vec<u8> {
        let sheet = r#"<?xml version="1.0" encoding="UTF-8"?><worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData><row r="1"><c r="A1" t="inlineStr"><is><t>Region</t></is></c><c r="B1" t="inlineStr"><is><t>Sales</t></is></c></row><row r="2"><c r="A2" t="inlineStr"><is><t>North</t></is></c><c r="B2"><v>42</v></c></row></sheetData></worksheet>"#;
        let book = r#"<?xml version="1.0" encoding="UTF-8"?><workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"><sheets><sheet name="Totals" sheetId="1" r:id="rId1"/></sheets></workbook>"#;
        archive(&[
            ("[Content_Types].xml", CONTENT_TYPES),
            ("_rels/.rels", &rels("officeDocument", "xl/workbook.xml")),
            ("xl/workbook.xml", book),
            (
                "xl/_rels/workbook.xml.rels",
                &rels("worksheet", "worksheets/sheet1.xml"),
            ),
            ("xl/worksheets/sheet1.xml", sheet),
        ])
    }
    fn pptx() -> Vec<u8> {
        let slide = r#"<?xml version="1.0" encoding="UTF-8"?><p:sld xmlns:a="http://schemas.openxmlformats.org/drawingml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships" xmlns:p="http://schemas.openxmlformats.org/presentationml/2006/main"><p:cSld><p:spTree><p:sp><p:txBody><a:p><a:r><a:t>Launch plan</a:t></a:r></a:p></p:txBody></p:sp></p:spTree></p:cSld></p:sld>"#;
        let deck = r#"<?xml version="1.0" encoding="UTF-8"?><p:presentation xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships" xmlns:p="http://schemas.openxmlformats.org/presentationml/2006/main"><p:sldIdLst><p:sldId id="256" r:id="rId1"/></p:sldIdLst></p:presentation>"#;
        archive(&[
            ("[Content_Types].xml", CONTENT_TYPES),
            (
                "_rels/.rels",
                &rels("officeDocument", "ppt/presentation.xml"),
            ),
            ("ppt/presentation.xml", deck),
            (
                "ppt/_rels/presentation.xml.rels",
                &rels("slide", "slides/slide1.xml"),
            ),
            ("ppt/slides/slide1.xml", slide),
        ])
    }
    const NOTEBOOK: &str = r##"{"cells":[{"cell_type":"markdown","metadata":{},"source":["# Analysis"]},{"cell_type":"code","metadata":{},"source":["print(1)"],"outputs":[],"execution_count":null}],"metadata":{},"nbformat":4,"nbformat_minor":5}"##;

    #[tokio::test]
    async fn documents_are_converted_without_a_note() {
        let word = document("docx", docx("Quarterly report")).await.unwrap();
        assert_eq!(word, "Quarterly report");

        let sheet = document("xlsx", xlsx()).await.unwrap();
        for cell in ["Totals", "Region", "Sales", "North", "42"] {
            assert!(sheet.contains(cell), "{cell} missing from {sheet}");
        }

        let deck = document("pptx", pptx()).await.unwrap();
        assert!(deck.contains("Launch plan"), "{deck}");

        let notebook = document("ipynb", NOTEBOOK.as_bytes().to_vec())
            .await
            .unwrap();
        assert!(notebook.contains("# Analysis") && notebook.contains("print(1)"));

        let pdf = document("pdf", pdf("Quarterly report")).await.unwrap();
        assert_eq!(pdf, "Quarterly report");
    }

    #[tokio::test]
    async fn unreadable_documents_say_why() {
        let broken = document("docx", b"not a zip".to_vec()).await.unwrap_err();
        assert!(broken.is::<Unreadable>());
        assert!(
            broken
                .to_string()
                .starts_with("This docx file could not be read"),
            "{broken}"
        );

        let blank = document("docx", docx("")).await.unwrap_err();
        assert!(blank.to_string().contains("no text"), "{blank}");
    }

    #[tokio::test]
    async fn huge_documents_are_cut() {
        // Two-byte characters make the cut land inside one unless it is moved back.
        let notebook = format!(
            r##"{{"cells":[{{"cell_type":"markdown","metadata":{{}},"source":["{}"]}}],"metadata":{{}},"nbformat":4,"nbformat_minor":5}}"##,
            "é".repeat(600_000)
        );
        let text = document("ipynb", notebook.into_bytes()).await.unwrap();
        assert!(text.len() < 1_100_000, "{}", text.len());
        assert!(text.ends_with("[The rest of this file is not shown.]"));
    }

    #[test]
    fn files_are_recognised_by_type_then_name() {
        let url = |path: &str| Url::parse(&format!("https://example.com/{path}")).unwrap();
        let word = "application/vnd.openxmlformats-officedocument.wordprocessingml.document";
        assert_eq!(file_kind(word, &url("download?id=7")), Some("docx"));
        assert_eq!(file_kind("application/pdf", &url("a")), Some("pdf"));
        assert_eq!(
            file_kind("application/vnd.ms-excel", &url("a")),
            Some("xls")
        );
        // A generic type falls back to the name, and ignores the query string.
        let name = |path: &str| file_kind("application/octet-stream", &url(path));
        assert_eq!(name("files/Deck.PPTX?dl=1"), Some("pptx"));
        assert_eq!(name("files/data.xlsx"), Some("xlsx"));
        assert_eq!(file_kind("", &url("files/report.pdf")), Some("pdf"));
        assert_eq!(name("files/data.bin"), None);
        // A page or a specific type is not overruled by its name.
        assert_eq!(file_kind("text/html", &url("files/report.pdf")), None);
        assert_eq!(
            file_kind("application/json", &url("files/report.pdf")),
            None
        );
        // Notebooks are usually served as plain text.
        assert_eq!(
            file_kind("text/plain", &url("nb/analysis.ipynb")),
            Some("ipynb")
        );
        assert_eq!(file_kind("text/plain", &url("nb/analysis.txt")), None);
    }

    #[test]
    fn files_are_recognised_by_content() {
        assert_eq!(sniff(&docx("a")), Some("docx"));
        assert_eq!(sniff(&xlsx()), Some("xlsx"));
        assert_eq!(sniff(&pptx()), Some("pptx"));
        assert_eq!(sniff(&pdf("a")), Some("pdf"));
        assert_eq!(sniff(&archive(&[("readme.txt", "hi")])), None);
        assert_eq!(sniff(b"plain bytes"), None);
    }

    fn base() -> Url {
        Url::parse("https://example.com/docs/guide/").unwrap()
    }

    #[tokio::test]
    async fn links_are_clean_and_absolute() {
        let html = r##"<body><p>See <a href="/a?x=1&amp;y=2" title="A title">First
            link</a>, <a href="../up/page.html#top">up</a>, <a href="javascript:void(0)">script</a>,
            <a href="mailto:a@b.dev">mail</a>, <a href="#part">here</a>,
            <a href="https://en.wikipedia.org/wiki/Rust_(programming_language)">Rust</a>,
            <a href="//cdn.example.org/x">cdn</a> and <a href="/odd)">odd</a>.</p>
            <a href="/story"><img src="/s.jpg" alt="FILE PHOTO: a long caption here"></a>
            <a href="/blank">
            </a>
            <h2><a href="#x">§</a> Heading</h2></body>"##;
        let text = markdown(html.to_owned(), &base()).await.unwrap();
        for wanted in [
            "[First link](https://example.com/a?x=1&y=2)",
            "[up](https://example.com/docs/up/page.html#top)",
            ", script,",
            ", mail,",
            ", here,",
            "[Rust](https://en.wikipedia.org/wiki/Rust_(programming_language))",
            "[cdn](https://cdn.example.org/x)",
            "[odd](https://example.com/odd%29)",
            "## Heading",
        ] {
            assert!(text.contains(wanted), "{wanted:?} is not in {text:?}");
        }
        // A picture, or nothing at all, is no link.
        for unwanted in ["\\&", "&#10;", "A title", "story", "blank", "caption"] {
            assert!(!text.contains(unwanted), "{unwanted:?} is in {text:?}");
        }
    }

    #[test]
    fn a_page_is_read_in_windows() {
        let page = "alpha\nbravo\ncharlie\ndelta\n";
        assert_eq!(window(page, 0, None).unwrap(), page);
        // A window ends where a line does, and says where the next begins.
        assert_eq!(
            window(page, 0, Some(15)).unwrap(),
            "alpha\nbravo\n\n[Continue with offset 12 of 26.]"
        );
        assert_eq!(window(page, 12, Some(15)).unwrap(), "charlie\ndelta\n");
        // Without a line break in its second half, it ends where it must.
        assert_eq!(
            window("abcdefghij\nk", 0, Some(5)).unwrap(),
            "abcde\n\n[Continue with offset 5 of 12.]"
        );
        assert!(
            window(page, 40, None)
                .unwrap_err()
                .to_string()
                .contains("past the end")
        );
        assert!(window(page, 26, None).is_err());
        assert!(
            window(page, 0, Some(0))
                .unwrap_err()
                .to_string()
                .contains("max_chars")
        );
        assert_eq!(window("", 0, Some(5)).unwrap(), "");
    }

    #[test]
    fn windows_together_are_the_page() {
        let page: String = (0..60)
            .map(|i| format!("line {i} héllo wörld 日本語\n"))
            .collect();
        let chars: Vec<char> = page.chars().collect();
        for size in [1, 7, 40, 100, 1000] {
            let mut offset = 0;
            loop {
                let part = window(&page, offset, Some(size)).unwrap();
                let Some((body, footer)) = part.split_once("\n\n[Continue with offset ") else {
                    let rest: String = chars[offset..].iter().collect();
                    assert_eq!(part, rest, "last window at {offset} of size {size}");
                    break;
                };
                let next: usize = footer.split(' ').next().unwrap().parse().unwrap();
                assert!(
                    next > offset && next - offset <= size,
                    "{offset} -> {next} by {size}"
                );
                let taken: String = chars[offset..next].iter().collect();
                assert_eq!(body, taken.trim_end(), "window at {offset} of size {size}");
                offset = next;
            }
        }
    }

    #[tokio::test]
    async fn pictures_stay_only_as_words_and_empty_links_go() {
        let html = r#"<body><a href="/"><img src="/logo.svg" alt="Logo"></a>
            <p>Read <a href="/a">a link</a> or <a href="/b"><img src="/b.png" alt=""></a> this.</p>
            <img src="/x.png" alt="A diagram of the three layers">
            <img src="/y.png" alt="icon"><img src="/z.png"></body>"#;
        assert_eq!(
            markdown(html.to_owned(), &base()).await.unwrap(),
            "Read [a link](https://example.com/a) or this.\n\n[image: A diagram of the three layers]"
        );
    }

    #[test]
    fn links_within_the_page_keep_only_their_words() {
        use super::without_anchors;
        assert_eq!(without_anchors("## [§](#examples) Examples"), "## Examples");
        assert_eq!(
            without_anchors("#### pub fn [worker_threads](#method.worker_threads) (&mut self)"),
            "#### pub fn worker_threads (&mut self)"
        );
        assert_eq!(
            without_anchors("see [the docs](#docs) and [more](https://x.dev/#a) or [](#x) here"),
            "see the docs and [more](https://x.dev/#a) or here"
        );
        // What is not a plain anchor link is left as it is.
        for text in [
            "![img](#x)",
            "[a](#b",
            "[a]b](#x)",
            "[a](#b \"title\")",
            "no links",
            "",
        ] {
            assert_eq!(without_anchors(text), text, "{text}");
        }
    }

    #[test]
    fn no_text_makes_anchor_cleaning_panic() {
        use super::without_anchors;
        let parts = [
            "[", "]", "(", ")", "#", "](#", "§", "é", "🙂", " ", "\n", "!", "x", "](", "\"",
        ];
        let mut seed = 11u64;
        let mut next = move || {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (seed >> 33) as usize
        };
        for _ in 0..20_000 {
            let text: String = (0..next() % 16)
                .map(|_| parts[next() % parts.len()])
                .collect();
            let cleaned = without_anchors(&text);
            assert!(cleaned.len() <= text.len(), "{text:?} -> {cleaned:?}");
        }
    }

    #[test]
    fn a_thin_page_is_not_taken_for_the_page() {
        // Reddit's listing pages came back as the one word "Reddit" and counted as read.
        assert!(!is_answer("Reddit"));
        assert!(!is_answer("Please enable JavaScript to view this page."));
        assert!(!is_answer("  \n"));
        assert!(is_answer(&"A page about rust. ".repeat(12)));
        // When the browser cannot do better, a short page that says something is still a page.
        assert!(is_page(
            "A short page about rust, with a few words to say about the language."
        ));
        assert!(!is_page("Reddit"));
        assert!(!is_page(
            "Please enable JavaScript to view this page. It cannot be shown without it."
        ));
    }
}

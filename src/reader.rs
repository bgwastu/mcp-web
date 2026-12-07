use crate::sources;
use anyhow::{Context, Result, anyhow, bail, ensure};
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
/// Read only Google's redirect headers. The client has automatic redirects disabled.
pub async fn source_url(http: &Client, raw: &str) -> Result<Url> {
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
        let wrapper = url.host_str() == Some("vertexaisearch.cloud.google.com")
            && url.path().starts_with("/grounding-api-redirect/");
        if !wrapper {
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
        ensure!(
            url.scheme() == "https" && url.port_or_known_default() == Some(443),
            "Invalid grounding redirect"
        );
        let response = http
            .get(url.clone())
            .timeout(Duration::from_secs(5))
            .send()
            .await?;
        ensure!(
            response.status().is_redirection(),
            "Google did not provide a publisher URL"
        );
        url = url.join(
            response
                .headers()
                .get("location")
                .context("Missing publisher URL")?
                .to_str()?,
        )?;
    }
    bail!("Too many grounding redirects")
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
pub async fn json_body(r: Response) -> Result<Value> {
    Ok(serde_json::from_slice(&bytes(r, 6_000_000).await?)?)
}
impl Reader {
    pub fn new() -> Result<Self> {
        let http = Client::builder()
            .user_agent("mcp-web/4.0")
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
    pub async fn plain(&self, mut url: Url) -> Result<String> {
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
            let pdf = mime.contains("pdf");
            // Some servers send PDFs as generic binary, so those are read and checked below.
            let binary = mime.contains("octet-stream");
            if !(pdf
                || binary
                || mime.starts_with("text/")
                || ["json", "xml", "yaml", "toml", "javascript"]
                    .iter()
                    .any(|v| mime.contains(v)))
            {
                let kind = mime.split(';').next().unwrap_or_default().trim();
                return Err(Unreadable(format!(
                    "Cannot read this content type: {}",
                    if kind.is_empty() { "unknown" } else { kind }
                ))
                .into());
            }
            let body = bytes(res, if pdf || binary { 15_000_000 } else { 5_000_000 }).await?;
            if pdf || (binary && body.starts_with(b"%PDF-")) {
                return pdf_text(body).await;
            }
            if binary {
                return Err(Unreadable("Cannot read this content type: binary data".into()).into());
            }
            let raw = String::from_utf8_lossy(&body).into_owned();
            if !mime.contains("html") {
                return Ok(raw);
            }
            return markdown(raw).await;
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
                            return markdown(html.to_owned()).await;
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
            Err(e) if e.is::<Unreadable>() => return Err(e),
            _ => {}
        }
        Self::validate(&u).await?;
        let plain = tokio::time::timeout(
            time_left(deadline).min(Duration::from_secs(25)),
            self.plain(u.clone()),
        )
        .await
        .unwrap_or_else(|_| Err(anyhow!("The page took too long to answer")));
        match &plain {
            Ok(text)
                if !text.trim().is_empty()
                    && (text.len() >= 350 || !text.to_lowercase().contains("javascript")) =>
            {
                return plain;
            }
            Err(e) if e.is::<Unreadable>() => return plain,
            _ => {}
        }
        self.rendered(&u, deadline).await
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
/// The browser would show its PDF viewer instead of the document, so PDFs are read as text here.
async fn pdf_text(body: Vec<u8>) -> Result<String> {
    // A hostile file can stall the parser, which cannot be stopped, so only the wait is bounded.
    let parsed = tokio::time::timeout(
        Duration::from_secs(25),
        tokio::task::spawn_blocking(move || pdf_extract::extract_text_from_mem(&body)),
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
async fn markdown(html: String) -> Result<String> {
    // Notion's initial HTML can convert to a nonempty title before any page blocks are present.
    ensure!(
        !html.contains(r#"<body class="notion-body">"#) || html.contains("notion-page-content"),
        "Notion content requires browser rendering"
    );
    tokio::task::spawn_blocking(move || {
        Ok(htmd::HtmlToMarkdown::builder()
            .skip_tags(vec![
                "script", "style", "noscript", "nav", "svg", "template", "iframe",
            ])
            .build()
            .convert(html.as_str())?)
    })
    .await?
}

#[cfg(test)]
mod tests {
    use super::{Reader, Unreadable, markdown, pdf_text};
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
        // A share link is answered by the Reddit reader, so no lookup of reddit.com happens.
        let reader = Reader::new().unwrap();
        let link = Url::parse("https://www.reddit.com/r/rust/s/AbCdEf").unwrap();
        let error = reader.read(link, soon()).await.unwrap_err().to_string();
        assert!(error.contains("share links"), "{error}");
    }

    #[tokio::test]
    async fn notion_shell_requires_rendering() {
        let shell = r#"<html><head><title>Notion</title></head><body class="notion-body">
            <noscript>JavaScript must be enabled in order to use Notion.</noscript>
            <div id="notion-app"></div></body></html>"#;
        assert!(markdown(shell.to_owned()).await.is_err());

        let page = r#"<main class="notion-frame"><h1>Tasks</h1>
            <div class="notion-page-content"><p>Keep a daily task list.</p></div></main>"#;
        let result = markdown(page.to_owned()).await.unwrap();
        assert!(result.contains("# Tasks"));
        assert!(result.contains("Keep a daily task list."));
    }
}

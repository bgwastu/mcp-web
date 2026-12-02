use crate::sources;
use anyhow::{Context, Result, bail, ensure};
use reqwest::{Client, Response, Url};
use serde_json::{Value, json};
use std::{
    env,
    net::IpAddr,
    time::{Duration, Instant},
};
use tokio::sync::Semaphore;
use uuid::Uuid;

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
            .await??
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
            ensure!(
                mime.starts_with("text/")
                    || ["json", "xml", "yaml", "toml", "javascript"]
                        .iter()
                        .any(|v| mime.contains(v)),
                "Unsupported page content type"
            );
            let raw = String::from_utf8_lossy(&bytes(res, 5_000_000).await?).into_owned();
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
    async fn rendered(&self, u: &Url) -> Result<String> {
        let permit =
            tokio::time::timeout(Duration::from_secs(4), self.tabs.clone().acquire_owned())
                .await
                .context("Browser is busy")??;
        let api = self.browser.clone();
        let base = self.base.clone();
        let url = u.clone();
        // The task owns the tab until deletion even if its caller disconnects.
        tokio::spawn(async move{
            let _permit=permit;
            let tab=json_body(api.post(base.join("tabs")?).json(&json!({"userId":"mcp-web","sessionKey":Uuid::new_v4().to_string(),"url":url.as_str()})).send().await?).await?;
            let id=tab["tabId"].as_str().context("Browser returned no tab")?;
            ensure!(id.bytes().all(|b|b.is_ascii_alphanumeric()||b"-_".contains(&b)),"Invalid browser tab");
            let tab=base.join(&format!("tabs/{id}"))?;
            let until=Instant::now()+Duration::from_secs(15);
            let result=async{
                let eval=base.join(&format!("tabs/{id}/evaluate"))?;
                while Instant::now()<until{
                    let r=api.post(eval.clone()).timeout(Duration::from_secs(5)).json(&json!({"userId":"mcp-web","expression":"(() => {const status=performance.getEntriesByType('navigation')[0]?.responseStatus || 0; if(status>=400 || !document.body?.innerText.trim())return {};const e=document.documentElement.cloneNode(true);e.querySelectorAll('script,style,template,svg,iframe,noscript').forEach(n=>n.remove());return {html:e.outerHTML,url:location.href};})()"})).send().await?;
                    if let Ok(v)=json_body(r).await && let Some(html)=v.pointer("/result/html").and_then(Value::as_str){
                        if let Some(loc)=v.pointer("/result/url").and_then(Value::as_str){Self::validate(&Url::parse(loc)?).await?;}
                        return markdown(html.to_owned()).await;
                    }
                    tokio::time::sleep(Duration::from_millis(450)).await;
                }bail!("Browser could not read this page")
            }.await;
            let _=api.delete(tab).query(&[("userId","mcp-web")]).timeout(Duration::from_secs(4)).send().await;
            result
        }).await?
    }
    pub async fn read(&self, u: Url) -> Result<String> {
        let _slot = tokio::time::timeout(Duration::from_secs(4), self.slots.acquire())
            .await
            .context("Page reader is busy")??;
        Self::validate(&u).await?;
        if let Ok(Some(s)) = sources::read(self, &u).await
            && !s.trim().is_empty()
        {
            return Ok(s);
        }
        let plain = self.plain(u.clone()).await;
        if let Ok(text) = &plain
            && !text.trim().is_empty()
            && (text.len() >= 350 || !text.to_lowercase().contains("javascript"))
        {
            return plain;
        }
        self.rendered(&u).await
    }
}
async fn markdown(html: String) -> Result<String> {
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

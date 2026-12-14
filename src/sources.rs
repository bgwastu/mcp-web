use crate::reader::{Reader, Unreadable, bytes, json_body, list};
use anyhow::{Context, Result, anyhow, ensure};
use reqwest::Url;
use serde_json::{Value, json};
use std::time::Duration;

const ARCHIVE: &str = "https://arctic-shift.photon-reddit.com/api";
const ARCHIVE_ATTEMPTS: u32 = 3;
const ARCHIVE_PAUSE: Duration = Duration::from_secs(1);

fn val<'a>(v: &'a Value, key: &str) -> &'a str {
    v[key].as_str().unwrap_or("")
}
fn text(v: &Value) -> String {
    serde_json::to_string_pretty(v).unwrap_or_default()
}
pub async fn read(r: &Reader, u: &Url) -> Result<Option<String>> {
    let host = u.host_str().unwrap_or_default();
    let paths = u
        .path_segments()
        .into_iter()
        .flatten()
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>();
    match host {
        "reddit.com" | "www.reddit.com" | "old.reddit.com" | "new.reddit.com" | "np.reddit.com"
        | "m.reddit.com" | "redd.it" => reddit(r, host, &paths).await.map_err(|e| {
            // Reddit blocks direct reads, so scraping cannot recover from an archive failure.
            if e.is::<Unreadable>() {
                e
            } else {
                Unreadable(format!("Reddit archive: {e:#}")).into()
            }
        }),
        "github.com" | "www.github.com" | "gist.github.com" => github(r, host, &paths).await,
        "arxiv.org" | "www.arxiv.org"
            if paths.len() >= 2 && ["abs", "pdf", "html"].contains(&paths[0]) =>
        {
            let id = paths[1..].join("/");
            let id = id.trim_end_matches(".pdf");
            for h in ["arxiv.org", "ar5iv.labs.arxiv.org"] {
                if let Ok(s) = r
                    .plain(Url::parse(&format!("https://{h}/html/{id}"))?)
                    .await
                    && !s.is_empty()
                {
                    return Ok(Some(s));
                }
            }
            Ok(None)
        }
        _ => Ok(None),
    }
}
async fn archive(r: &Reader, path: &str, params: &[(&str, &str)]) -> Result<Value> {
    archive_from(r, ARCHIVE, ARCHIVE_PAUSE, path, params).await
}
/// The archive answers 422 "Timeout" when it is busy, so those and other transient failures are retried.
async fn archive_from(
    r: &Reader,
    base: &str,
    pause: Duration,
    path: &str,
    params: &[(&str, &str)],
) -> Result<Value> {
    let mut failure = anyhow!("no answer");
    for attempt in 0..ARCHIVE_ATTEMPTS {
        if attempt > 0 {
            tokio::time::sleep(pause * attempt).await;
        }
        let response = match r
            .http
            .get(format!("{base}/{path}"))
            .query(params)
            .timeout(Duration::from_secs(10))
            .send()
            .await
        {
            Ok(response) => response,
            Err(e) if e.is_timeout() || e.is_connect() => {
                failure = anyhow!("no answer in time, retry shortly");
                continue;
            }
            Err(e) => return Err(e.into()),
        };
        let status = response.status();
        if status.is_success() {
            return Ok(json_body(response).await?["data"].clone());
        }
        let body = response.text().await.unwrap_or_default();
        let busy = status.as_u16() == 429
            || status.is_server_error()
            || (status.as_u16() == 422 && body.contains("Timeout"));
        if !busy {
            return Err(anyhow!("HTTP {}", status.as_u16()));
        }
        failure = anyhow!("busy (HTTP {}), retry shortly", status.as_u16());
    }
    Err(failure)
}
fn comment(post: &str, c: &Value) -> String {
    format!(
        "[u/{}](https://www.reddit.com/comments/{post}/_/{}/) · {}",
        val(c, "author"),
        val(c, "id"),
        val(c, "body")
    )
}
fn thread(items: &Value, id: &str, depth: usize, lines: &mut Vec<String>) {
    for node in list(items) {
        let c = &node["data"];
        let indent = "  ".repeat(depth.min(12));
        if node["kind"] == "more" {
            lines.push(format!("{indent}- {} more replies", c["count"]));
            continue;
        }
        lines.push(format!("{indent}- {}", comment(id, c)));
        if depth < 30 {
            thread(&c["replies"]["data"]["children"], id, depth + 1, lines);
        }
    }
}
#[derive(Debug, PartialEq)]
enum Target<'a> {
    Post { id: &'a str, reply: Option<&'a str> },
    Listing(&'a str),
    Share,
    Other,
}
/// The post and linked reply a URL names, when it is a Reddit thread.
pub fn reddit_post(u: &Url) -> Option<(String, Option<String>)> {
    let host = u.host_str()?;
    if !(host == "redd.it" || host == "reddit.com" || host.ends_with(".reddit.com")) {
        return None;
    }
    let path: Vec<_> = u.path_segments()?.filter(|s| !s.is_empty()).collect();
    // Ids go into a URL the browser opens.
    let id = |s: &str| {
        s.bytes()
            .all(|b| b.is_ascii_alphanumeric())
            .then(|| s.to_owned())
    };
    match target(host, &path) {
        Target::Post { id: post, reply } => Some((id(post)?, reply.and_then(id))),
        _ => None,
    }
}
fn target<'a>(host: &str, path: &[&'a str]) -> Target<'a> {
    let in_subreddit = path.first() == Some(&"r") && path.len() >= 2;
    let rest = if in_subreddit { &path[2..] } else { path };
    if host == "redd.it" && path.len() == 1 {
        Target::Post {
            id: path[0],
            reply: None,
        }
    } else if rest.len() >= 2 && ["comments", "gallery"].contains(&rest[0]) {
        Target::Post {
            id: rest[1],
            reply: rest.get(3..).and_then(|v| v.last()).copied(),
        }
    } else if rest.len() == 2 && rest[0] == "s" {
        Target::Share
    } else if in_subreddit && (rest.is_empty() || rest == ["new"]) {
        Target::Listing(path[1])
    } else {
        Target::Other
    }
}
async fn reddit(r: &Reader, host: &str, path: &[&str]) -> Result<Option<String>> {
    let (id, reply) = match target(host, path) {
        Target::Post { id, reply } => (id, reply),
        Target::Listing(subreddit) => {
            let posts = archive(
                r,
                "posts/search",
                &[("subreddit", subreddit), ("limit", "15"), ("sort", "desc")],
            )
            .await?;
            return Ok(Some(format!(
                "# r/{subreddit}\n\n{}",
                list(&posts)
                    .iter()
                    .map(|p| format!(
                        "- [{}](https://www.reddit.com/comments/{}/)",
                        val(p, "title"),
                        val(p, "id")
                    ))
                    .collect::<Vec<_>>()
                    .join("\n")
            )));
        }
        Target::Share => {
            return Err(Unreadable(
                "Reddit share links cannot be read. Open the link in a browser and use the full /comments/ URL instead.".into(),
            )
            .into());
        }
        Target::Other => return Ok(None),
    };
    let post_args = [("ids", id)];
    let replies = async {
        if let Some(cid) = reply {
            let c = archive(r, "comments/ids", &[("ids", cid)]).await?;
            let c = c.get(0).context("Linked reply unavailable")?;
            let mut parts = vec![format!("**Linked reply**\n{}", comment(id, c))];
            let mut p = val(c, "parent_id").to_owned();
            let mut parents = Vec::new();
            for _ in 0..8 {
                let Some(parent) = p.strip_prefix("t1_") else {
                    break;
                };
                let data = archive(r, "comments/ids", &[("ids", parent)]).await?;
                let Some(pc) = data.get(0) else { break };
                parents.push(comment(id, pc));
                p = val(pc, "parent_id").to_owned();
            }
            parents.reverse();
            parts.extend(parents);
            let kids = archive(
                r,
                "comments/tree",
                &[("link_id", id), ("parent_id", cid), ("limit", "30")],
            )
            .await?;
            thread(&kids, id, 0, &mut parts);
            Ok::<_, anyhow::Error>(parts)
        } else {
            let data = archive(r, "comments/tree", &[("link_id", id), ("limit", "60")]).await?;
            let mut v = Vec::new();
            thread(&data, id, 0, &mut v);
            Ok(v)
        }
    };
    let (posts, lines) = tokio::try_join!(archive(r, "posts/ids", &post_args), replies)?;
    let Some(p) = posts.get(0) else {
        return Ok(None);
    };
    let discussion = if lines.is_empty() {
        "No archived replies.".into()
    } else {
        lines.join("\n")
    };
    Ok(Some(format!(
        "# {}\n\n[Thread](https://www.reddit.com/comments/{id}/) · u/{}\n\n{}\n\n{}\n\n{}",
        val(p, "title"),
        val(p, "author"),
        val(p, "selftext"),
        val(p, "url"),
        discussion
    )))
}
fn listing(v: &Value) -> String {
    list(v)
        .iter()
        .map(|f| format!("- [{}]({})", val(f, "name"), val(f, "html_url")))
        .collect::<Vec<_>>()
        .join("\n")
}
async fn github(r: &Reader, host: &str, p: &[&str]) -> Result<Option<String>> {
    let api = |path: String| {
        let client = &r.http;
        async move {
            let mut req = client.get(format!("https://api.github.com/{path}"));
            if let Some(key) = &r.github_token {
                req = req.bearer_auth(key)
            }
            json_body(req.send().await?).await
        }
    };
    if host == "gist.github.com" {
        let Some(id) = p
            .last()
            .filter(|s| s.bytes().all(|b| b.is_ascii_hexdigit()))
        else {
            return Ok(None);
        };
        // A supplied token may read private gists. Public URLs use anonymous access here.
        let v = json_body(
            r.http
                .get(format!("https://api.github.com/gists/{id}"))
                .send()
                .await?,
        )
        .await?;
        let files = v["files"].as_object().context("Missing gist files")?;
        return Ok(Some(
            files
                .iter()
                .map(|(name, f)| format!("## {name}\n\n{}", val(f, "content")))
                .collect::<Vec<_>>()
                .join("\n\n"),
        ));
    }
    if let ["advisories", id] = p {
        return Ok(Some(text(&api(format!("advisories/{id}")).await?)));
    }
    if p.len() < 2 {
        return Ok(None);
    }
    let repo = p[1].trim_end_matches(".git");
    let owner = p[0];
    ensure!(
        [owner, repo].iter().all(|s| !s.is_empty()
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))),
        "Invalid repository URL"
    );
    let base = format!("repos/{owner}/{repo}");
    let info = api(base.clone()).await?;
    ensure!(info["private"] == false, "A public repository is required");
    let branch = val(&info, "default_branch");
    let body = match &p[2..] {
        [] | ["tree", _] => {
            let reference = p.get(3).copied().unwrap_or(branch);
            let (root, langs, release, readme) = tokio::join!(
                api(format!("{base}/contents?ref={reference}")),
                api(format!("{base}/languages")),
                api(format!("{base}/releases/latest")),
                async {
                    let mut req = r
                        .http
                        .get(format!("https://api.github.com/{base}/readme"))
                        .query(&[("ref", reference)])
                        .header("Accept", "application/vnd.github.raw+json");
                    if let Some(k) = &r.github_token {
                        req = req.bearer_auth(k)
                    }
                    Ok::<_, anyhow::Error>(String::from_utf8(
                        bytes(req.send().await?, 2_000_000).await?,
                    )?)
                }
            );
            format!(
                "# {owner}/{repo}\n\n{}\n\nDefault branch: {branch} · Stars: {} · Forks: {}\n\nLanguages: {}\n\nLatest release: {}\n\n## Files\n{}\n\n## README\n{}",
                val(&info, "description"),
                info["stargazers_count"],
                info["forks_count"],
                langs.unwrap_or_default(),
                release
                    .ok()
                    .map(|v| val(&v, "tag_name").to_owned())
                    .unwrap_or_default(),
                listing(&root?),
                readme.unwrap_or_default()
            )
        }
        ["blob", tail @ ..] if tail.len() >= 2 => {
            return Ok(Some(
                r.plain(Url::parse(&format!(
                    "https://raw.githubusercontent.com/{owner}/{repo}/{}",
                    tail.join("/")
                ))?)
                .await?,
            ));
        }
        ["tree", reference, tail @ ..] => listing(
            &api(format!(
                "{base}/contents/{}?ref={reference}",
                tail.join("/")
            ))
            .await?,
        ),
        ["issues" | "pull", id] if id.bytes().all(|b| b.is_ascii_digit()) => {
            let (issue, comments) = tokio::try_join!(
                api(format!("{base}/issues/{id}")),
                api(format!("{base}/issues/{id}/comments?per_page=100"))
            )?;
            format!(
                "# {}\n\n{}\n\n{}",
                val(&issue, "title"),
                val(&issue, "body"),
                list(&comments)
                    .iter()
                    .map(|c| format!(
                        "[{}]({})\n\n{}",
                        val(&c["user"], "login"),
                        val(c, "html_url"),
                        val(c, "body")
                    ))
                    .collect::<Vec<_>>()
                    .join("\n\n")
            )
        }
        ["commit", sha] => text(&api(format!("{base}/commits/{sha}")).await?),
        ["releases", tail @ ..] => {
            let suffix = match tail {
                [] => "?per_page=10".into(),
                ["latest"] => "/latest".into(),
                ["tag", name @ ..] => format!("/tags/{}", name.join("/")),
                _ => return Ok(None),
            };
            let rel = api(format!("{base}/releases{suffix}")).await?;
            let rows = if rel.is_array() { rel } else { json!([rel]) };
            list(&rows)
                .iter()
                .map(|v| {
                    format!(
                        "## [{}]({})\n{}\n\n{}",
                        val(v, "tag_name"),
                        val(v, "html_url"),
                        val(v, "published_at"),
                        val(v, "body")
                    )
                })
                .collect::<Vec<_>>()
                .join("\n\n")
        }
        ["security", "advisories", id] => {
            text(&api(format!("{base}/security-advisories/{id}")).await?)
        }
        _ => return Ok(None),
    };
    Ok(Some(body))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Router, http::StatusCode, routing::get};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    const BUSY: (u16, &str) = (
        422,
        r#"{"data":null,"error":"Timeout. Maybe slow down a bit"}"#,
    );
    const FOUND: (u16, &str) = (200, r#"{"data":[{"id":"abc"}]}"#);

    /// A stand-in archive that answers each request with the next reply, then repeats the last.
    async fn serve(replies: Vec<(u16, &'static str)>) -> (String, Arc<AtomicUsize>) {
        let hits = Arc::new(AtomicUsize::new(0));
        let count = hits.clone();
        let app = Router::new().route(
            "/api/posts/ids",
            get(move || {
                let n = count.fetch_add(1, Ordering::SeqCst);
                let (status, body) = replies[n.min(replies.len() - 1)];
                async move { (StatusCode::from_u16(status).unwrap(), body) }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/api", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (base, hits)
    }
    async fn ask(base: &str) -> Result<Value> {
        let reader = Reader::new().unwrap();
        archive_from(
            &reader,
            base,
            Duration::from_millis(5),
            "posts/ids",
            &[("ids", "abc")],
        )
        .await
    }

    #[tokio::test]
    async fn busy_archive_is_retried() {
        let (base, hits) = serve(vec![BUSY, FOUND]).await;
        let data = ask(&base).await.unwrap();
        assert_eq!(data[0]["id"], "abc");
        assert_eq!(hits.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn rejected_request_is_not_retried() {
        let (base, hits) = serve(vec![(422, r#"{"data":null,"error":"Invalid ids"}"#)]).await;
        assert_eq!(ask(&base).await.unwrap_err().to_string(), "HTTP 422");
        assert_eq!(hits.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn archive_gives_up_with_the_reason() {
        let (base, hits) = serve(vec![(503, "")]).await;
        let error = ask(&base).await.unwrap_err().to_string();
        assert_eq!(error, "busy (HTTP 503), retry shortly");
        assert_eq!(hits.load(Ordering::SeqCst), ARCHIVE_ATTEMPTS as usize);
    }

    #[test]
    fn reddit_urls_reach_the_right_reader() {
        let post = |id, reply| Target::Post { id, reply };
        assert_eq!(
            target("www.reddit.com", &["r", "rust", "comments", "abc", "title"]),
            post("abc", None)
        );
        assert_eq!(
            target(
                "old.reddit.com",
                &["r", "rust", "comments", "abc", "title", "def"]
            ),
            post("abc", Some("def"))
        );
        assert_eq!(target("redd.it", &["abc"]), post("abc", None));
        assert_eq!(
            target("www.reddit.com", &["gallery", "abc"]),
            post("abc", None)
        );
        assert_eq!(
            target("www.reddit.com", &["r", "rust"]),
            Target::Listing("rust")
        );
        assert_eq!(
            target("www.reddit.com", &["r", "rust", "new"]),
            Target::Listing("rust")
        );
    }

    #[test]
    fn only_a_plain_subreddit_is_a_listing() {
        // These used to return the newest posts instead of the page that was asked for.
        let share = ["r", "rust", "s", "AbCdEf"];
        assert_eq!(target("www.reddit.com", &share), Target::Share);
        assert_eq!(target("www.reddit.com", &["s", "AbCdEf"]), Target::Share);
        for path in [
            &["r", "rust", "top"][..],
            &["r", "rust", "wiki", "index"],
            &["user", "someone"],
            &["r"],
            &[],
        ] {
            assert_eq!(target("www.reddit.com", path), Target::Other, "{path:?}");
        }
    }

    #[tokio::test]
    async fn share_link_is_reported_without_a_lookup() {
        let reader = Reader::new().unwrap();
        let link = Url::parse("https://www.reddit.com/r/rust/s/AbCdEf").unwrap();
        let error = read(&reader, &link).await.unwrap_err();
        assert!(error.is::<Unreadable>());
        assert!(error.to_string().contains("share links"), "{error}");
    }
}

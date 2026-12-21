use crate::reader::{Reader, Unreadable, bytes, json_body, list};
use anyhow::{Context, Result, anyhow, ensure};
use chrono::{DateTime, Utc};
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
            if e.is::<Unreadable>() || e.is::<Partial>() {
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
/// The archive has the post but not its replies, which a browser may still be able to read.
#[derive(Debug)]
pub struct Partial(pub String);
impl std::fmt::Display for Partial {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("The archive has no replies to this thread yet")
    }
}
impl std::error::Error for Partial {}

/// Replies asked of the archive, which gives a whole thread of a few hundred in one request.
const REPLY_LIMIT: &str = "500";
/// A safeguard, not a limit anyone should meet: how much to read of a thread is for the
/// client to decide. Past it the lowest scored replies are left out, and counted.
pub(crate) const REPLY_BUDGET: usize = 1_000_000;
/// The archive keeps the 1 point and no comments a post had when it was collected, and
/// takes days to correct them. Until then neither is shown.
const SETTLING: i64 = 5 * 24 * 3600;

/// A reply, flattened from the archive's tree in reading order.
pub(crate) struct Reply {
    pub(crate) id: String,
    author: String,
    score: i64,
    body: String,
    parent: Option<usize>,
    depth: usize,
    /// Replies the archive left out of its tree.
    hidden: u64,
    pub(crate) linked: bool,
}
fn reply(c: &Value, parent: Option<usize>, depth: usize) -> Reply {
    Reply {
        id: val(c, "id").to_owned(),
        author: val(c, "author").to_owned(),
        score: c["score"].as_i64().unwrap_or(0),
        body: val(c, "body").trim().to_owned(),
        parent,
        depth,
        hidden: 0,
        linked: false,
    }
}
fn gone(body: &str) -> bool {
    matches!(body, "[deleted]" | "[removed]")
}
/// Adds the tree's replies to `out`. Removed replies with no answers are dropped.
pub(crate) fn flatten(
    nodes: &Value,
    parent: Option<usize>,
    depth: usize,
    out: &mut Vec<Reply>,
    lost: &mut u64,
) {
    for node in list(nodes) {
        let c = &node["data"];
        if node["kind"] == "more" {
            let count = c["count"].as_u64().unwrap_or(1);
            match parent {
                Some(p) => out[p].hidden += count,
                None => *lost += count,
            }
            continue;
        }
        let at = out.len();
        out.push(reply(c, parent, depth));
        if depth < 30 {
            flatten(
                &c["replies"]["data"]["children"],
                Some(at),
                depth + 1,
                out,
                lost,
            );
        }
        if out.len() == at + 1 && gone(&out[at].body) {
            out.pop();
        }
    }
}
/// Which replies to show. When all do not fit the budget, the lowest scored go
/// first, and a reply stays with the ones it answers.
pub(crate) fn shown(replies: &[Reply], budget: usize) -> Vec<bool> {
    let cost = |r: &Reply| r.body.chars().count() + r.author.len() + 12;
    if replies.iter().map(cost).sum::<usize>() <= budget {
        return vec![true; replies.len()];
    }
    let mut order: Vec<usize> = (0..replies.len()).collect();
    order.sort_by_key(|&i| (std::cmp::Reverse(replies[i].score), replies[i].depth, i));
    let mut keep = vec![false; replies.len()];
    let mut used = 0;
    for i in order {
        let mut chain = Vec::new();
        let mut at = Some(i);
        while let Some(j) = at.filter(|&j| !keep[j]) {
            chain.push(j);
            at = replies[j].parent;
        }
        let added: usize = chain.iter().map(|&j| cost(&replies[j])).sum();
        // A reply too long for what is left must not keep shorter ones out.
        if used + added <= budget || used == 0 {
            used += added;
            for j in chain {
                keep[j] = true;
            }
        }
    }
    keep
}
pub(crate) fn reply_lines(
    replies: &[Reply],
    keep: &[bool],
    scores: bool,
    mut lost: u64,
) -> Vec<String> {
    let mut omitted: Vec<u64> = replies.iter().map(|r| r.hidden).collect();
    for j in (0..replies.len()).rev() {
        if !keep[j] {
            match replies[j].parent {
                Some(p) => omitted[p] += 1 + omitted[j],
                None => lost += 1 + omitted[j],
            }
        }
    }
    // What is left out of a reply's answers is said after the last one shown.
    fn close(open: &mut Vec<(usize, u64)>, depth: usize, lines: &mut Vec<String>) {
        while let Some(&(at, left)) = open.last() {
            if at < depth {
                break;
            }
            open.pop();
            if left > 0 {
                lines.push(format!(
                    "{}  [{left} more replies]",
                    "  ".repeat(at.min(12))
                ));
            }
        }
    }
    let mut lines = Vec::new();
    let mut open = Vec::new();
    for (i, r) in replies.iter().enumerate().filter(|(i, _)| keep[*i]) {
        close(&mut open, r.depth, &mut lines);
        let indent = "  ".repeat(r.depth.min(12));
        let score = if scores {
            format!(" ({})", r.score)
        } else {
            String::new()
        };
        let linked = if r.linked { " (linked)" } else { "" };
        let body = r.body.replace('\n', &format!("\n{indent}  "));
        lines.push(format!("{indent}- u/{}{linked}{score}: {body}", r.author));
        open.push((r.depth, omitted[i]));
    }
    close(&mut open, 0, &mut lines);
    if lost > 0 {
        lines.push(format!("[{lost} more comments]"));
    }
    lines
}
#[derive(Debug, PartialEq)]
enum Target<'a> {
    Post {
        id: &'a str,
        reply: Option<&'a str>,
    },
    /// A subreddit's newest posts.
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
/// The thread a share link leads to, from the path the archive resolved it to.
fn resolved(path: &str) -> Option<(String, Option<String>)> {
    let path = path.split(['?', '#']).next()?;
    let segments: Vec<_> = path.split('/').filter(|s| !s.is_empty()).collect();
    match target("www.reddit.com", &segments) {
        Target::Post { id, reply } => Some((id.to_owned(), reply.map(str::to_owned))),
        _ => None,
    }
}
fn cannot(what: &str) -> anyhow::Error {
    Unreadable(format!(
        "{what} cannot be read here. Reddit threads, share links and a subreddit's newest posts can, and a connected browser with the current extension also reads its other lists."
    ))
    .into()
}
/// A subreddit's newest posts in the archive, which runs days behind, so each says when it was
/// made. A list of nothing says nothing: a community that does not exist, or that the archive
/// lacks, is told as such, so that Reddit's own reason can take its place.
fn archived_posts(subreddit: &str, posts: &Value) -> Result<String> {
    let found = list(posts);
    if found.is_empty() {
        return Err(Unreadable(format!(
            "The Reddit archive has no posts for r/{subreddit}."
        ))
        .into());
    }
    let lines = found.iter().map(|p| {
        format!(
            "- [{}](https://www.reddit.com/comments/{}/) · {}{}",
            val(p, "title"),
            val(p, "id"),
            date(p),
            counts(p, false)
        )
    });
    Ok(format!(
        "# r/{subreddit}: latest archived posts\n\n{}",
        lines.collect::<Vec<_>>().join("\n")
    ))
}
async fn reddit(r: &Reader, host: &str, path: &[&str]) -> Result<Option<String>> {
    match target(host, path) {
        Target::Post { id, reply } => thread(r, id, reply).await.map(Some),
        Target::Share => {
            let link = format!("/{}", path.join("/"));
            let found = archive(r, "short_links", &[("paths", link.as_str())]).await?;
            let to = found.get(0).map(|f| val(f, "resolved_path"));
            let (id, reply) = to
                .and_then(resolved)
                .ok_or_else(|| Unreadable("This share link is not in the archive.".into()))?;
            thread(r, &id, reply.as_deref()).await.map(Some)
        }
        Target::Listing(subreddit) => {
            let posts = archive(
                r,
                "posts/search",
                &[("subreddit", subreddit), ("limit", "25"), ("sort", "desc")],
            )
            .await?;
            archived_posts(subreddit, &posts).map(Some)
        }
        Target::Other => Err(cannot("This Reddit page")),
    }
}
/// Whether the archive's score and comment count for a post are real yet.
fn settled(post: &Value) -> bool {
    Utc::now().timestamp() - post["created_utc"].as_i64().unwrap_or(0) >= SETTLING
}
fn date(post: &Value) -> String {
    DateTime::from_timestamp(post["created_utc"].as_i64().unwrap_or(0), 0)
        .map(|d| d.format("%Y-%m-%d").to_string())
        .unwrap_or_default()
}
/// ` · 17 points · 58 comments` once the numbers are real: the archive's are not for days,
/// and a browser's always are.
fn counts(post: &Value, live: bool) -> String {
    let count = |n: &Value, noun: &str| {
        let n = n.as_i64().unwrap_or(0);
        format!(" · {n} {noun}{}", if n == 1 { "" } else { "s" })
    };
    if !live && !settled(post) {
        return String::new();
    }
    count(&post["score"], "point") + &count(&post["num_comments"], "comment")
}
pub(crate) fn header(p: &Value, live: bool) -> String {
    let mut text = format!(
        "# {}\nr/{} · u/{} · {}{}",
        val(p, "title"),
        val(p, "subreddit"),
        val(p, "author"),
        date(p),
        counts(p, live)
    );
    let body = val(p, "selftext").trim();
    if !body.is_empty() && !gone(body) {
        text.push_str(&format!("\n\n{body}"));
    }
    if p["is_self"] == false {
        text.push_str(&format!("\n\n{}", val(p, "url")));
    }
    text
}
/// The replies of a thread, or the one a link names with what it answers and what answers it.
async fn fetch_replies(r: &Reader, id: &str, linked: Option<&str>) -> Result<(Vec<Reply>, u64)> {
    let mut out = Vec::new();
    let mut lost = 0;
    let Some(cid) = linked else {
        let tree = archive(
            r,
            "comments/tree",
            &[("link_id", id), ("limit", REPLY_LIMIT)],
        )
        .await?;
        flatten(&tree, None, 0, &mut out, &mut lost);
        return Ok((out, lost));
    };
    let found = archive(r, "comments/ids", &[("ids", cid)]).await?;
    let c = found
        .get(0)
        .context("The linked reply is not in the archive")?;
    // What it answers, oldest first.
    let mut above = Vec::new();
    let mut parent = val(c, "parent_id").to_owned();
    for _ in 0..8 {
        let Some(pid) = parent.strip_prefix("t1_") else {
            break;
        };
        let data = archive(r, "comments/ids", &[("ids", pid)]).await?;
        let Some(p) = data.get(0) else { break };
        above.push(p.clone());
        parent = val(p, "parent_id").to_owned();
    }
    above.reverse();
    for (depth, p) in above.iter().enumerate() {
        out.push(reply(p, depth.checked_sub(1), depth));
    }
    let at = out.len();
    let mut mine = reply(c, at.checked_sub(1), at);
    mine.linked = true;
    out.push(mine);
    let kids = archive(
        r,
        "comments/tree",
        &[("link_id", id), ("parent_id", cid), ("limit", REPLY_LIMIT)],
    )
    .await?;
    flatten(&kids, Some(at), at + 1, &mut out, &mut lost);
    Ok((out, lost))
}
async fn thread(r: &Reader, id: &str, linked: Option<&str>) -> Result<String> {
    let wanted = [("ids", id)];
    let (posts, (replies, lost)) = tokio::try_join!(
        archive(r, "posts/ids", &wanted),
        fetch_replies(r, id, linked)
    )?;
    let post = posts
        .get(0)
        .ok_or_else(|| anyhow!("The archive does not have this thread"))?;
    let mut text = header(post, false);
    if replies.is_empty() && lost == 0 {
        // Fresh threads have replies the archive has not collected yet.
        if !settled(post) || post["num_comments"].as_i64().unwrap_or(0) > 0 {
            return Err(Partial(text).into());
        }
        text.push_str("\n\nNo comments.");
        return Ok(text);
    }
    let keep = shown(&replies, REPLY_BUDGET);
    let lines = reply_lines(&replies, &keep, settled(post), lost);
    Ok(format!("{text}\n\n{}", lines.join("\n")))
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
    fn an_empty_archive_list_is_told_as_nothing_found() {
        let none = json!([]);
        assert_eq!(
            archived_posts("nosuchsub", &none).unwrap_err().to_string(),
            "The Reddit archive has no posts for r/nosuchsub."
        );
        let some = json!([{"id": "abc", "title": "Hello", "created_utc": 1_700_000_000, "score": 12, "num_comments": 3}]);
        assert_eq!(
            archived_posts("rust", &some).unwrap(),
            "# r/rust: latest archived posts\n\n- [Hello](https://www.reddit.com/comments/abc/) · 2023-11-14 · 12 points · 3 comments"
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

    #[test]
    fn share_links_lead_to_their_thread() {
        let resolved_to = |path| resolved(path);
        assert_eq!(
            resolved_to("/r/rust/comments/1hy0fza/comment/m6g6z6n/?context=3&share_id=x"),
            Some(("1hy0fza".to_owned(), Some("m6g6z6n".to_owned())))
        );
        assert_eq!(
            resolved_to("/r/rust/comments/1hy0fza/some_title/"),
            Some(("1hy0fza".to_owned(), None))
        );
        assert_eq!(resolved_to("/r/rust/"), None);
        assert_eq!(resolved_to(""), None);
    }

    #[test]
    fn pages_that_cannot_be_read_say_so_at_once() {
        let error = cannot("This Reddit page");
        assert!(error.is::<Unreadable>());
        assert!(
            error
                .to_string()
                .starts_with("This Reddit page cannot be read here.")
        );
    }

    fn tree() -> Value {
        json!([
            {"kind":"t1","data":{"author":"a","score":50,"body":"Top comment","replies":{"data":{"children":[
                {"kind":"t1","data":{"author":"b","score":5,"body":"A reply\nover two lines","replies":""}},
                {"kind":"t1","data":{"author":"c","score":1,"body":"[removed]","replies":""}},
                {"kind":"more","data":{"count":3}}
            ]}}}},
            {"kind":"t1","data":{"author":"d","score":9,"body":"Second","replies":""}},
            {"kind":"more","data":{"count":7}}
        ])
    }
    fn flat() -> (Vec<Reply>, u64) {
        let (mut out, mut lost) = (Vec::new(), 0);
        flatten(&tree(), None, 0, &mut out, &mut lost);
        (out, lost)
    }

    #[test]
    fn replies_are_compact_lines() {
        let (replies, lost) = flat();
        // The removed reply with no answers is gone, and stubs are counted.
        assert_eq!(
            replies
                .iter()
                .map(|r| r.author.as_str())
                .collect::<Vec<_>>(),
            ["a", "b", "d"]
        );
        assert_eq!((replies[0].hidden, lost), (3, 7));
        let keep = shown(&replies, REPLY_BUDGET);
        assert_eq!(
            reply_lines(&replies, &keep, true, lost).join("\n"),
            "- u/a (50): Top comment\n  - u/b (5): A reply\n    over two lines\n  [3 more replies]\n- u/d (9): Second\n[7 more comments]"
        );
        // Scores mean nothing for a day and a half, so they are left out.
        let lines = reply_lines(&replies, &keep, false, 0);
        assert_eq!(lines[0], "- u/a: Top comment");
    }

    #[test]
    fn a_long_thread_loses_its_lowest_scored_replies() {
        let (replies, lost) = flat();
        // Room for two of the three: the second comment outscores the reply, so the reply goes
        // and its parent says how many answers were left out, the ones it had and this one.
        let keep = shown(&replies, 50);
        assert_eq!(keep, [true, false, true]);
        assert_eq!(
            reply_lines(&replies, &keep, true, lost).join("\n"),
            "- u/a (50): Top comment\n  [4 more replies]\n- u/d (9): Second\n[7 more comments]"
        );

        // Something is always shown, even when the first reply alone is over the budget.
        assert_eq!(shown(&replies, 1), [true, false, false]);

        // A reply that is shown brings the comments it answers.
        let mut deep = replies;
        deep[0].score = 0;
        deep[1].score = 99;
        assert_eq!(shown(&deep, 1), [true, true, false]);
    }

    #[test]
    fn a_thread_starts_with_its_facts() {
        let old = json!({"title":"Why","subreddit":"rust","author":"x","created_utc":1_700_000_000,
            "score":121,"num_comments":99,"selftext":"Body text","is_self":true,"url":"https://www.reddit.com/r/rust/comments/a/"});
        assert_eq!(
            header(&old, false),
            "# Why\nr/rust · u/x · 2023-11-14 · 121 points · 99 comments\n\nBody text"
        );
        let fresh = json!({"title":"New","subreddit":"rust","author":"y","created_utc":Utc::now().timestamp(),
            "score":1,"num_comments":0,"selftext":"[removed]","is_self":false,"url":"https://example.com/a"});
        let text = header(&fresh, false);
        assert!(text.starts_with("# New\nr/rust · u/y · "), "{text}");
        assert!(
            !text.contains("points") && !text.contains("[removed]"),
            "{text}"
        );
        assert!(text.ends_with("\n\nhttps://example.com/a"), "{text}");
    }
}

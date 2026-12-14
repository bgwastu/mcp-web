//! Web search. The browser extension on a connected machine (a "node") answers from
//! Google AI Mode; Parallel Search answers when no node can.

use crate::db;
use anyhow::{Context, Result, anyhow, bail, ensure};
use axum::extract::ws::{CloseFrame, Message, WebSocket};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::SqlitePool;
use std::{
    collections::HashMap,
    sync::{Mutex, MutexGuard},
    time::Duration,
};
use subtle::ConstantTimeEq;
use tokio::{
    sync::mpsc,
    time::{Instant, timeout, timeout_at},
};
use url::Url;

/// Appended to every Google query, to keep disagreements in the answer and the
/// closing offers out. Keep it short: a long instruction is searched for instead
/// of followed.
const ANSWER_STYLE: &str = " (Keep the nuances and disagreements, citing forum discussions. Do not ask questions or offer further help.)";
/// Ends every answer, so the agent reads the pages rather than stopping here.
const READ_SOURCES: &str = "Next: a search answer can lose caveats and disagreements. Before relying on it, use fetch on the sources that matter. For opinions and firsthand experience, read the Reddit and forum threads; fetch returns Reddit threads with their comments.";
// A sleeping laptop keeps its socket open for a while, so a node must say it took the job.
const ACK: Duration = Duration::from_secs(3);
const ATTEMPT: Duration = Duration::from_secs(20);
// All nodes together. What is left of the client's minute is for the fallback.
const NODES: Duration = Duration::from_secs(25);
const SILENCE: Duration = Duration::from_secs(60);
const CAPTCHA_REST: Duration = Duration::from_secs(30 * 60);
const QUOTA_REST: Duration = Duration::from_secs(6 * 3600);

const PARALLEL_URL: &str = "https://api.parallel.ai/v1/search";

#[derive(Serialize, Deserialize)]
pub struct Answer {
    pub text: String,
}

#[derive(Deserialize)]
struct Hello {
    token: String,
    id: String,
    name: String,
    #[serde(default)]
    version: String,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
enum FromNode {
    Ping,
    Ack {
        job: u64,
    },
    Result {
        job: u64,
        #[serde(default)]
        markdown: String,
        #[serde(default)]
        citations: Vec<String>,
        error: Option<String>,
    },
}

enum Event {
    Ack,
    Done {
        markdown: String,
        citations: Vec<String>,
        error: Option<String>,
    },
}

struct Node {
    name: String,
    connection: u64,
    outbox: mpsc::UnboundedSender<String>,
    jobs: HashMap<u64, mpsc::UnboundedSender<Event>>,
}

#[derive(Default)]
struct State {
    online: HashMap<String, Node>,
    // Kept apart from `online` so that reconnecting does not end a rest.
    resting: HashMap<String, (Instant, String)>,
    counter: u64,
}

#[derive(Default)]
pub struct Nodes {
    state: Mutex<State>,
    // Serialize registration and removal across SQLite and the live socket map.
    registration: tokio::sync::Mutex<()>,
}

struct Job<'a> {
    nodes: &'a Nodes,
    node: String,
    name: String,
    id: u64,
    events: mpsc::UnboundedReceiver<Event>,
}
impl Drop for Job<'_> {
    fn drop(&mut self) {
        let mut state = self.nodes.state();
        if let Some(node) = state.online.get_mut(&self.node)
            && node.jobs.remove(&self.id).is_some()
        {
            // Answered jobs are already closed by the node; this stops abandoned ones.
            let _ = node
                .outbox
                .send(json!({"type":"cancel","job":self.id}).to_string());
        }
    }
}

impl Nodes {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Run one extension connection until it closes.
    pub async fn serve(&self, mut socket: WebSocket, token: &[u8], db: &SqlitePool) {
        let first = timeout(Duration::from_secs(10), socket.recv()).await;
        let Ok(Some(Ok(Message::Text(text)))) = first else {
            return;
        };
        let hello = serde_json::from_str::<Hello>(&text).ok().filter(|h| {
            bool::from(h.token.as_bytes().ct_eq(token)) && !h.id.is_empty() && h.id.len() <= 100
        });
        let Some(hello) = hello else {
            let _ = socket
                .send(Message::Close(Some(CloseFrame {
                    code: 4001,
                    reason: "unauthorized".into(),
                })))
                .await;
            return;
        };
        let name: String = hello.name.trim().chars().take(60).collect();
        let name = if name.is_empty() {
            "Browser".to_owned()
        } else {
            name
        };
        let version: String = hello.version.chars().take(30).collect();
        let (outbox, mut inbox) = mpsc::unbounded_channel();
        let guard = self.registration.lock().await;
        match db::saw_node(db, &hello.id, &name, &version).await {
            Ok(true) => (),
            Ok(false) => {
                drop(guard);
                // Older extensions also stop reconnecting on 4001.
                let _ = socket
                    .send(Message::Close(Some(CloseFrame {
                        code: 4001,
                        reason: "removed".into(),
                    })))
                    .await;
                return;
            }
            Err(e) => {
                eprintln!("node write: {e}");
                return;
            }
        }
        let connection = self.join(&hello.id, &name, outbox);
        drop(guard);
        let mut alive = socket
            .send(Message::Text(json!({"type":"ready"}).to_string().into()))
            .await
            .is_ok();
        let mut heard = Instant::now();
        while alive {
            tokio::select! {
                // A newer connection from the same node drops this sender.
                outgoing = inbox.recv() => match outgoing {
                    Some(text) => alive = socket.send(Message::Text(text.into())).await.is_ok(),
                    None => break,
                },
                incoming = timeout_at(heard + SILENCE, socket.recv()) => match incoming {
                    Ok(Some(Ok(Message::Text(text)))) => {
                        heard = Instant::now();
                        match serde_json::from_str::<FromNode>(&text) {
                            Ok(FromNode::Ping) => {
                                alive = socket
                                    .send(Message::Text(json!({"type":"pong"}).to_string().into()))
                                    .await
                                    .is_ok();
                            }
                            Ok(message) => self.deliver(&hello.id, message),
                            Err(e) => eprintln!("node message: {e}"),
                        }
                    }
                    Ok(Some(Ok(Message::Ping(_) | Message::Pong(_)))) => heard = Instant::now(),
                    _ => break,
                },
            }
        }
        let _guard = self.registration.lock().await;
        if self.leave(&hello.id, connection)
            && let Err(e) = db::saw_node(db, &hello.id, &name, &version).await
        {
            eprintln!("node write: {e}");
        }
    }

    pub async fn remove(&self, db: &SqlitePool, id: &str) -> Result<()> {
        let _guard = self.registration.lock().await;
        db::remove_node(db, id).await?;
        // Dropping the senders ends the socket loop and releases waiting searches.
        self.state().online.remove(id);
        Ok(())
    }

    fn join(&self, id: &str, name: &str, outbox: mpsc::UnboundedSender<String>) -> u64 {
        let mut state = self.state();
        state.counter += 1;
        let connection = state.counter;
        state.online.insert(
            id.to_owned(),
            Node {
                name: name.to_owned(),
                connection,
                outbox,
                jobs: HashMap::new(),
            },
        );
        connection
    }

    fn leave(&self, id: &str, connection: u64) -> bool {
        let mut state = self.state();
        if state
            .online
            .get(id)
            .is_some_and(|n| n.connection == connection)
        {
            state.online.remove(id);
            return true;
        }
        false
    }

    fn deliver(&self, id: &str, message: FromNode) {
        let (job, event) = match message {
            FromNode::Ping => return,
            FromNode::Ack { job } => (job, Event::Ack),
            FromNode::Result {
                job,
                markdown,
                citations,
                error,
            } => (
                job,
                Event::Done {
                    markdown,
                    citations,
                    error,
                },
            ),
        };
        let state = self.state();
        if let Some(sender) = state.online.get(id).and_then(|n| n.jobs.get(&job)) {
            let _ = sender.send(event);
        }
    }

    /// Whether a node is connected, and for how long and why it is resting.
    pub fn status(&self, id: &str) -> Value {
        let state = self.state();
        let rest = state
            .resting
            .get(id)
            .filter(|(until, _)| *until > Instant::now());
        json!({
            "online": state.online.contains_key(id),
            "active": state.online.get(id).map_or(0, |n| n.jobs.len()),
            "resting_seconds": rest.map(|(until, _)| (*until - Instant::now()).as_secs()),
            "reason": rest.map(|(_, reason)| reason),
        })
    }

    /// Hand the command to an idle node that has not been tried yet. A resting
    /// node is one Google turned away, so it still takes other work.
    fn assign(&self, mut command: Value, tried: &[String]) -> Option<Job<'_>> {
        let google = command["type"] == "search";
        let mut state = self.state();
        let now = Instant::now();
        state.resting.retain(|_, (until, _)| *until > now);
        let id = state
            .online
            .iter()
            .filter(|(id, _)| !(tried.contains(id) || google && state.resting.contains_key(*id)))
            .min_by_key(|(_, n)| (n.jobs.len(), u64::MAX - n.connection))
            .map(|(id, _)| id.clone())?;
        state.counter += 1;
        let job = state.counter;
        let node = state.online.get_mut(&id)?;
        let (sender, events) = mpsc::unbounded_channel();
        node.jobs.insert(job, sender);
        command["job"] = job.into();
        let _ = node.outbox.send(command.to_string());
        Some(Job {
            nodes: self,
            name: node.name.clone(),
            node: id,
            id: job,
            events,
        })
    }

    pub async fn search(&self, query: &str) -> Result<Answer> {
        let command = json!({"type":"search","query":format!("{query}{ANSWER_STYLE}")});
        let (name, markdown, citations) = self.run(command).await?;
        Ok(Answer {
            text: google_answer(&name, &markdown, &citations),
        })
    }

    /// A Reddit thread, or one reply in it, as a connected browser shows it.
    pub async fn reddit(&self, post: &str, comment: Option<&str>) -> Result<String> {
        let command = json!({"type":"reddit","post":post,"comment":comment});
        Ok(self.run(command).await?.1)
    }

    /// Try nodes until one returns text, with its name and the links it cited.
    async fn run(&self, command: Value) -> Result<(String, String, Vec<String>)> {
        let end = Instant::now() + NODES;
        let mut tried = Vec::new();
        let mut failure = anyhow!("no browser is connected");
        while Instant::now() + ACK < end {
            let Some(mut job) = self.assign(command.clone(), &tried) else {
                if tried.is_empty() && !self.state().online.is_empty() {
                    failure = anyhow!("every connected browser is resting");
                }
                break;
            };
            tried.push(job.node.clone());
            match self.wait(&mut job, end).await {
                Ok((markdown, citations)) => return Ok((job.name.clone(), markdown, citations)),
                Err(e) => failure = e.context(job.name.clone()),
            }
        }
        Err(failure)
    }

    async fn wait(&self, job: &mut Job<'_>, end: Instant) -> Result<(String, Vec<String>)> {
        let start = Instant::now();
        match timeout(ACK, job.events.recv()).await {
            Ok(Some(Event::Ack)) => {}
            Ok(Some(done @ Event::Done { .. })) => return self.finish(job, done),
            Ok(None) => bail!("disconnected"),
            Err(_) => bail!("did not respond"),
        }
        let deadline = end.min(start + ATTEMPT);
        loop {
            match timeout_at(deadline, job.events.recv()).await {
                Ok(Some(Event::Ack)) => {}
                Ok(Some(done)) => return self.finish(job, done),
                Ok(None) => bail!("disconnected"),
                Err(_) => bail!("timed out"),
            }
        }
    }

    fn finish(&self, job: &Job<'_>, done: Event) -> Result<(String, Vec<String>)> {
        let Event::Done {
            markdown,
            citations,
            error,
        } = done
        else {
            bail!("unexpected reply");
        };
        if let Some(error) = error {
            let rest = match error.as_str() {
                "captcha" => Some((CAPTCHA_REST, "Google asked for a CAPTCHA")),
                "quota" => Some((QUOTA_REST, "Google AI Mode usage limit reached")),
                _ => None,
            };
            if let Some((length, reason)) = rest {
                self.state().resting.insert(
                    job.node.clone(),
                    (Instant::now() + length, reason.to_owned()),
                );
                bail!("{reason}");
            }
            bail!(
                "extension error: {}",
                error.chars().take(100).collect::<String>()
            );
        }
        ensure!(
            !without_page_chrome(&markdown, &[]).is_empty(),
            "empty answer"
        );
        Ok((markdown, citations))
    }
}

fn excluded(url: &str) -> bool {
    Url::parse(url).ok().is_some_and(|u| {
        u.host_str()
            .is_some_and(|h| h == "medium.com" || h.ends_with(".medium.com"))
    })
}

/// Tidies what Google's page markup leaves in an answer: screen reader highlight
/// markers are dropped, and links with no text become the number of their source.
fn without_page_chrome(markdown: &str, sources: &[&str]) -> String {
    let mut text = markdown.to_owned();
    // Google also spaces the end marker away from the punctuation that follows.
    for mark in [",", ".", ";", ":"] {
        text = text.replace(&format!(r" \[Highlight end\] {mark}"), mark);
    }
    for marker in [r"\[Highlight start\]", r"\[Highlight end\]"] {
        text = text
            .replace(&format!("{marker} "), "")
            .replace(&format!(" {marker}"), "")
            .replace(marker, "");
    }
    // Only web links: `[](int x)` in code is a C++ lambda.
    let mut from = 0;
    while let Some(start) = text[from..].find("[](http").map(|i| from + i) {
        let mut depth = 0;
        let end = text[start + 2..].find(|c| {
            depth += match c {
                '(' => 1,
                ')' => -1,
                _ => 0,
            };
            depth == 0
        });
        let Some(end) = end else {
            from = start + 2;
            continue;
        };
        // The source list has Google's text fragments stripped.
        let url = text[start + 3..start + 2 + end].split("#:~:text=").next();
        let number = sources.iter().position(|source| Some(*source) == url);
        let mark = number.map_or(String::new(), |i| format!(" [{}]", i + 1));
        text.replace_range(start..start + 2 + end + 1, &mark);
        from = start + mark.len();
    }
    text.trim().to_owned()
}

fn google_answer(node: &str, markdown: &str, citations: &[String]) -> String {
    let sources: Vec<&str> = citations
        .iter()
        .map(String::as_str)
        .filter(|u| !excluded(u))
        .take(20)
        .collect();
    let markdown = without_page_chrome(markdown, &sources);
    let mut text = format!("Source: Google AI Mode, via {node}\n\n{markdown}");
    for (i, url) in sources.iter().enumerate() {
        if i == 0 {
            text.push_str("\n\nSources\n");
        }
        text.push_str(&format!("[{}] {url}\n", i + 1));
    }
    format!("{}\n\n{READ_SOURCES}\n", text.trim_end())
}

/// `site:` is a Google operator; Parallel takes domains as a setting instead.
fn parallel_request(query: &str) -> Value {
    let (sites, words): (Vec<_>, Vec<_>) = query
        .split_whitespace()
        .partition(|w| w.len() > 5 && w.starts_with("site:"));
    let words = if words.is_empty() {
        query.to_owned()
    } else {
        words.join(" ")
    };
    let sites: Vec<_> = sites
        .iter()
        .filter_map(|s| s[5..].split('/').next())
        .filter(|s| s.contains('.'))
        .collect();
    let policy = if sites.is_empty() {
        json!({"exclude_domains":["medium.com"]})
    } else {
        json!({"include_domains":sites})
    };
    json!({
        "objective": words,
        "search_queries": [words.chars().take(200).collect::<String>()],
        "mode": "advanced",
        "max_chars_total": 12_000,
        "advanced_settings": {"max_results": 8, "source_policy": policy},
    })
}

fn parallel_answer(reason: &str, response: &Value) -> Result<String> {
    let results = response["results"]
        .as_array()
        .context("Parallel returned no result list")?;
    ensure!(!results.is_empty(), "Parallel found no results");
    let mut text = format!(
        "Source: Parallel Search, because Google AI Mode was unavailable ({reason}). These are page excerpts, not a summary.\n"
    );
    for (i, result) in results.iter().enumerate() {
        let url = result["url"].as_str().unwrap_or_default();
        // Titles can arrive with line breaks and indentation from the page.
        let title = result["title"].as_str().unwrap_or_default();
        let title = title.split_whitespace().collect::<Vec<_>>().join(" ");
        text.push_str(&format!("\n[{}] {title}\n{url}\n", i + 1));
        if let Some(date) = result["publish_date"].as_str() {
            text.push_str(&format!("Published: {date}\n"));
        }
        for excerpt in result["excerpts"].as_array().into_iter().flatten() {
            if let Some(excerpt) = excerpt.as_str() {
                text.push_str(&format!("\n{}\n", excerpt.trim()));
            }
        }
    }
    text.push_str(&format!("\n{READ_SOURCES}\n"));
    Ok(text)
}

pub async fn parallel(
    http: &reqwest::Client,
    key: &str,
    query: &str,
    reason: &str,
) -> Result<String> {
    ensure!(
        !key.is_empty(),
        "Search is unavailable: {reason}, and PARALLEL_API_KEY is not set"
    );
    let response = http
        .post(PARALLEL_URL)
        .header("x-api-key", key)
        .timeout(Duration::from_secs(25))
        .json(&parallel_request(query))
        .send()
        .await
        .context("Parallel Search is unreachable")?;
    let status = response.status();
    ensure!(
        status.is_success(),
        "Search failed: Google AI Mode was unavailable ({reason}) and Parallel Search returned HTTP {status}"
    );
    parallel_answer(reason, &response.json().await?)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn result(job: u64, markdown: &str, error: Option<&str>) -> FromNode {
        FromNode::Result {
            job,
            markdown: markdown.to_owned(),
            citations: vec![
                "https://example.com/a".to_owned(),
                "https://x.medium.com/b".to_owned(),
            ],
            error: error.map(str::to_owned),
        }
    }

    fn join(nodes: &Nodes, id: &str) -> mpsc::UnboundedReceiver<String> {
        let (outbox, inbox) = mpsc::unbounded_channel();
        nodes.join(id, id, outbox);
        inbox
    }

    async fn job(inbox: &mut mpsc::UnboundedReceiver<String>) -> u64 {
        let message: Value = serde_json::from_str(&inbox.recv().await.unwrap()).unwrap();
        assert!(
            message["query"].is_null()
                || message["query"].as_str().unwrap().ends_with(ANSWER_STYLE)
        );
        message["job"].as_u64().unwrap()
    }

    #[tokio::test]
    async fn removal_closes_jobs_and_blocks_stale_reconnects() {
        let dir = std::env::temp_dir().join(format!("mcp-removal-{}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        let db = db::open(&dir).await.unwrap();
        let nodes = Nodes::default();
        assert!(db::saw_node(&db, "a", "Laptop", "1").await.unwrap());
        let mut inbox = join(&nodes, "a");
        let mut pending = nodes.assign(json!({"type":"search"}), &[]).unwrap();
        job(&mut inbox).await;
        nodes.remove(&db, "a").await.unwrap();
        assert!(inbox.recv().await.is_none());
        assert!(pending.events.recv().await.is_none());
        assert!(nodes.assign(json!({"type":"search"}), &[]).is_none());
        assert!(!db::saw_node(&db, "a", "Laptop", "1").await.unwrap());
        assert!(db::saw_node(&db, "b", "Laptop", "2").await.unwrap());
        assert_eq!(
            db::usage(&db, true).await.unwrap()["nodes"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        db.close().await;
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_node_answers() {
        let nodes = Nodes::default();
        let mut laptop = join(&nodes, "laptop");
        let (answer, ()) = tokio::join!(nodes.search("q"), async {
            let id = job(&mut laptop).await;
            nodes.deliver("laptop", FromNode::Ack { job: id });
            nodes.deliver("laptop", result(id, "Hello", None));
        });
        assert_eq!(
            answer.unwrap().text,
            format!(
                "Source: Google AI Mode, via laptop\n\nHello\n\nSources\n[1] https://example.com/a\n\n{READ_SOURCES}\n"
            )
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_resting_node_still_reads_reddit() {
        let nodes = Nodes::default();
        let mut laptop = join(&nodes, "laptop");
        nodes.state().resting.insert(
            "laptop".to_owned(),
            (Instant::now() + CAPTCHA_REST, "CAPTCHA".to_owned()),
        );
        let (thread, ()) = tokio::join!(nodes.reddit("abc", None), async {
            let message: Value = serde_json::from_str(&laptop.recv().await.unwrap()).unwrap();
            assert_eq!(message["type"], "reddit");
            assert_eq!(message["post"], "abc");
            let id = message["job"].as_u64().unwrap();
            nodes.deliver("laptop", result(id, "# Title", None));
        });
        assert_eq!(thread.unwrap(), "# Title");
    }

    #[test]
    fn page_chrome_is_dropped() {
        let answer = concat!(
            r"Version \[Highlight start\] [1.0](https://a.dev/) \[Highlight end\] , out now.",
            "[](https://en.wikipedia.org/wiki/A_(b))[](https://b.dev/#:~:text=x)",
        );
        assert_eq!(
            without_page_chrome(answer, &["https://b.dev/"]),
            "Version [1.0](https://a.dev/), out now. [1]"
        );
        let code = "```cpp\nauto f = [](int x) { return x; };\n```";
        assert_eq!(without_page_chrome(code, &[]), code);
    }

    #[tokio::test(start_paused = true)]
    async fn no_node_or_a_silent_node_fails_quickly() {
        let nodes = Nodes::default();
        let error = nodes.search("q").await.err().unwrap();
        assert_eq!(error.to_string(), "no browser is connected");

        let mut asleep = join(&nodes, "laptop");
        let start = Instant::now();
        let error = nodes.search("q").await.err().unwrap();
        assert_eq!(format!("{error:#}"), "laptop: did not respond");
        assert_eq!(start.elapsed(), ACK);
        job(&mut asleep).await;
        let cancel: Value = serde_json::from_str(&asleep.recv().await.unwrap()).unwrap();
        assert_eq!(cancel["type"], "cancel");
    }

    #[tokio::test(start_paused = true)]
    async fn a_captcha_moves_on_and_rests_the_node() {
        let nodes = Nodes::default();
        let mut old = join(&nodes, "desktop");
        let mut new = join(&nodes, "laptop");
        let (answer, ()) = tokio::join!(nodes.search("q"), async {
            let id = job(&mut new).await;
            nodes.deliver("laptop", result(id, "", Some("captcha")));
            let id = job(&mut old).await;
            nodes.deliver("desktop", result(id, "From the other one", None));
        });
        assert!(answer.unwrap().text.contains("via desktop"));
        assert_eq!(nodes.status("laptop")["resting_seconds"], 1800);

        // Reconnecting does not end the rest.
        let _again = join(&nodes, "laptop");
        assert!(
            nodes
                .assign(json!({"type":"search"}), &["desktop".to_owned()])
                .is_none()
        );
    }

    #[test]
    fn site_operators_become_domains() {
        let request = parallel_request("rust async site:docs.rs/tokio");
        assert_eq!(request["objective"], "rust async");
        assert_eq!(
            request["advanced_settings"]["source_policy"],
            json!({"include_domains":["docs.rs"]})
        );
        let request = parallel_request("plain question");
        assert_eq!(
            request["advanced_settings"]["source_policy"],
            json!({"exclude_domains":["medium.com"]})
        );
    }

    #[test]
    fn parallel_results_are_labelled() {
        let text = parallel_answer(
            "no browser is connected",
            &json!({"results":[{"url":"https://example.com","title":"Example","publish_date":"2026-01-01","excerpts":["One"]}]}),
        )
        .unwrap();
        assert!(text.starts_with("Source: Parallel Search"));
        assert!(text.contains("[1] Example\nhttps://example.com\nPublished: 2026-01-01\n\nOne\n"));
        assert!(parallel_answer("x", &json!({"results":[]})).is_err());
    }
}

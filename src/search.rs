//! Web search. The browser extension on a connected machine (a "node") answers from
//! Google AI Mode, and a search waits for a node that is busy or resting before it gives
//! up on it. Parallel's research answers only when no node can in time.

use crate::{
    db,
    reddit::{self, Refused},
};
use anyhow::{Context, Result, anyhow, bail, ensure};
use axum::extract::ws::{CloseFrame, Message, WebSocket};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::SqlitePool;
use std::{
    collections::HashMap,
    fmt,
    sync::{Mutex, MutexGuard},
    time::Duration,
};
use subtle::ConstantTimeEq;
use tokio::{
    sync::{Notify, mpsc},
    time::{Instant, timeout, timeout_at},
};
use url::Url;

/// Added to every question for Google, as words, which Google follows like any others. In
/// AI Mode "Be brief" gave a 1,500-character answer on one question and only a list of web
/// links on another; this gave 3,200 to 6,000 characters from 6 to 18 links on four, with
/// the wrong assumptions in the question corrected and the disagreements listed. Asking for
/// the primary source of each claim took one question from 1 link in the text to 12, with
/// the dates in their labels; a trivial question stayed as short as before.
const RESEARCH: &str = "Research thoroughly: use many independent sources, primary documentation and firsthand reports. Be objective and critical, not agreeable: correct wrong assumptions, flag promotional bias, show where sources disagree, and say how sure you are. Link the primary source of each claim (the announcement, advisory, filing or repository), not only coverage of it, and date what you report.";
const TERSE: &str = "No filler, no follow-up questions.";

/// The words added to a question for Google, as one parenthesis.
fn answer_style() -> String {
    format!(" ({})", instructions())
}

/// The same words, as Parallel's instructions.
fn instructions() -> String {
    format!("{RESEARCH} {TERSE}")
}
// A sleeping laptop keeps its socket open for a while, so a node must say it took the job.
const ACK: Duration = Duration::from_secs(3);
/// One question to Google. The extension gives up a little sooner, to say why.
const ATTEMPT_SECS: u64 = 90;
const ATTEMPT: Duration = Duration::from_secs(ATTEMPT_SECS);
/// How long a search waits for Google AI Mode before another search answers: for a browser
/// that is busy, or resting after a CAPTCHA, or for the person to solve it.
const PATIENCE_SECS: u64 = 4 * 60;
/// The most a search can take in the browsers: the wait, then one last question.
pub const LONGEST: Duration = Duration::from_secs(PATIENCE_SECS + ATTEMPT_SECS);
// A Reddit thread is not worth minutes: a fetch is waiting for it.
const NODES: Duration = Duration::from_secs(25);
/// Google gets one question at a time from a browser, a few seconds apart, as from a
/// person: bursts are what it takes for a robot.
const GAP: Duration = Duration::from_secs(4);
const GAP_SPREAD_MS: u64 = 4_000;
/// How often one search asks Google before another search answers.
const TRIES: u32 = 3;
/// A browser that drops in the middle of a search usually reconnects within seconds.
const RECONNECT: Duration = Duration::from_secs(30);
const SILENCE: Duration = Duration::from_secs(60);
/// A CAPTCHA rests the node this long, and each one in a row doubles the rest, up to
/// half an hour. Plain questions get through again within minutes, so a fixed half
/// hour kept most of them from Google for nothing.
const CAPTCHA_REST: Duration = Duration::from_secs(60);
const CAPTCHA_REST_MAX: Duration = Duration::from_secs(30 * 60);
const CAPTCHA_REASON: &str = "Google asked for a CAPTCHA";
const QUOTA_REST: Duration = Duration::from_secs(6 * 3600);
/// Reddit lets a session read 100 threads in 10 minutes. The last few are left for the person.
const RESERVE: f64 = 5.0;

pub const PARALLEL_URL: &str = "https://api.parallel.ai/v1/responses";
/// Parallel's research at its lowest effort takes about 15 seconds.
const PARALLEL_TIMEOUT: Duration = Duration::from_secs(90);

#[derive(Serialize, Deserialize)]
pub struct Answer {
    pub text: String,
    /// The browser that read Google, for the request history.
    #[serde(default)]
    pub node: String,
}

#[derive(Deserialize)]
struct Hello {
    token: String,
    id: String,
    name: String,
    #[serde(default)]
    version: String,
    /// What the extension can do besides answer questions for Google.
    #[serde(default)]
    caps: Vec<String>,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
enum FromNode {
    Ping,
    /// The person solved Google's CAPTCHA in that browser.
    Solved,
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
        #[serde(default)]
        quota: Option<Quota>,
    },
}

/// What Reddit says is left of a browser's limit, and the seconds until it starts again.
#[derive(Deserialize, Clone, Copy)]
struct Quota {
    remaining: f64,
    reset: f64,
}

enum Event {
    Ack,
    Done {
        markdown: String,
        citations: Vec<String>,
        error: Option<String>,
        quota: Option<Quota>,
    },
}

struct Running {
    events: mpsc::UnboundedSender<Event>,
    /// A question for Google, as opposed to a Reddit thread.
    google: bool,
}

struct Node {
    name: String,
    caps: Vec<String>,
    connection: u64,
    outbox: mpsc::UnboundedSender<String>,
    jobs: HashMap<u64, Running>,
}

#[derive(Default)]
struct State {
    online: HashMap<String, Node>,
    // Kept apart from `online` so that reconnecting does not end a rest.
    resting: HashMap<String, (Instant, String)>,
    // CAPTCHAs in a row since the node last answered; each doubles the next rest.
    strikes: HashMap<String, u32>,
    // When a node may be asked its next question for Google.
    spaced: HashMap<String, Instant>,
    // What is left of each node's Reddit limit for threads, and when it starts again.
    quota: HashMap<String, (f64, Instant)>,
    counter: u64,
}

#[derive(Default)]
pub struct Nodes {
    state: Mutex<State>,
    // Serialize registration and removal across SQLite and the live socket map.
    registration: tokio::sync::Mutex<()>,
    // Rung when a node frees up, joins, leaves or is let off a rest, for the searches waiting.
    changed: Notify,
}

struct Job<'a> {
    nodes: &'a Nodes,
    node: String,
    name: String,
    id: u64,
    google: bool,
    /// A Reddit read through the node's tab.
    live: bool,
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
        if self.google {
            state
                .spaced
                .insert(self.node.clone(), Instant::now() + gap(self.id));
        }
        drop(state);
        self.nodes.changed.notify_waiters();
    }
}

/// How long a node is left alone after a question for Google, a little different each time.
fn gap(job: u64) -> Duration {
    GAP + Duration::from_millis(job.wrapping_mul(2_654_435_761) % GAP_SPREAD_MS)
}

/// A node that never took the job, and is not asked again within the search.
#[derive(Debug)]
struct Silent;
impl fmt::Display for Silent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("did not respond")
    }
}
impl std::error::Error for Silent {}

/// What a search can do with the nodes at this moment.
enum Assigned<'a> {
    Job(Job<'a>),
    /// Every node it could use is resting, spaced apart or busy. `until` is when the first
    /// rest or pause ends, and `open` says that a node busy with another search may free
    /// up before then.
    Wait {
        until: Option<Instant>,
        open: bool,
        why: anyhow::Error,
    },
    /// Every node it could use has failed it already.
    NoNode,
    /// No node is connected.
    Offline,
}

/// How hard a search tries.
struct Limits {
    /// How long it waits for a node.
    patience: Duration,
    /// How many questions it asks in all.
    tries: u32,
    /// How many times one node may fail it before that node is left out.
    per_node: u32,
}
const GOOGLE: Limits = Limits {
    patience: Duration::from_secs(PATIENCE_SECS),
    tries: TRIES,
    per_node: TRIES,
};
/// A Reddit read is a few requests: it is given less time than a question for Google.
const LIVE: Limits = Limits {
    patience: Duration::from_secs(25),
    tries: 2,
    per_node: 1,
};
const REDDIT: Limits = Limits {
    patience: NODES,
    tries: u32::MAX,
    per_node: 1,
};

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
        let caps = hello
            .caps
            .into_iter()
            .filter(|c| c.len() <= 32)
            .take(8)
            .collect();
        let connection = self.join(&hello.id, &name, caps, outbox);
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
        self.changed.notify_waiters();
        Ok(())
    }

    fn join(
        &self,
        id: &str,
        name: &str,
        caps: Vec<String>,
        outbox: mpsc::UnboundedSender<String>,
    ) -> u64 {
        let mut state = self.state();
        state.counter += 1;
        let connection = state.counter;
        state.online.insert(
            id.to_owned(),
            Node {
                name: name.to_owned(),
                caps,
                connection,
                outbox,
                jobs: HashMap::new(),
            },
        );
        drop(state);
        self.changed.notify_waiters();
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
            drop(state);
            self.changed.notify_waiters();
            return true;
        }
        false
    }

    fn deliver(&self, id: &str, message: FromNode) {
        let (job, event) = match message {
            FromNode::Ping => return,
            FromNode::Solved => {
                let mut state = self.state();
                state
                    .resting
                    .retain(|node, (_, reason)| node != id || *reason != CAPTCHA_REASON);
                state.strikes.remove(id);
                drop(state);
                // Searches waiting out the rest go on at once.
                self.changed.notify_waiters();
                return;
            }
            FromNode::Ack { job } => (job, Event::Ack),
            FromNode::Result {
                job,
                markdown,
                citations,
                error,
                quota,
            } => (
                job,
                Event::Done {
                    markdown,
                    citations,
                    error,
                    quota,
                },
            ),
        };
        let state = self.state();
        if let Some(running) = state.online.get(id).and_then(|n| n.jobs.get(&job)) {
            let _ = running.events.send(event);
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

    /// Hand the command to the best node that is free. For Google that is one not resting,
    /// not asked a question a moment ago and not busy with one; a resting node is one Google
    /// turned away, so it still takes other work. `failed` counts what each node has failed
    /// in this search, and a node that has failed `per_node` times is left out.
    fn assign(
        &self,
        mut command: Value,
        failed: &HashMap<String, u32>,
        per_node: u32,
    ) -> Assigned<'_> {
        let google = command["type"] == "search";
        let live = command["type"] == "reddit_live";
        // Threads count against Reddit's limit; lists are loaded the way a page loads them.
        let threads = live && command["kind"] == "thread";
        let mut state = self.state();
        let now = Instant::now();
        state.resting.retain(|_, (until, _)| *until > now);
        state.spaced.retain(|_, until| *until > now);
        let mut best: Option<(String, (u32, usize, u64))> = None;
        let mut until: Option<Instant> = None;
        let (mut usable, mut open, mut rest, mut spent) = (false, false, false, false);
        for (id, node) in &state.online {
            let failures = failed.get(id).copied().unwrap_or(0);
            if failures >= per_node || (live && !node.caps.iter().any(|c| c == reddit::CAP)) {
                continue;
            }
            usable = true;
            if threads
                && let Some(&(remaining, resets)) = state.quota.get(id)
                && remaining <= RESERVE
                && resets > now
            {
                until = Some(until.map_or(resets, |first| first.min(resets)));
                spent = true;
                continue;
            }
            if google {
                if node.jobs.values().any(|running| running.google) {
                    open = true;
                    continue;
                }
                let resting = state.resting.get(id).map(|(end, _)| *end);
                let free_at = resting
                    .into_iter()
                    .chain(state.spaced.get(id).copied())
                    .max();
                if let Some(at) = free_at {
                    until = Some(until.map_or(at, |first| first.min(at)));
                    rest |= resting.is_some();
                    continue;
                }
            }
            let key = (failures, node.jobs.len(), u64::MAX - node.connection);
            if best.as_ref().is_none_or(|(_, better)| key < *better) {
                best = Some((id.clone(), key));
            }
        }
        let Some((id, _)) = best else {
            return if usable {
                Assigned::Wait {
                    until,
                    open,
                    why: if spent {
                        let wait =
                            until.map_or(0.0, |at| at.saturating_duration_since(now).as_secs_f64());
                        Refused::Quota(wait.ceil() as u64).into()
                    } else if rest {
                        anyhow!("every connected browser is resting")
                    } else {
                        anyhow!("every connected browser is busy")
                    },
                }
            } else if state.online.is_empty() {
                Assigned::Offline
            } else {
                Assigned::NoNode
            };
        };
        state.counter += 1;
        let job = state.counter;
        let Some(node) = state.online.get_mut(&id) else {
            return Assigned::Offline;
        };
        let (events, receiver) = mpsc::unbounded_channel();
        node.jobs.insert(job, Running { events, google });
        command["job"] = job.into();
        let _ = node.outbox.send(command.to_string());
        Assigned::Job(Job {
            nodes: self,
            name: node.name.clone(),
            node: id,
            id: job,
            google,
            live,
            events: receiver,
        })
    }

    /// Google AI Mode's answer.
    pub async fn search(&self, query: &str) -> Result<Answer> {
        let shaped = shape(query);
        let asked = shaped.for_google();
        let command = json!({
            "type": "search",
            "query": format!(
                "{}{}",
                if asked.is_empty() { query } else { &asked },
                answer_style()
            ),
        });
        let (node, markdown, citations) = self.run(command, &GOOGLE).await?;
        let sources = shaped.sources(&citations);
        // Words cannot hold Google to a site as `site:` did. An answer that cites
        // none of the sites asked for is the wrong one, so another search answers.
        ensure!(
            shaped.include.is_empty() || sources.iter().any(|u| on_any(u, &shaped.include)),
            "Google AI Mode cited nothing from {}",
            shaped.include.join(", ")
        );
        Ok(Answer {
            text: google_answer(&markdown, &sources),
            node,
        })
    }

    /// A Reddit thread, or one reply in it, as a connected browser shows it.
    pub async fn reddit(&self, post: &str, comment: Option<&str>) -> Result<String> {
        let command = json!({"type":"reddit","post":post,"comment":comment});
        Ok(self.run(command, &REDDIT).await?.1)
    }

    /// A Reddit thread or list as a connected browser reads it, signed in to Reddit. What comes
    /// back is data, which `Live::render` turns into text. A browser whose limit is nearly
    /// used up is not asked for threads, and one that Reddit turns away says why.
    pub async fn reddit_live(&self, command: Value) -> Result<String> {
        {
            let state = self.state();
            ensure!(!state.online.is_empty(), "no browser is connected");
            ensure!(
                state
                    .online
                    .values()
                    .any(|node| node.caps.iter().any(|c| c == reddit::CAP)),
                "no connected browser has an extension that reads Reddit"
            );
        }
        match self.run(command, &LIVE).await {
            Ok((_, payload, _)) => Ok(payload),
            // Reddit's own reason, without the name of the browser in front of it.
            Err(e) => Err(e.downcast::<Refused>().map_or_else(|e| e, Into::into)),
        }
    }

    /// Whether any browser is connected.
    pub fn online(&self) -> bool {
        !self.state().online.is_empty()
    }

    /// Google AI Mode's answer to a question as it is written: no words added, no sources.
    pub async fn ask(&self, question: &str) -> Result<String> {
        let command = json!({"type": "search", "query": question});
        let (_, markdown, _) = self.run(command, &GOOGLE).await?;
        Ok(without_page_chrome(&markdown, &[]))
    }

    /// Ask nodes until one returns text, with its name and the links it cited. A search
    /// that nothing can take yet waits for a node to free up or a rest to end, as long as
    /// that comes before its deadline; waiting longer would only delay the fallback.
    async fn run(&self, command: Value, limits: &Limits) -> Result<(String, String, Vec<String>)> {
        let end = Instant::now() + limits.patience;
        let mut failed = HashMap::new();
        let mut failure = anyhow!("no browser is connected");
        let mut tries = 0;
        let mut reconnect_by = None;
        while Instant::now() + ACK < end && tries < limits.tries {
            // Listening before looking, so that a change in between is not missed.
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let (until, open) = match self.assign(command.clone(), &failed, limits.per_node) {
                Assigned::NoNode => break,
                Assigned::Offline => {
                    // Only a browser lost during this search is waited for.
                    let by = *reconnect_by.get_or_insert(Instant::now() + RECONNECT);
                    if tries == 0 || Instant::now() >= by {
                        break;
                    }
                    (Some(by), false)
                }
                Assigned::Job(mut job) => {
                    tries += 1;
                    reconnect_by = None;
                    match self.wait(&mut job, end).await {
                        Ok((markdown, citations)) => {
                            return Ok((job.name.clone(), markdown, citations));
                        }
                        Err(e) => {
                            let silent = e.downcast_ref::<Silent>().is_some();
                            *failed.entry(job.node.clone()).or_insert(0) +=
                                if silent { limits.per_node } else { 1 };
                            failure = e.context(job.name.clone());
                        }
                    }
                    continue;
                }
                Assigned::Wait { until, open, why } => {
                    if tries == 0 {
                        failure = why;
                    }
                    (until, open)
                }
            };
            if !open && until.is_none_or(|at| at >= end) {
                break;
            }
            let _ = timeout_at(until.map_or(end, |at| at.min(end)), changed).await;
        }
        Err(failure)
    }

    async fn wait(&self, job: &mut Job<'_>, end: Instant) -> Result<(String, Vec<String>)> {
        let start = Instant::now();
        match timeout(ACK, job.events.recv()).await {
            Ok(Some(Event::Ack)) => {}
            Ok(Some(done @ Event::Done { .. })) => return self.finish(job, done),
            Ok(None) => bail!("disconnected"),
            Err(_) => return Err(Silent.into()),
        }
        // A question for Google is given its time even when the wait is over.
        let deadline = if job.google {
            start + ATTEMPT
        } else {
            end.min(start + ATTEMPT)
        };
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
            quota,
        } = done
        else {
            bail!("unexpected reply");
        };
        if job.live {
            return self.finish_live(job, markdown, error, quota);
        }
        if !job.google {
            if let Some(error) = error {
                bail!(
                    "extension error: {}",
                    error.chars().take(100).collect::<String>()
                );
            }
            ensure!(!markdown.trim().is_empty(), "empty answer");
            return Ok((markdown, citations));
        }
        if let Some(error) = error {
            let mut state = self.state();
            let now = Instant::now();
            let resting = state
                .resting
                .get(&job.node)
                .is_some_and(|(until, _)| *until > now);
            let (length, reason) = match error.as_str() {
                "captcha" if resting => bail!("{CAPTCHA_REASON}"),
                "captcha" => {
                    // A rest that is already running covers the searches that were under way with it.
                    let strikes = state.strikes.entry(job.node.clone()).or_insert(0);
                    *strikes += 1;
                    (rest_after(*strikes), CAPTCHA_REASON)
                }
                "quota" => (QUOTA_REST, "Google AI Mode usage limit reached"),
                _ => bail!(
                    "extension error: {}",
                    error.chars().take(100).collect::<String>()
                ),
            };
            state
                .resting
                .insert(job.node.clone(), (now + length, reason.to_owned()));
            bail!("{reason}");
        }
        ensure!(
            !without_page_chrome(&markdown, &[]).is_empty(),
            "empty answer"
        );
        // Google is answering, so an earlier CAPTCHA no longer counts.
        let mut state = self.state();
        state.strikes.remove(&job.node);
        state
            .resting
            .retain(|node, (_, reason)| *node != job.node || *reason != CAPTCHA_REASON);
        // Now and then AI Mode shows only the web results it found, with nothing written.
        ensure!(!is_results_list(&markdown), "no written answer");
        Ok((markdown, citations))
    }
}

impl Nodes {
    /// What a browser sent for a Reddit read, and what it says is left of its limit.
    fn finish_live(
        &self,
        job: &Job<'_>,
        payload: String,
        error: Option<String>,
        quota: Option<Quota>,
    ) -> Result<(String, Vec<String>)> {
        let mut state = self.state();
        let now = Instant::now();
        if let Some(error) = error {
            let refused = Refused::parse(&error);
            if let Refused::Quota(seconds) = refused {
                let resets = now + Duration::from_secs(seconds);
                state.quota.insert(job.node.clone(), (0.0, resets));
            }
            return Err(refused.into());
        }
        if let Some(Quota { remaining, reset }) = quota {
            let resets = now + Duration::from_secs_f64(reset.max(0.0));
            state.quota.insert(job.node.clone(), (remaining, resets));
        }
        Ok((payload, Vec::new()))
    }
}

/// Whether Google gave only its list of web results ("10 sites", then "Here are top web
/// results for exploring this topic"), which the extension asks for in English.
fn is_results_list(markdown: &str) -> bool {
    let start: String = markdown.chars().take(300).collect();
    start.contains("top web results for exploring this topic")
}

/// How long a node rests after its `strikes`th CAPTCHA in a row.
fn rest_after(strikes: u32) -> Duration {
    CAPTCHA_REST
        .saturating_mul(1 << strikes.saturating_sub(1).min(10))
        .min(CAPTCHA_REST_MAX)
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

/// The answer, then its sources as a numbered list. Nothing says where it came from.
fn google_answer(markdown: &str, sources: &[&str]) -> String {
    let mut text = without_page_chrome(markdown, sources);
    for (i, url) in sources.iter().enumerate() {
        text.push_str(if i == 0 { "\n\n" } else { "\n" });
        text.push_str(&format!("[{}] {url}", i + 1));
    }
    text
}

/// Google's operators, which a search is rid of before Google gets it.
const OPERATORS: [&str; 15] = [
    "site",
    "inurl",
    "intitle",
    "intext",
    "allinurl",
    "allintitle",
    "allintext",
    "inanchor",
    "filetype",
    "ext",
    "before",
    "after",
    "related",
    "cache",
    "link",
];

/// A search in plain words, and the sites it was limited to.
///
/// People rarely type operators, so Google takes them for a bot: in a week of use
/// 41% of the searches with `site:` met a CAPTCHA, against 3% of those without. The
/// domain goes into the words instead, which Google follows most of the time, and
/// an answer that cites none of the sites is thrown away (see `Nodes::search`).
#[derive(Debug, Default, PartialEq)]
struct Shaped {
    words: String,
    include: Vec<String>,
    exclude: Vec<String>,
}

/// The words of a query, kept whole inside quotes.
fn words_of(query: &str) -> Vec<String> {
    let mut words = Vec::new();
    let mut word = String::new();
    let mut quoted = false;
    for c in query.chars() {
        match c {
            '"' => {
                quoted = !quoted;
                word.push(c);
            }
            c if c.is_whitespace() && !quoted => {
                if !word.is_empty() {
                    words.push(std::mem::take(&mut word));
                }
            }
            c => word.push(c),
        }
    }
    if !word.is_empty() {
        words.push(word);
    }
    words
}

/// The host a `site:` value names, when it names one.
fn domain(value: &str) -> Option<String> {
    let value = value.trim_matches('"').to_ascii_lowercase();
    let value = value
        .strip_prefix("https://")
        .or_else(|| value.strip_prefix("http://"))
        .unwrap_or(&value);
    let host = value.split(['/', '?', '#']).next()?;
    let host = host.strip_prefix("www.").unwrap_or(host);
    let valid = host.len() <= 100
        && host.contains('.')
        && host.split('.').all(|label| {
            !label.is_empty()
                && label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        });
    valid.then(|| host.to_owned())
}

/// Drops the parentheses that no longer have a partner, outside quotes.
fn balanced(text: &str) -> String {
    let chars: Vec<char> = text.chars().collect();
    let mut keep = vec![true; chars.len()];
    let mut open = Vec::new();
    let mut quoted = false;
    for (i, c) in chars.iter().enumerate() {
        match c {
            '"' => quoted = !quoted,
            '(' if !quoted => open.push(i),
            ')' if !quoted && open.pop().is_none() => keep[i] = false,
            _ => {}
        }
    }
    for i in open {
        keep[i] = false;
    }
    chars
        .iter()
        .zip(keep)
        .filter_map(|(c, keep)| keep.then_some(*c))
        .collect()
}

/// An operator can hold another (`after:site:x.com`), which only shows once the first
/// is gone, so the words are shaped again until nothing more comes out.
fn shape(query: &str) -> Shaped {
    let mut shaped = shape_once(query);
    for _ in 0..4 {
        let inner = shape_once(&shaped.words);
        if inner.words == shaped.words {
            break;
        }
        shaped.words = inner.words;
        for (all, found) in [
            (&mut shaped.include, inner.include),
            (&mut shaped.exclude, inner.exclude),
        ] {
            for site in found {
                if !all.contains(&site) {
                    all.push(site);
                }
            }
        }
    }
    shaped
}

fn shape_once(query: &str) -> Shaped {
    let mut shaped = Shaped::default();
    let mut words: Vec<String> = Vec::new();
    for word in words_of(query) {
        let body = word.trim_start_matches('(');
        let lead = &word[..word.len() - body.len()];
        let core = body.trim_end_matches(')');
        let trail = &body[core.len()..];
        let (negated, rest) = core.strip_prefix('-').map_or((false, core), |r| (true, r));
        let operator = rest.split_once(':').and_then(|(name, value)| {
            let name = name.to_ascii_lowercase();
            (OPERATORS.contains(&name.as_str()) && !value.trim_matches('"').is_empty())
                .then_some((name, value))
        });
        let Some((name, value)) = operator else {
            words.push(word);
            continue;
        };
        let plain = value.trim_matches('"');
        match (name.as_str(), negated) {
            ("site", false) => {
                if let Some(site) = domain(value).filter(|s| !shaped.include.contains(s)) {
                    shaped.include.push(site);
                }
            }
            ("site", true) => {
                if let Some(site) = domain(value).filter(|s| !shaped.exclude.contains(s)) {
                    shaped.exclude.push(site);
                }
            }
            (_, true) | ("cache" | "link", _) => {}
            ("after", false) => {
                words.push(format!("{lead}after {plain}{trail}"));
            }
            ("before", false) => words.push(format!("{lead}before {plain}{trail}")),
            ("related", false) => words.push(format!("{lead}similar to {plain}{trail}")),
            // filetype:pdf, intitle:"two words" and the like keep what they look for.
            _ => words.push(format!("{lead}{value}{trail}")),
        }
    }
    // What an operator left between two connectors, or at an end, goes with it.
    let mut kept: Vec<String> = Vec::new();
    for word in words {
        let connector = matches!(word.as_str(), "OR" | "|");
        if connector && kept.last().is_none_or(|last| last == "OR" || last == "|") {
            continue;
        }
        kept.push(word);
    }
    while kept.last().is_some_and(|w| w == "OR" || w == "|") {
        kept.pop();
    }
    shaped.words = balanced(&kept.join(" ")).trim().to_owned();
    shaped
}

impl Shaped {
    /// The search as Google gets it: the sites first, in words.
    fn for_google(&self) -> String {
        let sites = match self.include.as_slice() {
            [] => String::new(),
            [one] => one.clone(),
            many => format!("({})", many.join(" OR ")),
        };
        [sites.as_str(), self.words.as_str()]
            .iter()
            .filter(|part| !part.is_empty())
            .copied()
            .collect::<Vec<_>>()
            .join(" ")
    }

    /// The links an answer cites that were not ruled out, at most twenty.
    fn sources<'a>(&self, citations: &'a [String]) -> Vec<&'a str> {
        citations
            .iter()
            .map(String::as_str)
            .filter(|u| !excluded(u) && !on_any(u, &self.exclude))
            .take(20)
            .collect()
    }
}

/// Whether a link is on one of the sites or their subdomains.
fn on_any(url: &str, sites: &[String]) -> bool {
    Url::parse(url).ok().is_some_and(|u| {
        u.host_str().is_some_and(|host| {
            let host = host.strip_prefix("www.").unwrap_or(host);
            sites
                .iter()
                .any(|site| host == site || host.ends_with(&format!(".{site}")))
        })
    })
}

/// Parallel's research agent asked at its lowest effort, with the sites as filters. It gets
/// the same instructions as Google, and fetches a page again when its copy is ten minutes old.
fn parallel_request(query: &str) -> Value {
    let shaped = shape(query);
    let question = if !shaped.words.is_empty() {
        shaped.words.clone()
    } else if !shaped.include.is_empty() {
        shaped.include.join(" ")
    } else {
        query.trim().to_owned()
    };
    let mut filters = json!({});
    if !shaped.include.is_empty() {
        filters["allowed_domains"] = json!(shaped.include);
    }
    let mut blocked = shaped.exclude.clone();
    if !shaped.include.iter().any(|s| s == "medium.com") {
        blocked.push("medium.com".to_owned());
    }
    filters["blocked_domains"] = json!(blocked);
    json!({
        "model": "parallel",
        "input": question,
        "instructions": instructions(),
        "reasoning": {"effort": "low"},
        "tools": [{"type": "web_search", "filters": filters}],
        "fetch_policy": {"max_age_seconds": 600},
    })
}

/// The answer, then the links it cites as a numbered list, like Google's.
fn parallel_answer(query: &str, response: &Value) -> Result<String> {
    let mut text = String::new();
    let mut cited: Vec<String> = Vec::new();
    for item in response["output"].as_array().into_iter().flatten() {
        if item["type"] != "message" {
            continue;
        }
        for part in item["content"].as_array().into_iter().flatten() {
            text.push_str(part["text"].as_str().unwrap_or_default());
            for note in part["annotations"].as_array().into_iter().flatten() {
                if let Some(url) = note["url"].as_str()
                    && !cited.iter().any(|seen| seen == url)
                {
                    cited.push(url.to_owned());
                }
            }
        }
    }
    let text = text.trim();
    ensure!(!text.is_empty(), "Parallel gave no answer");
    let mut answer = text.to_owned();
    for (i, url) in shape(query).sources(&cited).iter().enumerate() {
        answer.push_str(if i == 0 { "\n\n" } else { "\n" });
        answer.push_str(&format!("[{}] {url}", i + 1));
    }
    Ok(answer)
}

/// What Parallel makes of a question when Google could not answer, and why it could not.
pub async fn parallel(
    http: &reqwest::Client,
    url: &str,
    key: &str,
    query: &str,
    reason: &str,
) -> Result<String> {
    ensure!(
        !key.is_empty(),
        "Search is unavailable: {reason}, and PARALLEL_API_KEY is not set"
    );
    let response = http
        .post(url)
        .bearer_auth(key)
        .timeout(PARALLEL_TIMEOUT)
        .json(&parallel_request(query))
        .send()
        .await
        .context("Parallel is unreachable")?;
    let status = response.status();
    ensure!(
        status.is_success(),
        "Search failed: {reason}; Parallel returned HTTP {status}"
    );
    parallel_answer(query, &crate::reader::json_body(response).await?)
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
            quota: None,
        }
    }

    fn join(nodes: &Nodes, id: &str) -> mpsc::UnboundedReceiver<String> {
        join_with(nodes, id, &[])
    }

    fn join_with(nodes: &Nodes, id: &str, caps: &[&str]) -> mpsc::UnboundedReceiver<String> {
        let (outbox, inbox) = mpsc::unbounded_channel();
        let caps = caps.iter().map(|c| (*c).to_owned()).collect();
        nodes.join(id, id, caps, outbox);
        inbox
    }

    /// The job the command becomes, if a node is free to take it now.
    fn take<'a>(nodes: &'a Nodes, command: Value, failed: &[&str]) -> Option<Job<'a>> {
        let failed = failed.iter().map(|id| ((*id).to_owned(), 1)).collect();
        match nodes.assign(command, &failed, 1) {
            Assigned::Job(job) => Some(job),
            _ => None,
        }
    }

    /// The next command the node is given, skipping the cancels of jobs that are over.
    async fn command(inbox: &mut mpsc::UnboundedReceiver<String>) -> Value {
        loop {
            let message: Value = serde_json::from_str(&inbox.recv().await.unwrap()).unwrap();
            if message["type"] != "cancel" {
                return message;
            }
        }
    }

    async fn job(inbox: &mut mpsc::UnboundedReceiver<String>) -> u64 {
        let message = command(inbox).await;
        assert!(
            message["query"].is_null()
                || message["query"]
                    .as_str()
                    .unwrap()
                    .ends_with(&answer_style())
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
        let mut pending = take(&nodes, json!({"type":"search"}), &[]).unwrap();
        job(&mut inbox).await;
        nodes.remove(&db, "a").await.unwrap();
        assert!(inbox.recv().await.is_none());
        assert!(pending.events.recv().await.is_none());
        assert!(take(&nodes, json!({"type":"search"}), &[]).is_none());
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
        let answer = answer.unwrap();
        // The answer and its sources, and nothing about where it came from.
        assert_eq!(answer.text, "Hello\n\n[1] https://example.com/a");
        assert_eq!(answer.node, "laptop");
    }

    #[tokio::test(start_paused = true)]
    async fn a_question_is_asked_as_it_is_written() {
        let nodes = Nodes::default();
        assert!(!nodes.online());
        let error = nodes.ask("Open this thread").await.unwrap_err();
        assert_eq!(error.to_string(), "no browser is connected");

        let mut laptop = join(&nodes, "laptop");
        assert!(nodes.online());
        let (text, sent) = tokio::join!(
            nodes.ask("Open this thread"),
            answer(&nodes, "laptop", &mut laptop, |job| result(
                job,
                "Title: A [](https://example.com/a)",
                None
            ))
        );
        // Google gets no words of ours, and what comes back has no list of sources.
        assert_eq!(sent["type"], "search");
        assert_eq!(sent["query"], "Open this thread");
        assert_eq!(text.unwrap(), "Title: A");
    }

    #[tokio::test(start_paused = true)]
    async fn a_site_asked_for_must_be_cited() {
        let nodes = Nodes::default();
        let mut laptop = join(&nodes, "laptop");
        let (answer, ()) = tokio::join!(nodes.search("rust async site:example.com"), async {
            let message = command(&mut laptop).await;
            // Google gets the site as a word, not as an operator.
            assert_eq!(
                message["query"],
                format!("example.com rust async{}", answer_style())
            );
            let id = message["job"].as_u64().unwrap();
            nodes.deliver("laptop", FromNode::Ack { job: id });
            nodes.deliver("laptop", result(id, "Hello", None));
        });
        assert!(answer.unwrap().text.ends_with("[1] https://example.com/a"));

        let (answer, ()) = tokio::join!(nodes.search("rust async site:docs.rs"), async {
            let id = job(&mut laptop).await;
            nodes.deliver("laptop", FromNode::Ack { job: id });
            nodes.deliver("laptop", result(id, "Hello", None));
        });
        let error = answer.err().unwrap().to_string();
        assert_eq!(error, "Google AI Mode cited nothing from docs.rs");
    }

    #[tokio::test(start_paused = true)]
    async fn a_resting_node_still_reads_reddit() {
        let nodes = Nodes::default();
        let mut laptop = join(&nodes, "laptop");
        nodes.state().resting.insert(
            "laptop".to_owned(),
            (Instant::now() + CAPTCHA_REST, CAPTCHA_REASON.to_owned()),
        );
        let (thread, ()) = tokio::join!(nodes.reddit("abc", None), async {
            let message = command(&mut laptop).await;
            assert_eq!(message["type"], "reddit");
            assert_eq!(message["post"], "abc");
            let id = message["job"].as_u64().unwrap();
            nodes.deliver("laptop", result(id, "# Title", None));
        });
        assert_eq!(thread.unwrap(), "# Title");
        assert_eq!(nodes.status("laptop")["reason"], CAPTCHA_REASON);
    }

    fn thread_command() -> Value {
        json!({"type": "reddit_live", "kind": "thread", "post": "abc123", "comment": null})
    }

    fn list_command() -> Value {
        json!({"type": "reddit_live", "kind": "list", "sub": "rust", "sort": "top", "t": "day", "count": 25})
    }

    fn live_result(
        job: u64,
        payload: &str,
        error: Option<&str>,
        quota: Option<(f64, f64)>,
    ) -> FromNode {
        FromNode::Result {
            job,
            markdown: payload.to_owned(),
            citations: Vec::new(),
            error: error.map(str::to_owned),
            quota: quota.map(|(remaining, reset)| Quota { remaining, reset }),
        }
    }

    /// The browser takes its next job and answers it. Gives the job it was sent.
    async fn answer(
        nodes: &Nodes,
        id: &str,
        inbox: &mut mpsc::UnboundedReceiver<String>,
        reply: impl FnOnce(u64) -> FromNode,
    ) -> Value {
        let message = command(inbox).await;
        let job = message["job"].as_u64().unwrap();
        nodes.deliver(id, FromNode::Ack { job });
        nodes.deliver(id, reply(job));
        message
    }

    fn refused(error: anyhow::Error) -> Refused {
        error.downcast::<Refused>().unwrap()
    }

    #[tokio::test(start_paused = true)]
    async fn only_a_browser_that_reads_reddit_live_is_asked() {
        let nodes = Nodes::default();
        let error = nodes.reddit_live(thread_command()).await.unwrap_err();
        assert_eq!(error.to_string(), "no browser is connected");

        let mut old = join(&nodes, "old");
        let error = nodes.reddit_live(thread_command()).await.unwrap_err();
        assert_eq!(
            error.to_string(),
            "no connected browser has an extension that reads Reddit"
        );

        let mut new = join_with(&nodes, "new", &[reddit::CAP]);
        let (page, sent) = tokio::join!(
            nodes.reddit_live(thread_command()),
            answer(&nodes, "new", &mut new, |job| live_result(
                job,
                "{\"kind\":\"thread\"}",
                None,
                None
            ))
        );
        assert_eq!(page.unwrap(), "{\"kind\":\"thread\"}");
        assert_eq!(
            (sent["type"].as_str(), sent["kind"].as_str()),
            (Some("reddit_live"), Some("thread"))
        );
        // The old browser never heard of any of it.
        assert!(old.try_recv().is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn a_browser_near_its_limit_is_kept_for_the_person() {
        let nodes = Nodes::default();
        let mut laptop = join_with(&nodes, "laptop", &[reddit::CAP]);
        // Reddit says 4 of the 100 requests are left, for another 100 seconds.
        let (page, _) = tokio::join!(
            nodes.reddit_live(thread_command()),
            answer(&nodes, "laptop", &mut laptop, |job| live_result(
                job,
                "{}",
                None,
                Some((4.0, 100.0))
            ))
        );
        assert!(page.is_ok());
        let error = nodes.reddit_live(thread_command()).await.unwrap_err();
        assert_eq!(refused(error), Refused::Quota(100));

        // A list is loaded the way a page loads it, so it is not held back.
        let (list, _) = tokio::join!(
            nodes.reddit_live(list_command()),
            answer(&nodes, "laptop", &mut laptop, |job| live_result(
                job, "{}", None, None
            ))
        );
        assert!(list.is_ok());

        // When the limit starts again, threads are read again.
        tokio::time::advance(Duration::from_secs(101)).await;
        let (page, _) = tokio::join!(
            nodes.reddit_live(thread_command()),
            answer(&nodes, "laptop", &mut laptop, |job| live_result(
                job, "{}", None, None
            ))
        );
        assert!(page.is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn what_reddit_refuses_is_passed_on_in_its_own_words() {
        let nodes = Nodes::default();
        let mut laptop = join_with(&nodes, "laptop", &[reddit::CAP]);
        let (page, _) = tokio::join!(
            nodes.reddit_live(thread_command()),
            answer(&nodes, "laptop", &mut laptop, |job| live_result(
                job,
                "",
                Some("reddit_quota:50"),
                None
            ))
        );
        assert_eq!(refused(page.unwrap_err()), Refused::Quota(50));
        // The limit is remembered, so Reddit is not asked again before it ends.
        let error = nodes.reddit_live(thread_command()).await.unwrap_err();
        assert_eq!(refused(error), Refused::Quota(50));
        while let Ok(message) = laptop.try_recv() {
            assert!(message.contains("\"cancel\""), "{message}");
        }

        let (page, _) = tokio::join!(
            nodes.reddit_live(list_command()),
            answer(&nodes, "laptop", &mut laptop, |job| live_result(
                job,
                "",
                Some("reddit_restricted:private"),
                None
            ))
        );
        assert_eq!(
            refused(page.unwrap_err()),
            Refused::Restricted("private".into())
        );
    }

    #[tokio::test(start_paused = true)]
    async fn another_browser_reads_what_one_was_refused() {
        let nodes = Nodes::default();
        let mut first = join_with(&nodes, "first", &[reddit::CAP]);
        let mut second = join_with(&nodes, "second", &[reddit::CAP]);
        // The browser that joined last is asked first.
        let (page, ..) = tokio::join!(
            nodes.reddit_live(thread_command()),
            answer(&nodes, "second", &mut second, |job| live_result(
                job,
                "",
                Some("reddit_blocked"),
                None
            )),
            answer(&nodes, "first", &mut first, |job| live_result(
                job,
                "{\"kind\":\"thread\"}",
                None,
                None
            ))
        );
        assert_eq!(page.unwrap(), "{\"kind\":\"thread\"}");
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
        assert_eq!(answer.unwrap().node, "desktop");
        assert_eq!(nodes.status("laptop")["resting_seconds"], 60);

        // Reconnecting does not end the rest.
        let _again = join(&nodes, "laptop");
        assert!(take(&nodes, json!({"type":"search"}), &["desktop"]).is_none());
    }

    #[test]
    fn each_captcha_in_a_row_doubles_the_rest() {
        let minutes: Vec<u64> = (1..=8).map(|n| rest_after(n).as_secs() / 60).collect();
        assert_eq!(minutes, [1, 2, 4, 8, 16, 30, 30, 30]);
        // Many in a row must not overflow.
        assert_eq!(rest_after(u32::MAX), CAPTCHA_REST_MAX);
    }

    /// Lets the search under test take in what it was just sent, without time passing.
    async fn settle() {
        for _ in 0..3 {
            tokio::task::yield_now().await;
        }
    }

    /// The next question for Google, answered with `outcome`: a CAPTCHA, another error or text.
    async fn reply(
        nodes: &Nodes,
        inbox: &mut mpsc::UnboundedReceiver<String>,
        outcome: Result<&str, &str>,
    ) {
        let id = job(inbox).await;
        nodes.deliver("laptop", FromNode::Ack { job: id });
        match outcome {
            Ok(text) => nodes.deliver("laptop", result(id, text, None)),
            Err(error) => nodes.deliver("laptop", result(id, "", Some(error))),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_browser_that_drops_and_comes_back_is_waited_for() {
        let nodes = Nodes::default();
        let mut laptop = join(&nodes, "laptop");
        let (answer, ()) = tokio::join!(nodes.search("q"), async {
            let id = job(&mut laptop).await;
            nodes.deliver("laptop", FromNode::Ack { job: id });
            // The connection ends in the middle of the question, and returns a few seconds later.
            let connection = nodes.state().online["laptop"].connection;
            assert!(nodes.leave("laptop", connection));
            tokio::time::sleep(Duration::from_secs(5)).await;
            let mut again = join(&nodes, "laptop");
            reply(&nodes, &mut again, Ok("Hello")).await;
        });
        assert_eq!(answer.unwrap().node, "laptop");
    }

    #[tokio::test(start_paused = true)]
    async fn a_browser_that_does_not_come_back_is_given_up_on() {
        let nodes = Nodes::default();
        let mut laptop = join(&nodes, "laptop");
        let start = Instant::now();
        let (answer, ()) = tokio::join!(nodes.search("q"), async {
            let id = job(&mut laptop).await;
            nodes.deliver("laptop", FromNode::Ack { job: id });
            let connection = nodes.state().online["laptop"].connection;
            assert!(nodes.leave("laptop", connection));
        });
        assert_eq!(
            format!("{:#}", answer.err().unwrap()),
            "laptop: disconnected"
        );
        assert_eq!(start.elapsed(), RECONNECT);
    }

    #[tokio::test(start_paused = true)]
    async fn a_search_waits_out_a_captcha_rest_and_asks_again() {
        let nodes = Nodes::default();
        let mut laptop = join(&nodes, "laptop");
        let start = Instant::now();
        let (answer, ()) = tokio::join!(nodes.search("q"), async {
            reply(&nodes, &mut laptop, Err("captcha")).await;
            settle().await;
            assert_eq!(nodes.status("laptop")["resting_seconds"], 60);
            // Asked again only once the rest is over.
            reply(&nodes, &mut laptop, Ok("Hello")).await;
        });
        assert_eq!(answer.unwrap().node, "laptop");
        assert!(start.elapsed() >= CAPTCHA_REST);
        // Google answered, so the rest and the count are over.
        assert!(nodes.status("laptop")["resting_seconds"].is_null());
        assert!(nodes.state().strikes.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn rests_grow_until_google_answers_or_the_person_solves_it() {
        let nodes = Nodes::default();
        let mut laptop = join(&nodes, "laptop");
        let start = Instant::now();
        let (answer, ()) = tokio::join!(nodes.search("q"), async {
            reply(&nodes, &mut laptop, Err("captcha")).await;
            settle().await;
            assert_eq!(nodes.status("laptop")["resting_seconds"], 60);
            reply(&nodes, &mut laptop, Err("captcha")).await;
            settle().await;
            assert_eq!(nodes.status("laptop")["resting_seconds"], 120);
            reply(&nodes, &mut laptop, Ok("Hello")).await;
        });
        assert!(answer.is_ok());
        // A minute, then two, and the pauses between questions.
        assert!(start.elapsed() >= 3 * CAPTCHA_REST);
        assert!(start.elapsed() < Duration::from_secs(PATIENCE_SECS));

        // An answer starts the count over.
        let (answer, ()) = tokio::join!(nodes.search("q"), async {
            reply(&nodes, &mut laptop, Err("captcha")).await;
            settle().await;
            assert_eq!(nodes.status("laptop")["resting_seconds"], 60);
            reply(&nodes, &mut laptop, Ok("Hello")).await;
        });
        assert!(answer.is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn solving_the_captcha_ends_the_wait_at_once() {
        let nodes = Nodes::default();
        let mut laptop = join(&nodes, "laptop");
        let start = Instant::now();
        let (answer, ()) = tokio::join!(nodes.search("q"), async {
            reply(&nodes, &mut laptop, Err("captcha")).await;
            tokio::time::sleep(Duration::from_secs(15)).await;
            nodes.deliver("laptop", FromNode::Solved);
            reply(&nodes, &mut laptop, Ok("Hello")).await;
        });
        assert!(answer.is_ok());
        assert!(start.elapsed() < CAPTCHA_REST);
    }

    #[tokio::test(start_paused = true)]
    async fn a_rest_longer_than_the_patience_is_not_waited_for() {
        let nodes = Nodes::default();
        let mut laptop = join(&nodes, "laptop");
        let start = Instant::now();
        let (answer, ()) = tokio::join!(nodes.search("q"), async {
            let id = job(&mut laptop).await;
            nodes.deliver("laptop", FromNode::Ack { job: id });
            nodes.deliver("laptop", result(id, "", Some("quota")));
        });
        // Hours of rest: another search answers right away.
        assert_eq!(
            format!("{:#}", answer.err().unwrap()),
            "laptop: Google AI Mode usage limit reached"
        );
        assert!(start.elapsed() < ACK);
        assert_eq!(nodes.status("laptop")["resting_seconds"], 6 * 3600);
        // A CAPTCHA solved elsewhere does not end it.
        nodes.deliver("laptop", FromNode::Solved);
        assert_eq!(nodes.status("laptop")["resting_seconds"], 6 * 3600);
        // And a new search does not even ask.
        let error = nodes.search("q").await.err().unwrap();
        assert_eq!(error.to_string(), "every connected browser is resting");
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_question_is_asked_again_a_few_times() {
        let nodes = Nodes::default();
        let mut laptop = join(&nodes, "laptop");
        let start = Instant::now();
        let (answer, ()) = tokio::join!(nodes.search("q"), async {
            reply(&nodes, &mut laptop, Err("no_answer")).await;
            settle().await;
            // Not a rest: only a pause between questions.
            assert!(nodes.status("laptop")["resting_seconds"].is_null());
            reply(&nodes, &mut laptop, Ok("Hello")).await;
        });
        assert!(answer.is_ok());
        assert!(start.elapsed() >= GAP && start.elapsed() < CAPTCHA_REST);

        let (answer, ()) = tokio::join!(nodes.search("another"), async {
            for _ in 0..TRIES {
                reply(&nodes, &mut laptop, Err("no_answer")).await;
            }
        });
        assert_eq!(
            format!("{:#}", answer.err().unwrap()),
            "laptop: extension error: no_answer"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_list_of_web_results_is_not_an_answer() {
        let list = "10 sites\n\n### Here are top web results for exploring this topic:\n\nStack Overflow·https://stackoverflow.com\n\nYour solution is pretty good";
        assert!(is_results_list(list));
        assert!(!is_results_list(
            "Tokio runs blocking work on its own pool."
        ));

        let nodes = Nodes::default();
        let mut laptop = join(&nodes, "laptop");
        let (answer, ()) = tokio::join!(nodes.search("q"), async {
            reply(&nodes, &mut laptop, Ok(list)).await;
            reply(&nodes, &mut laptop, Ok("Written this time")).await;
        });
        assert!(answer.unwrap().text.starts_with("Written this time"));
    }

    #[tokio::test(start_paused = true)]
    async fn a_node_is_asked_one_question_at_a_time_with_a_pause_between() {
        let nodes = Nodes::default();
        let mut laptop = join(&nodes, "laptop");
        let (first, second, ()) = tokio::join!(nodes.search("one"), nodes.search("two"), async {
            let first = command(&mut laptop).await;
            let id = first["job"].as_u64().unwrap();
            nodes.deliver("laptop", FromNode::Ack { job: id });
            // The second waits: nothing is sent while the first is out.
            tokio::time::sleep(Duration::from_secs(30)).await;
            assert!(laptop.try_recv().is_err());
            nodes.deliver("laptop", result(id, "One", None));
            let answered = Instant::now();
            let next = command(&mut laptop).await;
            let waited = answered.elapsed();
            assert!(waited >= GAP && waited < GAP + Duration::from_millis(GAP_SPREAD_MS));
            let id = next["job"].as_u64().unwrap();
            nodes.deliver("laptop", FromNode::Ack { job: id });
            nodes.deliver("laptop", result(id, "Two", None));
        });
        assert!(first.is_ok() && second.is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn searches_spread_over_the_nodes_that_are_free() {
        let nodes = Nodes::default();
        let mut desktop = join(&nodes, "desktop");
        let mut laptop = join(&nodes, "laptop");
        let start = Instant::now();
        let (one, two, ()) = tokio::join!(nodes.search("one"), nodes.search("two"), async {
            // Both are asked at once, one question each.
            let first = command(&mut laptop).await;
            let second = command(&mut desktop).await;
            assert_eq!(start.elapsed(), Duration::ZERO);
            for (id, node, text) in [(&first, "laptop", "One"), (&second, "desktop", "Two")] {
                let id = id["job"].as_u64().unwrap();
                nodes.deliver(node, FromNode::Ack { job: id });
                nodes.deliver(node, result(id, text, None));
            }
        });
        assert!(one.is_ok() && two.is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn reddit_is_not_held_up_by_a_question_for_google() {
        let nodes = Nodes::default();
        let mut laptop = join(&nodes, "laptop");
        let (_search, thread, ()) =
            tokio::join!(nodes.search("q"), nodes.reddit("abc", None), async {
                let first = command(&mut laptop).await;
                let second = command(&mut laptop).await;
                let (search, reddit) = if first["type"] == "search" {
                    (first, second)
                } else {
                    (second, first)
                };
                assert_eq!(reddit["type"], "reddit");
                nodes.deliver(
                    "laptop",
                    result(reddit["job"].as_u64().unwrap(), "# Title", None),
                );
                let id = search["job"].as_u64().unwrap();
                nodes.deliver("laptop", FromNode::Ack { job: id });
                nodes.deliver("laptop", result(id, "Hello", None));
            });
        assert_eq!(thread.unwrap(), "# Title");
    }

    #[test]
    fn pauses_between_questions_stay_within_their_spread() {
        for job in 0..10_000 {
            let pause = gap(job);
            assert!(pause >= GAP && pause < GAP + Duration::from_millis(GAP_SPREAD_MS));
        }
        let distinct: std::collections::HashSet<_> = (0..100).map(gap).collect();
        assert!(distinct.len() > 50);
    }

    #[test]
    fn operators_become_words_and_domains() {
        let shaped = |q| shape(q);
        let plain = shaped("how does tokio spawn_blocking work");
        assert_eq!(plain.words, "how does tokio spawn_blocking work");
        assert!(plain.include.is_empty() && plain.exclude.is_empty());
        assert_eq!(plain.for_google(), plain.words);

        let sites = shaped("rust async site:docs.rs/tokio -site:www.pinterest.com");
        assert_eq!(sites.words, "rust async");
        assert_eq!(sites.include, ["docs.rs"]);
        assert_eq!(sites.exclude, ["pinterest.com"]);
        assert_eq!(sites.for_google(), "docs.rs rust async");

        // A group of sites leaves no connector or parenthesis behind.
        let group =
            shaped(r#"(site:a.com OR site:https://b.org/x) "senior engineer" (remote OR hybrid)"#);
        assert_eq!(group.words, r#""senior engineer" (remote OR hybrid)"#);
        assert_eq!(group.include, ["a.com", "b.org"]);
        assert_eq!(
            group.for_google(),
            r#"(a.com OR b.org) "senior engineer" (remote OR hybrid)"#
        );
        assert_eq!(shaped("(site:a.com rust) go").words, "rust go");

        // The other operators keep what they were looking for.
        assert_eq!(shaped("filetype:pdf rust book").words, "pdf rust book");
        assert_eq!(
            shaped(r#"intitle:"hello world" inurl:blog"#).words,
            r#""hello world" blog"#
        );
        assert_eq!(shaped("rust -intext:go").words, "rust");
        assert_eq!(
            shaped("rust after:2025 before:2026-03-01").words,
            "rust after 2025 before 2026-03-01"
        );
        assert_eq!(shaped("related:docs.rs").words, "similar to docs.rs");

        // Text that only looks like an operator is left alone.
        for text in [
            "https://example.com/page",
            r#""site:docs.rs""#,
            "the meeting is at 10:30",
            "what happens after: the update",
            "site: docs.rs",
        ] {
            assert_eq!(shaped(text).words, text, "{text}");
        }
        // Wildcards are not domains, and the words are what is left.
        let wildcard = shaped("jobs site:careers.* remote");
        assert_eq!(wildcard.words, "jobs remote");
        assert!(wildcard.include.is_empty());
        // Nothing left to ask: the caller keeps the original.
        assert_eq!(shaped("-site:x.com").for_google(), "");
    }

    /// A deterministic stream of numbers, so a failure can be reproduced.
    fn noise(seed: &mut u64) -> usize {
        *seed = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (*seed >> 33) as usize
    }

    #[test]
    fn no_text_makes_shaping_panic() {
        let parts = [
            "site:",
            "-site:",
            "OR",
            "|",
            "(",
            ")",
            "\"",
            "a",
            "é",
            "🙂",
            " ",
            " ",
            ":",
            "after:",
            "before:",
            "2025",
            "docs.rs",
            "https://",
            "/",
            "*",
            "filetype:",
            "pdf",
            "intitle:",
            "related:",
            "-",
            "x.com",
            "\u{200b}",
            "\n",
        ];
        let mut seed = 7;
        for _ in 0..20_000 {
            let mut query = String::new();
            for _ in 0..noise(&mut seed) % 14 {
                query.push_str(parts[noise(&mut seed) % parts.len()]);
            }
            let shaped = shape(&query);
            let asked = shaped.for_google();
            // What Google is asked has no site operator left in it.
            let again = shape(&asked);
            assert!(
                again.include.is_empty() && again.exclude.is_empty(),
                "{query:?} -> {asked:?}"
            );
            shaped.sources(&["https://docs.rs/x".to_owned(), "not a url".to_owned()]);
            assert!(parallel_request(&query)["input"].is_string());
        }
    }

    #[test]
    fn answers_cite_only_the_sources_that_were_not_ruled_out() {
        let shaped = shape("rust -site:pinterest.com");
        let cited = vec![
            "https://a.pinterest.com/x".to_owned(),
            "https://example.com/1".to_owned(),
            "https://x.medium.com/2".to_owned(),
        ];
        assert_eq!(shaped.sources(&cited), ["https://example.com/1"]);
        assert!(on_any("https://www.docs.rs/tokio", &["docs.rs".to_owned()]));
        assert!(on_any("https://sub.docs.rs/", &["docs.rs".to_owned()]));
        assert!(!on_any("https://notdocs.rs/", &["docs.rs".to_owned()]));
    }

    #[test]
    fn site_operators_become_parallel_filters() {
        let request = parallel_request("rust async site:docs.rs/tokio -site:pinterest.com");
        assert_eq!(request["input"], "rust async");
        assert_eq!(
            request["tools"][0]["filters"],
            json!({"allowed_domains":["docs.rs"],"blocked_domains":["pinterest.com","medium.com"]})
        );
        assert_eq!(request["reasoning"]["effort"], "low");
        assert_eq!(request["instructions"], instructions());
        assert_eq!(request["fetch_policy"]["max_age_seconds"], 600);

        let request = parallel_request("plain question");
        assert_eq!(request["input"], "plain question");
        assert_eq!(
            request["tools"][0]["filters"],
            json!({"blocked_domains":["medium.com"]})
        );

        // A wildcard is not a domain, so nothing is filtered by it.
        let request = parallel_request("jobs site:careers.* remote");
        assert_eq!(request["input"], "jobs remote");
        assert_eq!(
            request["tools"][0]["filters"],
            json!({"blocked_domains":["medium.com"]})
        );
        // Only sites: the question is the sites.
        assert_eq!(parallel_request("site:docs.rs")["input"], "docs.rs");
    }

    #[test]
    fn google_and_parallel_get_the_same_words() {
        assert!(answer_style().ends_with(" No filler, no follow-up questions.)"));
        assert!(answer_style().contains(RESEARCH));
        assert!(!instructions().contains("Use only"));
    }

    #[tokio::test]
    async fn parallel_answers_like_google_with_numbered_sources() {
        use axum::{
            Json, Router,
            http::{HeaderMap, StatusCode},
            routing::post,
        };
        use std::sync::Arc;
        let seen: Arc<Mutex<Option<(String, Value)>>> = Arc::default();
        let log = seen.clone();
        let app = Router::new()
            .route(
                "/v1/responses",
                post(move |headers: HeaderMap, Json(body): Json<Value>| {
                    let log = log.clone();
                    async move {
                        let key = headers["authorization"].to_str().unwrap().to_owned();
                        *log.lock().unwrap() = Some((key, body));
                        Json(json!({"output": [
                            {"type": "web_search_call", "action": {"type": "search"}},
                            {"type": "message", "content": [{"type": "output_text",
                                "text": " It is [A](https://example.com/a). ",
                                "annotations": [
                                    {"type": "url_citation", "url": "https://example.com/a"},
                                    {"type": "url_citation", "url": "https://example.com/a"},
                                    {"type": "url_citation", "url": "https://x.medium.com/b"},
                                    {"type": "url_citation", "url": "https://example.com/c"}]}]}]}))
                    }
                }),
            )
            .route("/empty", post(|| async { Json(json!({"output": []})) }))
            .route(
                "/fail",
                post(|| async { StatusCode::INTERNAL_SERVER_ERROR }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let http = reqwest::Client::new();
        let url = format!("{base}/v1/responses");

        let text = parallel(
            &http,
            &url,
            "secret",
            "rust news",
            "no browser is connected",
        )
        .await
        .unwrap();
        assert_eq!(
            text,
            "It is [A](https://example.com/a).\n\n[1] https://example.com/a\n[2] https://example.com/c"
        );
        let (key, body) = seen.lock().unwrap().take().unwrap();
        assert_eq!(key, "Bearer secret");
        assert_eq!(body["model"], "parallel");

        let error = |result: Result<String>| result.unwrap_err().to_string();
        let reason = "no browser is connected";
        assert_eq!(
            error(parallel(&http, &url, "", "q", reason).await),
            "Search is unavailable: no browser is connected, and PARALLEL_API_KEY is not set"
        );
        assert_eq!(
            error(parallel(&http, &format!("{base}/fail"), "k", "q", reason).await),
            "Search failed: no browser is connected; Parallel returned HTTP 500 Internal Server Error"
        );
        assert_eq!(
            error(parallel(&http, &format!("{base}/empty"), "k", "q", reason).await),
            "Parallel gave no answer"
        );
    }
}

mod cache;
mod db;
mod feed;
mod reader;
mod reddit;
mod search;
mod sources;

use anyhow::{Result, anyhow, ensure};
use axum::{
    Json, Router,
    extract::{Query, Request, State, ws::WebSocketUpgrade},
    http::StatusCode,
    middleware::{self, Next},
    response::{Html, IntoResponse, Response},
    routing::get,
};
use cache::Results;
use reader::Reader;
use reddit::{Live, Refused};
use reqwest::Url;
use rmcp::model::{Implementation, ServerCapabilities, ServerConfig};
use rmcp::{
    ErrorData, RoleServer, ServerHandler,
    handler::server::wrapper::Parameters,
    model::{CallToolResult, ContentBlock, ProgressNotificationParam},
    schemars::{self, JsonSchema},
    service::RequestContext,
    tool, tool_handler, tool_router,
    transport::streamable_http_server::{
        StreamableHttpServerConfig, StreamableHttpService, session::local::LocalSessionManager,
    },
};
// rmcp deprecates logging (SEP-2577), but it is the one notification a client takes without
// asking for it, and a search that keeps waiting needs to send one.
#[allow(deprecated)]
use rmcp::model::{LoggingLevel, LoggingMessageNotificationParam, SetLevelRequestParams};
use search::{Answer, Ask, Nodes};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::SqlitePool;
use std::{
    env,
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};
use subtle::ConstantTimeEq;

const SEARCH_TTL: Duration = Duration::from_secs(6 * 3600);
const PAGE_TTL: Duration = Duration::from_secs(30 * 60);
// Reddit moves faster, and what a browser may read of it in ten minutes is limited.
const REDDIT_TTL: Duration = Duration::from_secs(10 * 60);
// Most MCP clients abandon a call after 60 seconds.
const FETCH_DEADLINE: Duration = Duration::from_secs(55);
// Reading stops a little earlier so its own error is reported instead of the generic timeout.
const FETCH_WORK: Duration = Duration::from_secs(52);
// A Reddit thread no browser could read is last asked of Google AI Mode, which takes as long as
// a search, after the ways before it have taken their turns.
const REDDIT_DEADLINE: Duration = Duration::from_secs(search::LONGEST.as_secs() + 2 * 60);
// Leaves a browser enough of the minute to read a Reddit thread instead.
const ARCHIVE_WAIT: Duration = Duration::from_secs(26);
// A search waits for Google AI Mode for minutes, and may then fall back to Parallel.
const SEARCH_DEADLINE: Duration = Duration::from_secs(search::LONGEST.as_secs() + 30);
// The proxy in front cuts a reply that sends nothing for 100 seconds, so a search that is
// still waiting sends a notification now and then. The first one makes the reply a stream.
const FIRST_BEAT: Duration = Duration::from_secs(20);
const BEAT: Duration = Duration::from_secs(20);

struct App {
    http: reqwest::Client,
    db: SqlitePool,
    nodes: Nodes,
    parallel_key: String,
    parallel_url: String,
    reader: Reader,
    results: Results,
    token: Vec<u8>,
}
impl App {
    /// The answer, and who gave it for the request history. Only answers from Google
    /// are cached, so a browser that comes back is used at once. Raw results skip Google.
    async fn search(&self, query: &str, raw: bool, days: Option<u32>) -> Result<(String, Value)> {
        ensure!(
            !query.is_empty() && query.chars().count() <= 2000,
            "Use a query of 1–2000 characters"
        );
        ensure!(
            days.is_none_or(|d| (1..=3650).contains(&d)),
            "Use max_age_days of 1–3650"
        );
        let parallel = |ask| {
            search::parallel(
                &self.http,
                &self.parallel_url,
                &self.parallel_key,
                query,
                ask,
                days,
            )
        };
        let (source, text, note) = if raw {
            (
                "parallel",
                parallel(Ask::Results).await?,
                json!({"via": "parallel"}),
            )
        } else {
            // Preserve literal text and operators such as uppercase OR.
            let age = days.map(|d| d.to_string()).unwrap_or_default();
            let google = self
                .results
                .get_or_load(
                    "answer-v2",
                    &[query, &age],
                    SEARCH_TTL,
                    self.nodes.search(query, days),
                )
                .await;
            match google {
                Ok(Answer { text, node }) => {
                    ("google", text, json!({"via": "google", "node": node}))
                }
                Err(reason) => {
                    let reason = reason.to_string();
                    let text = parallel(Ask::Fallback(&reason)).await?;
                    ("parallel", text, json!({"via": "parallel", "why": reason}))
                }
            }
        };
        if let Err(e) = db::count_search(&self.db, source).await {
            eprintln!("search count: {e}");
        }
        Ok((text, note))
    }
}
impl App {
    /// A Reddit page as a connected browser reads it, signed in to Reddit: live, with scores,
    /// and a thread whole up to 500 comments.
    async fn read_live(&self, live: &Live) -> Result<String> {
        live.render(&self.nodes.reddit_live(live.command()).await?)
    }

    /// A Reddit page is read by a browser signed in to Reddit when one can. Otherwise, or when
    /// Reddit turns it away, a thread comes from the archive, then from a hidden frame, and last
    /// from Google AI Mode's reading of its own copy. A subreddit's newest posts come from the
    /// archive. If nothing works, Reddit's reason is told.
    async fn read_page(&self, url: Url, deadline: Instant) -> Result<String> {
        let live = Live::from_url(&url);
        let refused = match &live {
            Some(live) => match self.read_live(live).await {
                Ok(page) => return Ok(page),
                Err(why) => why.downcast::<Refused>().ok(),
            },
            None => None,
        };
        let read = self.read_elsewhere(url.clone(), deadline).await;
        let read = match (read, &live) {
            (Err(failure), Some(Live::Thread { post, .. })) => {
                let google = self.read_google(&url, post).await;
                last_resort(failure, google)
            }
            (read, _) => read,
        };
        settle(read, refused)
    }

    /// A Reddit thread the archive cannot give in time is read in a browser. A failure is
    /// handed on as it came, for what is left to try.
    async fn read_elsewhere(&self, url: Url, deadline: Instant) -> Result<String> {
        let Some((post, reply)) = sources::reddit_post(&url) else {
            return self.reader.read(url, deadline).await;
        };
        let archive = tokio::time::timeout(ARCHIVE_WAIT, self.reader.read(url, deadline))
            .await
            .unwrap_or_else(|_| Err(anyhow!("The Reddit archive took too long")));
        let failure = match archive {
            Ok(page) => return Ok(page),
            Err(failure) => failure,
        };
        match self.nodes.reddit(&post, reply.as_deref()).await {
            Ok(page) => Ok(page),
            Err(_) if failure.is::<sources::Partial>() => Err(failure),
            Err(browser) => Err(anyhow!("{failure}. In a browser: {browser:#}")),
        }
    }

    /// What Google AI Mode makes of a thread from its own copy of the page: `None` when no
    /// browser is connected to ask it with.
    async fn read_google(&self, url: &Url, post: &str) -> Option<Result<String>> {
        if !self.nodes.online() {
            return None;
        }
        let question = reddit::thread_question(url, post);
        Some(match self.nodes.ask(&question).await {
            Ok(answer) => reddit::from_google(&answer),
            Err(why) => Err(why),
        })
    }
}

/// What a thread comes to when the archive and the browsers failed: what Google AI Mode made of
/// it, else the post alone if the archive had that, else the failures, Google's among them.
fn last_resort(failure: anyhow::Error, google: Option<Result<String>>) -> Result<String> {
    match (google, failure.downcast_ref::<sources::Partial>()) {
        (Some(Ok(page)), _) => Ok(page),
        // The post alone is better than nothing.
        (_, Some(sources::Partial(text))) => Ok(text.clone()),
        (Some(Err(google)), None) => Err(anyhow!("{failure}. Google AI Mode: {google:#}")),
        (None, None) => Err(failure),
    }
}

/// What the other ways read, unless they failed too and a browser was turned away by Reddit:
/// that is what matters to whoever asked.
fn settle(read: Result<String>, refused: Option<Refused>) -> Result<String> {
    match (read, refused) {
        (Err(_), Some(why)) => Err(why.into()),
        (read, _) => read,
    }
}
type Shared = Arc<App>;
#[derive(Clone)]
struct Mcp(Shared);
#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct Search {
    query: String,
    // Plain comments, not docs: a doc comment would become schema text for the agent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    raw: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_age_days: Option<u32>,
}
#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct Fetch {
    url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_chars: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    offset: Option<usize>,
}
#[tool_router]
impl Mcp {
    #[tool(
        description = "Search the web. Returns an answer with numbered source links; fetch a link for detail. raw returns dated results instead, max_age_days limits their age.",
        annotations(read_only_hint = true, open_world_hint = true)
    )]
    async fn search(
        &self,
        Parameters(args): Parameters<Search>,
        context: RequestContext<RoleServer>,
    ) -> CallToolResult {
        let start = Instant::now();
        let search = tokio::time::timeout(
            SEARCH_DEADLINE,
            self.0
                .search(args.query.trim(), args.raw == Some(true), args.max_age_days),
        );
        let found = match beating(&context, search).await {
            Some(Ok(found)) => found,
            Some(Err(_)) => Err(anyhow!(
                "Search took longer than {} seconds. Retry shortly.",
                SEARCH_DEADLINE.as_secs()
            )),
            None => Err(anyhow!("Search was cancelled")),
        };
        // Who answered goes to the request history, not to the agent.
        let mut parameters = json!(args);
        let response = found.map(|(text, note)| {
            if let (Some(parameters), Some(note)) = (parameters.as_object_mut(), note.as_object()) {
                parameters.extend(note.clone());
            }
            CallToolResult::success(vec![ContentBlock::text(text)])
        });
        self.finish("search", parameters, start, response).await
    }
    #[tool(
        description = "Read a public URL as Markdown, including Reddit threads with comments, PDFs and Office files. Cannot log in, so do not use it for pages that need authentication.",
        annotations(read_only_hint = true, open_world_hint = true)
    )]
    async fn fetch(
        &self,
        Parameters(args): Parameters<Fetch>,
        context: RequestContext<RoleServer>,
    ) -> CallToolResult {
        let start = Instant::now();
        let response = async {
            ensure!(args.url.len() <= 8192, "URL is too long");
            let url = Reader::url(args.url.trim())?;
            let url = reader::source_url(url.as_str())?;
            let on_reddit = reddit::on_reddit(&url);
            let (ttl, deadline) = if on_reddit {
                (REDDIT_TTL, REDDIT_DEADLINE)
            } else {
                (PAGE_TTL, FETCH_DEADLINE)
            };
            let read = async {
                let page: String = self
                    .0
                    .results
                    .get_or_load(
                        "page",
                        &[url.as_str()],
                        ttl,
                        self.0.read_page(url.clone(), start + FETCH_WORK),
                    )
                    .await?;
                let page = reader::window(&page, args.offset.unwrap_or(0), args.max_chars)?;
                Ok(CallToolResult::success(vec![ContentBlock::text(page)]))
            };
            let read = tokio::time::timeout(deadline, read);
            // A Reddit thread may end up with Google AI Mode, which takes as long as a search:
            // the client is told now and then that the read is still going.
            let read = if on_reddit {
                beating(&context, read).await
            } else {
                tokio::select! {
                    result = read => Some(result),
                    () = context.ct.cancelled() => None,
                }
            };
            match read {
                Some(Ok(read)) => read,
                Some(Err(_)) => Err(anyhow!(
                    "Fetch took longer than {} seconds. Retry shortly.",
                    deadline.as_secs()
                )),
                None => Err(anyhow!("Fetch was cancelled")),
            }
        };
        let response = response.await;
        self.finish("fetch", json!(args), start, response).await
    }
    async fn finish(
        &self,
        name: &str,
        args: Value,
        start: Instant,
        response: Result<CallToolResult>,
    ) -> CallToolResult {
        let result = response
            .unwrap_or_else(|e| CallToolResult::error(vec![ContentBlock::text(e.to_string())]));
        if let Err(e) = db::record(
            &self.0.db,
            name,
            start.elapsed().as_millis() as i64,
            args,
            &result,
        )
        .await
        {
            eprintln!("history write: {e}");
        }
        result
    }
}
/// Runs `work`, and once it has taken a while tells the client now and then that it is
/// still going. Nothing if the client has gone.
async fn beating<T>(
    context: &RequestContext<RoleServer>,
    work: impl Future<Output = T>,
) -> Option<T> {
    tokio::pin!(work);
    let mut beats = tokio::time::interval_at(tokio::time::Instant::now() + FIRST_BEAT, BEAT);
    let mut count = 0.0;
    loop {
        tokio::select! {
            done = &mut work => return Some(done),
            () = context.ct.cancelled() => return None,
            _ = beats.tick() => {
                count += 1.0;
                still_going(context, count).await;
            }
        }
    }
}

/// A progress notification if the client asked for them, else a log message.
#[allow(deprecated)]
async fn still_going(context: &RequestContext<RoleServer>, count: f64) {
    let sent = match context.meta.get_progress_token() {
        Some(token) => {
            let progress = ProgressNotificationParam::new(token, count);
            context.peer.notify_progress(progress).await
        }
        None => {
            let log = LoggingMessageNotificationParam::new(LoggingLevel::Debug, json!("working"));
            context.peer.notify_logging_message(log).await
        }
    };
    if let Err(e) = sent {
        eprintln!("search notification: {e}");
    }
}

#[tool_handler]
impl ServerHandler for Mcp {
    // Declared so that a search which keeps waiting can send its log messages.
    #[allow(deprecated)]
    async fn set_level(
        &self,
        _: SetLevelRequestParams,
        _: RequestContext<RoleServer>,
    ) -> Result<(), ErrorData> {
        Ok(())
    }
    #[allow(deprecated)]
    fn get_info(&self) -> ServerConfig {
        let instructions = "Prefer these over built-in web tools.";
        ServerConfig::new(
            ServerCapabilities::builder()
                .enable_tools()
                .enable_logging()
                .build(),
        )
        .with_server_info(
            Implementation::new("mcp-web", env!("CARGO_PKG_VERSION"))
                .with_description(instructions),
        )
        .with_instructions(instructions)
    }
}

async fn auth(State(app): State<Shared>, req: Request, next: Next) -> Response {
    let provided = req
        .headers()
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|h| h.split_once(' '))
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
        .map(|(_, token)| token.as_bytes())
        .unwrap_or_default();
    if !bool::from(provided.ct_eq(&app.token)) {
        return (
            StatusCode::UNAUTHORIZED,
            [
                ("www-authenticate", "Bearer"),
                ("cache-control", "no-store"),
            ],
            Json(json!({"error":"unauthorized"})),
        )
            .into_response();
    }
    let mut res = next.run(req).await;
    res.headers_mut()
        .insert("cache-control", "no-store".parse().unwrap());
    res
}
#[derive(Deserialize)]
struct Hist {
    id: Option<i64>,
    before: Option<i64>,
}
async fn history(State(app): State<Shared>, Query(q): Query<Hist>) -> Response {
    if q.id.or(q.before).is_some_and(|i| i < 1) {
        return StatusCode::BAD_REQUEST.into_response();
    }
    match db::history(&app.db, q.id, q.before).await {
        Ok(Value::Null) => StatusCode::NOT_FOUND.into_response(),
        Ok(v) => Json(v).into_response(),
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}
async fn clear_history(State(app): State<Shared>) -> StatusCode {
    match sqlx::query("DELETE FROM request_history")
        .execute(&app.db)
        .await
    {
        Ok(_) => StatusCode::NO_CONTENT,
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR,
    }
}
#[derive(Deserialize)]
struct Usage {
    period: Option<String>,
}
async fn remove_browser(
    State(app): State<Shared>,
    axum::extract::Path(id): axum::extract::Path<String>,
) -> StatusCode {
    match app.nodes.remove(&app.db, &id).await {
        Ok(()) => StatusCode::NO_CONTENT,
        Err(e) => {
            eprintln!("remove browser: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        }
    }
}

async fn usage(State(app): State<Shared>, Query(q): Query<Usage>) -> Response {
    let all_time = match q.period.as_deref() {
        None | Some("month") => false,
        Some("all") => true,
        _ => return StatusCode::BAD_REQUEST.into_response(),
    };
    match db::usage(&app.db, all_time).await {
        Ok(mut usage) => {
            for node in usage["nodes"].as_array_mut().into_iter().flatten() {
                let status = app.nodes.status(node["id"].as_str().unwrap_or_default());
                if let (Some(node), Value::Object(status)) = (node.as_object_mut(), status) {
                    node.extend(status);
                }
            }
            usage["parallel_configured"] = json!(!app.parallel_key.is_empty());
            Json(usage).into_response()
        }
        Err(e) => {
            eprintln!("usage: {e}");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}
// The extension proves it knows the token in its first message, because a browser
// cannot set headers on a WebSocket.
async fn extension(State(app): State<Shared>, ws: WebSocketUpgrade) -> Response {
    ws.max_message_size(1 << 20)
        .on_upgrade(async move |socket| app.nodes.serve(socket, &app.token, &app.db).await)
}
async fn health(State(app): State<Shared>) -> Response {
    let ok = app.reader.health().await;
    (
        if ok {
            StatusCode::OK
        } else {
            StatusCode::SERVICE_UNAVAILABLE
        },
        Json(json!({"ok":ok,"name":"mcp-web","browser":if ok{"ready"}else{"unavailable"}})),
    )
        .into_response()
}
#[tokio::main]
async fn main() -> Result<()> {
    let token = env::var("MCP_AUTH_TOKEN")?;
    ensure!(!token.is_empty(), "MCP_AUTH_TOKEN is required");
    let db = db::open(Path::new(
        &env::var("DATA_DIR").unwrap_or_else(|_| "data".into()),
    ))
    .await?;
    let app = Arc::new(App {
        results: Results::new(db.clone()),
        db,
        nodes: Nodes::default(),
        parallel_key: env::var("PARALLEL_API_KEY").unwrap_or_default(),
        parallel_url: search::PARALLEL_URL.to_owned(),
        http: reqwest::Client::builder()
            .timeout(Duration::from_secs(60))
            .build()?,
        reader: Reader::new()?,
        token: token.into_bytes(),
    });
    let mut hosts = vec!["localhost".to_owned(), "127.0.0.1".into(), "::1".into()];
    if let Ok(extra) = env::var("MCP_ALLOWED_HOSTS") {
        hosts.extend(
            extra
                .split(',')
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .map(str::to_owned),
        );
    }
    let config = StreamableHttpServerConfig::default()
        .with_legacy_session_mode(false)
        .with_json_response(true)
        .with_allowed_hosts(hosts);
    let shared = app.clone();
    let mcp = StreamableHttpService::new(
        move || Ok(Mcp(shared.clone())),
        Arc::new(LocalSessionManager::default()),
        config,
    );
    let protected = Router::new()
        .route_service("/mcp", mcp.clone())
        .route_service("/mcp/", mcp.clone())
        .route_service("/mcp/{*path}", mcp.clone())
        .route("/history", get(history).delete(clear_history))
        .route("/usage", get(usage))
        .route("/browsers/{id}", axum::routing::delete(remove_browser))
        .route("/", axum::routing::post_service(mcp))
        .route_layer(middleware::from_fn_with_state(app.clone(), auth));
    let router = Router::new()
        .merge(protected)
        .route(
            "/",
            get(|| async { Html(include_str!("../dashboard.html")) }),
        )
        .route(
            "/icon.svg",
            get(|| async {
                (
                    [("content-type", "image/svg+xml")],
                    include_str!("../extension/icons/mcp-web.svg"),
                )
            }),
        )
        .route("/ext", get(extension))
        .route("/health", get(health))
        .with_state(app);
    let port = env::var("PORT")
        .unwrap_or_else(|_| "3000".into())
        .parse::<u16>()?;
    axum::serve(
        tokio::net::TcpListener::bind(("0.0.0.0", port)).await?,
        router.into_make_service(),
    )
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::routing::post;

    fn dir(name: &str) -> std::path::PathBuf {
        env::temp_dir().join(format!("mcp-search-{}-{name}", std::process::id()))
    }

    /// An app with no browser, whose Parallel is `parallel_url` with `key`.
    async fn app(name: &str, parallel_url: &str, key: &str) -> App {
        let db = db::open(&dir(name)).await.unwrap();
        App {
            results: Results::new(db.clone()),
            db,
            nodes: Nodes::default(),
            parallel_key: key.to_owned(),
            parallel_url: parallel_url.to_owned(),
            http: reqwest::Client::new(),
            reader: Reader::new().unwrap(),
            token: Vec::new(),
        }
    }

    /// A Parallel that answers every search with one dated result, on a free port.
    async fn parallel() -> String {
        let router = Router::new().route(
            "/v1/search",
            post(|| async {
                Json(
                    json!({"results": [{"url": "https://example.com/a", "title": "A",
                    "publish_date": "2026-12-20", "excerpts": ["One"]}]}),
                )
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        format!("http://{address}/v1/search")
    }

    #[test]
    fn reddits_reason_is_told_only_when_nothing_else_read_the_page() {
        let archive = || Err(anyhow!("Reddit archive: no answer"));
        let quota = || Some(Refused::Quota(214));
        assert_eq!(settle(Ok("page".into()), quota()).unwrap(), "page");
        assert_eq!(
            settle(archive(), quota()).unwrap_err().to_string(),
            "Reddit's request limit for this browser is used up. Retry in 214 s."
        );
        // With no browser to blame, the archive's own failure is what there is to say.
        assert_eq!(
            settle(archive(), None).unwrap_err().to_string(),
            "Reddit archive: no answer"
        );
    }

    #[test]
    fn google_is_the_last_thing_a_thread_is_asked() {
        let failure =
            || anyhow!("The Reddit archive has no such thread. In a browser: it timed out");
        let page = || {
            Some(Ok(
                "Reddit could not be read, so this is Google AI Mode's reading.".into(),
            ))
        };
        let no_copy = || Some(Err(anyhow!("Google AI Mode has no copy of this thread")));
        assert_eq!(
            last_resort(failure(), page()).unwrap(),
            "Reddit could not be read, so this is Google AI Mode's reading."
        );
        assert_eq!(
            last_resort(failure(), no_copy()).unwrap_err().to_string(),
            "The Reddit archive has no such thread. In a browser: it timed out. Google AI Mode: Google AI Mode has no copy of this thread"
        );
        // With no browser to ask, the failures are all there is to say, once.
        assert_eq!(
            last_resort(failure(), None).unwrap_err().to_string(),
            "The Reddit archive has no such thread. In a browser: it timed out"
        );
        // The post alone, from the archive, is kept for when Google has nothing better.
        let post = || anyhow::Error::from(sources::Partial("# Title".into()));
        assert_eq!(last_resort(post(), None).unwrap(), "# Title");
        assert_eq!(last_resort(post(), no_copy()).unwrap(), "# Title");
        assert_eq!(
            last_resort(post(), page()).unwrap(),
            "Reddit could not be read, so this is Google AI Mode's reading."
        );
    }

    async fn done(app: App, name: &str) {
        app.db.close().await;
        std::fs::remove_dir_all(dir(name)).unwrap();
    }

    #[tokio::test]
    async fn cached_answers_preserve_operators_spacing_and_age() {
        let app = app("literal", "", "").await;
        let query = r#"a OR "two  words""#;
        let _: Answer = app
            .results
            .get_or_load("answer-v2", &[query, "2"], SEARCH_TTL, async {
                Ok(Answer {
                    text: "cached".into(),
                    node: "browser".into(),
                })
            })
            .await
            .unwrap();
        assert_eq!(app.search(query, false, Some(2)).await.unwrap().0, "cached");
        for (other, days) in [
            (r#"a or "two  words""#, 2),
            (r#"a OR "two words""#, 2),
            (query, 3),
        ] {
            assert!(app.search(other, false, Some(days)).await.is_err());
        }
        done(app, "literal").await;
    }

    #[tokio::test]
    async fn raw_results_skip_google() {
        let app = app("raw", &parallel().await, "key").await;
        let (text, note) = app.search("rust news", true, Some(2)).await.unwrap();
        assert_eq!(text, "[1] A\nhttps://example.com/a · 2026-12-20\nOne");
        assert_eq!(note, json!({"via": "parallel"}));
        let usage = db::usage(&app.db, true).await.unwrap();
        assert_eq!(usage["searches"], json!({"google": 0, "parallel": 1}));
        done(app, "raw").await;
    }

    #[tokio::test]
    async fn raw_results_need_a_key_and_a_browser_is_not_one() {
        let app = app("nokey", "http://127.0.0.1:9/v1/search", "").await;
        let error = app.search("rust news", true, None).await.unwrap_err();
        assert_eq!(error.to_string(), "Raw results need PARALLEL_API_KEY");
        // Without raw, a search that no browser can answer says why before it says what it lacks.
        let error = app.search("rust news", false, None).await.unwrap_err();
        assert_eq!(
            error.to_string(),
            "Search is unavailable: no browser is connected, and PARALLEL_API_KEY is not set"
        );
        done(app, "nokey").await;
    }

    #[tokio::test]
    async fn an_answer_that_cannot_come_from_google_falls_back_to_the_same_age() {
        let app = app("fallback", &parallel().await, "key").await;
        let (text, note) = app.search("rust news", false, Some(3)).await.unwrap();
        assert!(text.starts_with("[1] A\n"), "{text}");
        assert_eq!(
            note,
            json!({"via": "parallel", "why": "no browser is connected"})
        );
        done(app, "fallback").await;
    }

    #[tokio::test]
    async fn the_age_limit_must_make_sense() {
        let app = app("age", "http://127.0.0.1:9/v1/search", "key").await;
        for days in [0, 3651] {
            let error = app.search("rust news", true, Some(days)).await.unwrap_err();
            assert_eq!(error.to_string(), "Use max_age_days of 1–3650");
        }
        let error = app.search("", true, None).await.unwrap_err();
        assert_eq!(error.to_string(), "Use a query of 1–2000 characters");
        done(app, "age").await;
    }
}

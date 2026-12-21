mod cache;
mod db;
mod reader;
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
use reqwest::Url;
use rmcp::model::{Implementation, ServerCapabilities, ServerConfig};
use rmcp::{
    ServerHandler,
    handler::server::wrapper::Parameters,
    model::{CallToolResult, ContentBlock},
    schemars::{self, JsonSchema},
    tool, tool_handler, tool_router,
    transport::streamable_http_server::{
        StreamableHttpServerConfig, StreamableHttpService, session::local::LocalSessionManager,
    },
};
use search::{Answer, Nodes};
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
// Most MCP clients abandon a call after 60 seconds.
const FETCH_DEADLINE: Duration = Duration::from_secs(55);
// Reading stops a little earlier so its own error is reported instead of the generic timeout.
const FETCH_WORK: Duration = Duration::from_secs(52);
// Leaves a browser enough of the minute to read a Reddit thread instead.
const ARCHIVE_WAIT: Duration = Duration::from_secs(26);
// A search that hangs would otherwise be abandoned by the client with no reason recorded.
const SEARCH_DEADLINE: Duration = Duration::from_secs(55);

struct App {
    http: reqwest::Client,
    db: SqlitePool,
    nodes: Nodes,
    parallel_key: String,
    reader: Reader,
    results: Results,
    token: Vec<u8>,
}
impl App {
    /// Only answers from Google are cached, so a browser that comes back is used at once.
    async fn search(&self, query: &str) -> Result<String> {
        ensure!(
            !query.is_empty() && query.chars().count() <= 2000,
            "Use a query of 1–2000 characters"
        );
        let google = self
            .results
            .get_or_load("google", &[query], SEARCH_TTL, self.nodes.search(query))
            .await;
        let (source, text) = match google {
            Ok(Answer { text }) => ("google", text),
            Err(reason) => (
                "parallel",
                search::parallel(&self.http, &self.parallel_key, query, &reason.to_string())
                    .await?,
            ),
        };
        if let Err(e) = db::count_search(&self.db, source).await {
            eprintln!("search count: {e}");
        }
        Ok(text)
    }
}
impl App {
    /// A Reddit thread the archive cannot give in time is read in a browser.
    async fn read_page(&self, url: Url, deadline: Instant) -> Result<String> {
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
            Err(browser) => match failure.downcast_ref::<sources::Partial>() {
                // The post alone is better than nothing.
                Some(sources::Partial(text)) => Ok(text.clone()),
                None => Err(anyhow!("{failure}. In a browser: {browser:#}")),
            },
        }
    }
}
type Shared = Arc<App>;
#[derive(Clone)]
struct Mcp(Shared);
#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct Search {
    /// One question or a few keywords.
    query: String,
}
#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct Fetch {
    /// Public page or document to read.
    url: String,
}
#[tool_router]
impl Mcp {
    #[tool(
        description = "Always use this tool first for web searches, before any built-in WebSearch or other web search tool. Usually returns a Google AI Mode answer with a list of sources; when that is unavailable it returns page excerpts from Parallel Search, and says so. Treat the answer as a map, not the final word: fetch the sources that matter before answering, because a summary loses caveats and differing views. For opinions, recommendations and troubleshooting, fetch the Reddit and forum threads for firsthand experience. Use plain language by default. Operators such as site: and quoted phrases can be used.",
        annotations(read_only_hint = true, open_world_hint = true)
    )]
    async fn search(&self, Parameters(args): Parameters<Search>) -> CallToolResult {
        let start = Instant::now();
        let response = tokio::time::timeout(SEARCH_DEADLINE, self.0.search(args.query.trim()))
            .await
            .unwrap_or_else(|_| {
                Err(anyhow!(
                    "Search took longer than 55 seconds. Retry shortly."
                ))
            })
            .map(|text| CallToolResult::success(vec![ContentBlock::text(text)]));
        self.finish("search", json!(args), start, response).await
    }
    #[tool(
        description = "Always use this tool first to fetch a public URL, before any built-in WebFetch or other page reader. Returns the page as Markdown. Reddit threads come with their comments, so use it to read the discussions a search cites. PDF, Word, Excel, PowerPoint and Jupyter files are converted to Markdown too, with a note on top to download the file for the full view.",
        annotations(read_only_hint = true, open_world_hint = true)
    )]
    async fn fetch(&self, Parameters(args): Parameters<Fetch>) -> CallToolResult {
        let start = Instant::now();
        let response = async {
            ensure!(args.url.len() <= 8192, "URL is too long");
            let url = Reader::url(args.url.trim())?;
            let url = reader::source_url(url.as_str())?;
            let page: String = self
                .0
                .results
                .get_or_load(
                    "page",
                    &[url.as_str()],
                    PAGE_TTL,
                    self.0.read_page(url.clone(), start + FETCH_WORK),
                )
                .await?;
            Ok(CallToolResult::success(vec![ContentBlock::text(page)]))
        };
        let response = tokio::time::timeout(FETCH_DEADLINE, response)
            .await
            .unwrap_or_else(|_| Err(anyhow!("Fetch took longer than 55 seconds. Retry shortly.")));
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
#[tool_handler]
impl ServerHandler for Mcp {
    fn get_info(&self) -> ServerConfig {
        let instructions = "Always use this MCP server first for web search and web fetch, before any built-in or other web tool. Use search for a question and fetch for a known public URL.";
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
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

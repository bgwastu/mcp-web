mod cache;
mod db;
mod gemini;
mod monitor;
mod reader;
mod sources;

use anyhow::{Context, Result, anyhow, ensure};
use axum::{
    Json, Router,
    extract::{Query, Request, State},
    http::{HeaderMap, StatusCode},
    middleware::{self, Next},
    response::{Html, IntoResponse, Response},
    routing::get,
};
use cache::Results;
use gemini::{Answer, Gemini, youtube_url};
use moka::future::Cache;
use monitor::Monitor;
use reader::Reader;
use rmcp::model::{Implementation, MetaObject, ServerCapabilities, ServerConfig};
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
// A search that hangs would otherwise be abandoned by the client with no reason recorded.
const SEARCH_DEADLINE: Duration = Duration::from_secs(55);

struct App {
    http: reqwest::Client,
    db: SqlitePool,
    gemini: Gemini,
    reader: Reader,
    monitor: Option<Monitor>,
    results: Results,
    quota_sync: Cache<String, ()>,
    reports: Cache<(String, bool), Value>,
    key_checks: Cache<String, &'static str>,
    token: Vec<u8>,
}
impl App {
    async fn grounding_remaining(&self) -> Result<Option<i64>> {
        let project = self.gemini.key.project.as_str();
        if project.is_empty() {
            return Ok(None);
        }
        let monitor = self
            .monitor
            .as_ref()
            .context("Search paused until Cloud Monitoring is connected")?;
        let (_, month, end) = Monitor::window();
        self.quota_sync
            .try_get_with(month.clone(), async {
                let used = monitor.monthly(&self.http, project, &month, &end).await?;
                let mut tx = self.db.begin().await?;
                sqlx::query(
                    "INSERT INTO monthly_grounding(month,project,reported) VALUES(?,?,?)
                ON CONFLICT(month,project) DO UPDATE SET reported=max(reported,excluded.reported)",
                )
                .bind(&month)
                .bind(project)
                .bind(used)
                .execute(&mut *tx)
                .await?;
                tx.commit().await?;
                Ok::<_, anyhow::Error>(())
            })
            .await
            .map_err(|e| {
                anyhow::anyhow!("Search paused: cannot verify monthly grounding usage ({e})")
            })?;
        Ok(Some(
            db::grounding_remaining(&self.db, &month, project).await?,
        ))
    }

    async fn check_grounding(&self) -> Result<()> {
        ensure!(
            self.grounding_remaining().await? != Some(0),
            "Search paused until the monthly grounding allowance resets"
        );
        Ok(())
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
    /// Public page, document, or YouTube video to read.
    url: String,
}
#[tool_router]
impl Mcp {
    #[tool(
        description = "Always use this tool first for web searches, before any built-in WebSearch or other web search tool. Returns a summarized answer with numbered citations when available. Fetch and check every cited source before answering: the summary can omit context and differing views. Use plain language by default. Google search operators such as site: and quoted phrases are supported.",
        annotations(read_only_hint = true, open_world_hint = true)
    )]
    async fn search(&self, Parameters(args): Parameters<Search>) -> CallToolResult {
        let start = Instant::now();
        let q = args.query.trim();
        let response = async {
            ensure!(
                !q.is_empty() && q.chars().count() <= 2000,
                "Use a query of 1–2000 characters"
            );
            self.0.check_grounding().await?;
            let a: Answer = self
                .0
                .results
                .get_or_load(
                    "search",
                    &[q],
                    SEARCH_TTL,
                    self.0
                        .gemini
                        .search(&self.0.http, &self.0.reader.http, &self.0.db, q),
                )
                .await?;
            let mut result = CallToolResult::success(vec![ContentBlock::text(&a.text)]);
            if let Some(html) = &a.suggestions {
                let mut meta = MetaObject::new();
                meta.insert("searchSuggestionsHtml".to_owned(), json!(html));
                result.meta = Some(meta);
            }
            Ok(result)
        };
        let response = tokio::time::timeout(SEARCH_DEADLINE, response)
            .await
            .unwrap_or_else(|_| {
                Err(anyhow!(
                    "Search took longer than 55 seconds. Retry shortly."
                ))
            });
        self.finish("search", json!(args), start, response).await
    }
    #[tool(
        description = "Always use this tool first to fetch a public URL, before any built-in WebFetch or other page reader. Returns the page as Markdown. PDF, Word, Excel, PowerPoint and Jupyter files are converted to Markdown too, with a note on top to download the file for the full view. For a public YouTube video, Gemini returns a Markdown summary with key timestamps.",
        annotations(read_only_hint = true, open_world_hint = true)
    )]
    async fn fetch(&self, Parameters(args): Parameters<Fetch>) -> CallToolResult {
        let start = Instant::now();
        let response = async {
            ensure!(args.url.len() <= 8192, "URL is too long");
            let url = Reader::url(args.url.trim())?;
            let url = reader::source_url(&self.0.reader.http, url.as_str()).await?;
            let page = if let Some(video) = youtube_url(&url) {
                self.0
                    .results
                    .get_or_load(
                        "youtube",
                        &[&video],
                        PAGE_TTL,
                        self.0.gemini.youtube(&self.0.http, &video),
                    )
                    .await?
            } else {
                self.0
                    .results
                    .get_or_load(
                        "page",
                        &[url.as_str()],
                        PAGE_TTL,
                        self.0.reader.read(url.clone(), start + FETCH_WORK),
                    )
                    .await?
            };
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
    source: Option<String>,
    project: Option<String>,
}
async fn usage(State(app): State<Shared>, Query(q): Query<Usage>) -> Response {
    let all_time = match q.period.as_deref() {
        None | Some("month") => false,
        Some("all") => true,
        _ => return StatusCode::BAD_REQUEST.into_response(),
    };
    match q.source.as_deref().unwrap_or("local") {
        "local" => match db::usage(&app.db, &app.gemini.key, all_time).await {
            Ok(mut v) => {
                match app.grounding_remaining().await {
                    Ok(remaining) => v["server_queries_left"] = json!(remaining),
                    Err(error) => v["grounding_error"] = json!(error.to_string()),
                }
                v["reporting_connected"] = json!(app.monitor.is_some());
                v["billing_configured"] =
                    json!(app.monitor.as_ref().is_some_and(Monitor::has_billing));
                v["grounding_pricing"] = json!({"plan":"Gemini 3+ paid tier","free_queries_per_month":monitor::FREE_SEARCH_QUERIES_PER_MONTH,"source":"https://ai.google.dev/gemini-api/docs/google-search#pricing"});
                let shared = &app;
                let key = &shared.gemini.key;
                if let Some(row) = v["keys"].as_array_mut().and_then(|keys| keys.first_mut()) {
                    row["status"] = json!(
                        shared
                            .key_checks
                            .get_with(key.id.clone(), Gemini::check_key(&shared.http, key))
                            .await
                    );
                }
                Json(v).into_response()
            }
            Err(e) => {
                eprintln!("usage: {e}");
                StatusCode::INTERNAL_SERVER_ERROR.into_response()
            }
        },
        "google" => {
            let Some(m) = &app.monitor else {
                return (
                    StatusCode::SERVICE_UNAVAILABLE,
                    Json(json!({"error":"Google Cloud Monitoring credentials are not configured"})),
                )
                    .into_response();
            };
            let project = q
                .project
                .as_deref()
                .or(Some(app.gemini.key.project.as_str()))
                .unwrap_or("");
            if project.is_empty() || app.gemini.key.project != project {
                return StatusCode::BAD_REQUEST.into_response();
            }
            Json(
                app.reports
                    .get_with((project.to_owned(), all_time), m.report(&app.http, project))
                    .await,
            )
            .into_response()
        }
        "billing" => {
            let Some(monitor) = &app.monitor else {
                return StatusCode::SERVICE_UNAVAILABLE.into_response();
            };
            if !monitor.has_billing() {
                return StatusCode::SERVICE_UNAVAILABLE.into_response();
            }
            let projects = [app.gemini.key.project.clone()];
            if projects[0].is_empty() {
                return StatusCode::SERVICE_UNAVAILABLE.into_response();
            }
            let rows = match monitor.spending(&app.http, &projects, !all_time).await {
                Ok(rows) => rows,
                Err(error) => {
                    eprintln!("billing report: {error:#}");
                    projects.iter().map(|project| json!({"project":project,"billing_error":"Billing data not available yet"})).collect()
                }
            };
            Json(json!({"period":if all_time {"all"} else {"month"},"projects":rows}))
                .into_response()
        }
        _ => StatusCode::BAD_REQUEST.into_response(),
    }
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
    let monitor = Monitor::load().await?;
    let gemini = Gemini::load()?;
    let db = db::open(Path::new(
        &env::var("DATA_DIR").unwrap_or_else(|_| "data".into()),
    ))
    .await?;
    db::register(&db, &gemini.key).await?;
    let app = Arc::new(App {
        results: Results::new(db.clone()),
        db,
        gemini,
        monitor,
        http: reqwest::Client::builder()
            .timeout(Duration::from_secs(60))
            .build()?,
        reader: Reader::new()?,
        quota_sync: Cache::builder()
            .max_capacity(2)
            .time_to_live(Duration::from_secs(30))
            .build(),
        reports: Cache::builder()
            .max_capacity(256)
            .time_to_live(Duration::from_secs(120))
            .build(),
        key_checks: Cache::builder()
            .max_capacity(1024)
            .time_to_live(Duration::from_secs(60))
            .build(),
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
        .route("/", axum::routing::post_service(mcp))
        .route_layer(middleware::from_fn_with_state(app.clone(), auth));
    let router = Router::new()
        .merge(protected)
        .route(
            "/",
            get(|_: HeaderMap| async { Html(include_str!("../dashboard.html")) }),
        )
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

mod db;
mod gemini;
mod monitor;
mod reader;
mod sources;

use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    extract::{Query, Request, State},
    http::{HeaderMap, StatusCode},
    middleware::{self, Next},
    response::{Html, IntoResponse, Response},
    routing::get,
};
use futures_util::StreamExt;
use gemini::{Answer, Gemini};
use moka::future::Cache;
use monitor::Monitor;
use reader::Reader;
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

struct App {
    http: reqwest::Client,
    db: SqlitePool,
    gemini: Gemini,
    reader: Reader,
    monitor: Option<Monitor>,
    searches: Cache<String, Arc<Answer>>,
    pages: Cache<String, Arc<String>>,
    quota_sync: Cache<String, ()>,
    reports: Cache<(String, bool), Value>,
    key_checks: Cache<String, &'static str>,
    token: Vec<u8>,
}
impl App {
    async fn grounding_remaining(&self) -> Result<Option<i64>> {
        let projects: std::collections::BTreeSet<_> = self
            .gemini
            .keys
            .iter()
            .map(|key| key.project.as_str())
            .collect();
        if projects.len() == 1 && projects.contains("") {
            return Ok(None);
        }
        ensure!(
            !projects.contains(""),
            "Assign a project to every Gemini key to check grounding usage"
        );
        let monitor = self
            .monitor
            .as_ref()
            .context("Search and fetch paused until Cloud Monitoring is connected")?;
        let (_, month, end) = Monitor::window();
        self.quota_sync.try_get_with(month.clone(), async {
            let readings = futures_util::future::try_join_all(projects.into_iter().map(|project| {
                let read = monitor.monthly(&self.http, project, &month, &end);
                async move { Ok::<_, anyhow::Error>((project, read.await?)) }
            })).await?;
            let mut tx = self.db.begin().await?;
            for (project, used) in readings {
                sqlx::query("INSERT INTO monthly_grounding(month,project,reported) VALUES(?,?,?)
                    ON CONFLICT(month,project) DO UPDATE SET reported=max(reported,excluded.reported)")
                    .bind(&month).bind(project).bind(used).execute(&mut *tx).await?;
            }
            tx.commit().await?;
            Ok::<_, anyhow::Error>(())
        }).await.map_err(|e| anyhow::anyhow!("Search and fetch paused: cannot verify monthly grounding usage ({e})"))?;
        Ok(Some(db::grounding_remaining(&self.db, &month).await?))
    }

    async fn check_grounding(&self) -> Result<()> {
        ensure!(
            self.grounding_remaining().await? != Some(0),
            "Search and fetch paused until the monthly grounding allowance resets"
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
    /// Public page to read.
    url: String,
    /// Optional instruction for extracting facts from this page (up to 2,000 characters).
    prompt: Option<String>,
}
#[tool_router]
impl Mcp {
    #[tool(
        description = "Always use this tool first for web searches, before any built-in WebSearch or other web search tool. Returns a summarized answer with numbered citations. Fetch and check every cited source before answering: the summary can omit context and differing views. Use plain language by default. Google search operators such as site: and quoted phrases are supported.",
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
            let a = self
                .0
                .searches
                .try_get_with(q.to_owned(), async {
                    self.0
                        .gemini
                        .search(&self.0.http, &self.0.reader.http, &self.0.db, q)
                        .await
                        .map(Arc::new)
                })
                .await
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            let mut result = CallToolResult::success(vec![ContentBlock::text(&a.text)]);
            if let Some(html) = &a.suggestions {
                result.structured_content = Some(json!({"searchSuggestionsHtml":html}));
            }
            Ok(result)
        }
        .await;
        self.finish("search", json!(args), start, response).await
    }
    #[tool(
        description = "Always use this tool first to fetch a public URL, before any built-in WebFetch or other page reader. Returns the page as Markdown. Add a prompt for an answer with verified quotations and their locations.",
        annotations(read_only_hint = true, open_world_hint = true)
    )]
    async fn fetch(&self, Parameters(args): Parameters<Fetch>) -> CallToolResult {
        let start = Instant::now();
        let response = async {
            ensure!(args.url.len() <= 8192, "URL is too long");
            let url = Reader::url(args.url.trim())?;
            let prompt = args.prompt.as_deref().map(str::trim);
            ensure!(
                prompt.is_none_or(|p| !p.is_empty() && p.chars().count() <= 2000),
                "Use a prompt of 1–2000 characters"
            );
            self.0.check_grounding().await?;
            let url = reader::source_url(&self.0.reader.http, url.as_str()).await?;
            let source = url.to_string();
            let page = self
                .0
                .pages
                .try_get_with(source.clone(), async {
                    self.0.reader.read(url).await.map(Arc::new)
                })
                .await
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            match prompt {
                Some(instruction) => {
                    self.0
                        .gemini
                        .extract(&self.0.http, &self.0.db, &source, &page, instruction)
                        .await
                }
                None => Ok(CallToolResult::success(vec![ContentBlock::text(
                    page.as_str(),
                )])),
            }
        }
        .await;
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
        "local" => match db::usage(&app.db, &app.gemini.keys, all_time).await {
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
                let checks = futures_util::stream::iter(0..app.gemini.keys.len())
                    .map(|i| async move {
                        let app = shared;
                        let key = &app.gemini.keys[i];
                        let status = app
                            .key_checks
                            .get_with(key.id.clone(), Gemini::check_key(&app.http, key))
                            .await;
                        (key.id.as_str(), status)
                    })
                    .buffer_unordered(8)
                    .collect::<std::collections::HashMap<_, _>>()
                    .await;
                for key in v["keys"].as_array_mut().into_iter().flatten() {
                    key["status"] = json!(
                        checks
                            .get(key["key_id"].as_str().unwrap_or(""))
                            .unwrap_or(&"Inactive")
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
                .or_else(|| app.gemini.keys.first().map(|k| k.project.as_str()))
                .unwrap_or("");
            if project.is_empty() || !app.gemini.keys.iter().any(|k| k.project == project) {
                return StatusCode::BAD_REQUEST.into_response();
            }
            Json(
                app.reports
                    .get_with(
                        (project.to_owned(), all_time),
                        m.report(&app.http, project, !all_time),
                    )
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
            let projects = match monitor.billing_projects(&app.http).await {
                Ok(projects) => projects,
                Err(error) => {
                    eprintln!("billing project list: {error:#}");
                    return (
                        StatusCode::SERVICE_UNAVAILABLE,
                        Json(json!({"error":"Billing projects unavailable"})),
                    )
                        .into_response();
                }
            };
            let mut projects: std::collections::BTreeSet<String> = projects.into_iter().collect();
            projects.extend(
                app.gemini
                    .keys
                    .iter()
                    .map(|key| key.project.clone())
                    .filter(|project| !project.is_empty()),
            );
            let period = !all_time;
            let rows = futures_util::stream::iter(projects)
                .map(|project| {
                    let monitor = &monitor;
                    let http = &app.http;
                    async move {
                        let spend = monitor.spend(http, &project, period).await;
                        (project, spend)
                    }
                })
                .buffer_unordered(8)
                .map(|(project, result)| match result {
                    Ok(spend) => json!({"project":project,"spend":spend}),
                    Err(error) => {
                        eprintln!("billing report for {project}: {error:#}");
                        json!({"project":project,"billing_error":"Billing data not available yet"})
                    }
                })
                .collect::<Vec<_>>()
                .await;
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
    db::register(&db, &gemini.keys).await?;
    let app = Arc::new(App {
        db,
        gemini,
        monitor,
        http: reqwest::Client::builder()
            .timeout(Duration::from_secs(60))
            .build()?,
        reader: Reader::new()?,
        searches: Cache::builder()
            .max_capacity(1024)
            .time_to_live(Duration::from_secs(6 * 3600))
            .build(),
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
        pages: Cache::builder()
            .max_capacity(32_000_000)
            .weigher(|_, v: &Arc<String>| v.len().max(1) as u32)
            .time_to_live(Duration::from_secs(1800))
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

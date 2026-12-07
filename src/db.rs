use crate::gemini::{Key, list};
use anyhow::Result;
use chrono::Utc;
use chrono_tz::America::Los_Angeles;
use serde_json::{Value, json};
use sqlx::{
    Row, SqlitePool,
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions},
};
use std::{path::Path, time::Duration};

pub async fn open(dir: &Path) -> Result<SqlitePool> {
    tokio::fs::create_dir_all(dir).await?;
    let options = SqliteConnectOptions::new()
        .filename(dir.join("kv.sqlite"))
        .create_if_missing(true)
        .journal_mode(SqliteJournalMode::Wal)
        .busy_timeout(Duration::from_secs(5));
    let db = SqlitePoolOptions::new()
        .max_connections(6)
        .connect_with(options)
        .await?;
    sqlx::raw_sql("CREATE TABLE IF NOT EXISTS request_history(id INTEGER PRIMARY KEY AUTOINCREMENT,time INTEGER NOT NULL,tool TEXT NOT NULL,ms INTEGER NOT NULL,failed INTEGER NOT NULL,parameters TEXT NOT NULL,response TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS monthly_grounding(month TEXT NOT NULL, project TEXT NOT NULL, reported INTEGER NOT NULL, counted INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(month,project));
    CREATE TABLE IF NOT EXISTS key_projects(key_id TEXT PRIMARY KEY,project TEXT NOT NULL);
    CREATE INDEX IF NOT EXISTS request_history_time ON request_history(time);
    CREATE TABLE IF NOT EXISTS result_cache(key TEXT PRIMARY KEY,value TEXT NOT NULL,expires INTEGER NOT NULL);
    CREATE TABLE IF NOT EXISTS grounding_usage(day TEXT NOT NULL,key_id TEXT NOT NULL,model TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,responses INTEGER NOT NULL DEFAULT 0,grounded INTEGER NOT NULL DEFAULT 0,visible_queries INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(day,key_id,model));").execute(&db).await?;
    let pool = db.clone();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(3600));
        loop {
            tick.tick().await;
            if let Err(e) = sqlx::query("DELETE FROM request_history WHERE time < ?")
                .bind(cutoff())
                .execute(&pool)
                .await
            {
                eprintln!("history expiry: {e}");
            }
            if let Err(e) = sqlx::query("DELETE FROM result_cache WHERE expires <= ?")
                .bind(Utc::now().timestamp_millis())
                .execute(&pool)
                .await
            {
                eprintln!("cache expiry: {e}");
            }
        }
    });
    Ok(db)
}
fn cutoff() -> i64 {
    Utc::now().timestamp_millis() - 7 * 86_400_000
}
pub async fn record(
    db: &SqlitePool,
    name: &str,
    ms: i64,
    args: Value,
    result: &rmcp::model::CallToolResult,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO request_history(time,tool,ms,failed,parameters,response) VALUES(?,?,?,?,?,?)",
    )
    .bind(Utc::now().timestamp_millis())
    .bind(name)
    .bind(ms)
    .bind(result.is_error.unwrap_or(false))
    .bind(args.to_string())
    .bind(serde_json::to_string(result)?)
    .execute(db)
    .await?;
    Ok(())
}
pub async fn history(db: &SqlitePool, id: Option<i64>, before: Option<i64>) -> Result<Value> {
    if let Some(id) = id {
        let row =
            sqlx::query("SELECT parameters,response FROM request_history WHERE id=? AND time>?")
                .bind(id)
                .bind(cutoff())
                .fetch_optional(db)
                .await?;
        return match row {
            Some(r) => Ok(
                json!({"parameters":serde_json::from_str::<Value>(r.get("parameters"))?,"response":serde_json::from_str::<Value>(r.get("response"))?}),
            ),
            None => Ok(Value::Null),
        };
    }
    let rows=sqlx::query("SELECT id,time,tool,ms,failed,substr(coalesce(json_extract(parameters,'$.question'),json_extract(parameters,'$.query'),json_extract(parameters,'$.url'),''),1,300) AS target FROM request_history WHERE id<? AND time>? ORDER BY id DESC LIMIT 51").bind(before.unwrap_or(i64::MAX)).bind(cutoff()).fetch_all(db).await?;
    let page:Vec<_>=rows.iter().take(50).map(|r|json!({"id":r.get::<i64,_>("id"),"time":r.get::<i64,_>("time"),"tool":r.get::<String,_>("tool"),"ms":r.get::<i64,_>("ms"),"failed":r.get::<i64,_>("failed"),"target":r.get::<String,_>("target")})).collect();
    Ok(json!({"rows":page,"next":if rows.len()>50 {Some(rows[49].get::<i64,_>("id"))}else{None}}))
}
pub async fn register(db: &SqlitePool, k: &Key) -> Result<()> {
    sqlx::query("INSERT INTO key_projects VALUES(?,?) ON CONFLICT(key_id) DO UPDATE SET project=excluded.project")
        .bind(&k.id).bind(&k.project).execute(db).await?;
    Ok(())
}
pub async fn grounding_remaining(db: &SqlitePool, month: &str, project: &str) -> Result<i64> {
    let used: i64 = sqlx::query_scalar(
        "SELECT coalesce(max(reported,counted),0) FROM monthly_grounding WHERE month=? AND project=?",
    )
    .bind(month)
    .bind(project)
    .fetch_one(db)
    .await?;
    Ok((crate::monitor::FREE_SEARCH_QUERIES_PER_MONTH - used).max(0))
}

/// A claimed search. It is given back when dropped unless `keep` was called, so a failed or
/// cancelled request cannot leave the monthly allowance counted as used.
pub struct Reservation {
    db: SqlitePool,
    month: String,
    project: String,
    release: bool,
}
impl Reservation {
    pub fn keep(mut self) {
        self.release = false;
    }
}
impl Drop for Reservation {
    fn drop(&mut self) {
        if !self.release {
            return;
        }
        let (db, month, project) = (self.db.clone(), self.month.clone(), self.project.clone());
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                if let Err(e) = release_search(&db, &month, &project).await {
                    eprintln!("release search: {e}");
                }
            });
        }
    }
}
pub async fn reserve(db: &SqlitePool, month: &str, project: &str) -> Result<Reservation> {
    reserve_search(db, month, project).await?;
    Ok(Reservation {
        db: db.clone(),
        month: month.to_owned(),
        project: project.to_owned(),
        release: true,
    })
}

async fn reserve_search(db: &SqlitePool, month: &str, project: &str) -> Result<()> {
    let result = sqlx::query(
        "UPDATE monthly_grounding SET counted=max(reported,counted)+1 WHERE month=? AND project=?
        AND max(reported,counted) < ?",
    )
    .bind(month)
    .bind(project)
    .bind(crate::monitor::FREE_SEARCH_QUERIES_PER_MONTH)
    .execute(db)
    .await?;
    anyhow::ensure!(
        result.rows_affected() == 1,
        "Search paused until the monthly grounding allowance resets"
    );
    Ok(())
}

async fn release_search(db: &SqlitePool, month: &str, project: &str) -> Result<()> {
    sqlx::query(
        "UPDATE monthly_grounding SET counted=max(0,counted-1) WHERE month=? AND project=?",
    )
    .bind(month)
    .bind(project)
    .execute(db)
    .await?;
    Ok(())
}

pub async fn attempt(db: &SqlitePool, day: &str, id: &str, model: &str) -> Result<()> {
    sqlx::query(
        "INSERT INTO grounding_usage(day,key_id,model,attempts) VALUES(?,?,?,1)
        ON CONFLICT(day,key_id,model) DO UPDATE SET attempts=attempts+1",
    )
    .bind(day)
    .bind(id)
    .bind(model)
    .execute(db)
    .await?;
    Ok(())
}
pub async fn generation(
    db: &SqlitePool,
    day: &str,
    key: &Key,
    model: &str,
    v: &Value,
    reserved_month: Option<&str>,
) -> Result<()> {
    let mut tx = db.begin().await?;
    let grounding = &v["candidates"][0]["groundingMetadata"];
    let queries: std::collections::HashSet<_> = list(&grounding["webSearchQueries"])
        .iter()
        .filter_map(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    if let Some(month) = reserved_month {
        sqlx::query("UPDATE monthly_grounding SET counted=counted+? WHERE month=? AND project=?")
            .bind(queries.len().saturating_sub(1) as i64)
            .bind(month)
            .bind(&key.project)
            .execute(&mut *tx)
            .await?;
    }
    let grounded = !list(&grounding["groundingChunks"]).is_empty();
    sqlx::query("UPDATE grounding_usage SET responses=responses+1, grounded=grounded+?,visible_queries=visible_queries+? WHERE day=? AND key_id=? AND model=?")
        .bind(grounded).bind(queries.len() as i64).bind(day).bind(&key.id).bind(model).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(())
}
pub async fn usage(db: &SqlitePool, key: &Key, all_time: bool) -> Result<Value> {
    let today = Utc::now()
        .with_timezone(&Los_Angeles)
        .date_naive()
        .to_string();
    let rows =
        sqlx::query("SELECT * FROM grounding_usage WHERE day>=? ORDER BY day DESC,key_id,model")
            .bind(format!("{}-01", &today[..7]))
            .fetch_all(db)
            .await?;
    let rows:Vec<_>=rows.iter().map(|r|json!({"day":r.get::<String,_>("day"),"key_id":r.get::<String,_>("key_id"),"model":r.get::<String,_>("model"),"attempts":r.get::<i64,_>("attempts"),"responses":r.get::<i64,_>("responses"),"grounded_responses":r.get::<i64,_>("grounded"),"visible_queries":r.get::<i64,_>("visible_queries")})).collect();
    let since = if all_time {
        String::new()
    } else {
        format!("{}-01", &today[..7])
    };
    let summaries = sqlx::query("SELECT k.key_id, k.project,
        (SELECT coalesce(sum(attempts),0) FROM grounding_usage WHERE key_id=k.key_id AND day>=?) AS searches
        FROM key_projects k WHERE k.key_id=?")
        .bind(&since).bind(&key.id).fetch_all(db).await?;
    let reports = summaries
        .iter()
        .map(|row| {
            let id: String = row.get("key_id");
            json!({"key_id":id,"project":row.get::<String,_>("project"),
            "active": id == key.id,
            "searches":row.get::<i64,_>("searches")})
        })
        .collect::<Vec<_>>();
    Ok(
        json!({"source":"this_server","timezone":"America/Los_Angeles","today":today,"days_this_month":rows,
        "period":if all_time {"all"} else {"month"},"keys":reports}),
    )
}

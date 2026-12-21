use anyhow::Result;
use chrono::Utc;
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
    CREATE INDEX IF NOT EXISTS request_history_time ON request_history(time);
    CREATE TABLE IF NOT EXISTS result_cache(key TEXT PRIMARY KEY,value TEXT NOT NULL,expires INTEGER NOT NULL);
    CREATE INDEX IF NOT EXISTS result_cache_expires ON result_cache(expires);
    CREATE TABLE IF NOT EXISTS removed_nodes(id TEXT PRIMARY KEY);
    CREATE TABLE IF NOT EXISTS nodes(id TEXT PRIMARY KEY,name TEXT NOT NULL,version TEXT NOT NULL,seen INTEGER NOT NULL);
    CREATE TABLE IF NOT EXISTS search_counts(day TEXT NOT NULL,source TEXT NOT NULL,count INTEGER NOT NULL,PRIMARY KEY(day,source));").execute(&db).await?;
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
pub async fn remove_node(db: &SqlitePool, id: &str) -> Result<()> {
    let mut tx = db.begin().await?;
    sqlx::query("INSERT OR IGNORE INTO removed_nodes SELECT id FROM nodes WHERE id=?")
        .bind(id)
        .execute(&mut *tx)
        .await?;
    sqlx::query("DELETE FROM nodes WHERE id=?")
        .bind(id)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}

pub async fn saw_node(db: &SqlitePool, id: &str, name: &str, version: &str) -> Result<bool> {
    let result = sqlx::query(
        "INSERT INTO nodes(id,name,version,seen) SELECT ?1,?2,?3,?4 WHERE NOT EXISTS (SELECT 1 FROM removed_nodes WHERE id=?1)
        ON CONFLICT(id) DO UPDATE SET name=excluded.name,version=excluded.version,seen=excluded.seen",
    )
    .bind(id)
    .bind(name)
    .bind(version)
    .bind(Utc::now().timestamp_millis())
    .execute(db)
    .await?;
    Ok(result.rows_affected() == 1)
}
pub async fn count_search(db: &SqlitePool, source: &str) -> Result<()> {
    sqlx::query(
        "INSERT INTO search_counts(day,source,count) VALUES(?,?,1)
        ON CONFLICT(day,source) DO UPDATE SET count=count+1",
    )
    .bind(Utc::now().date_naive().to_string())
    .bind(source)
    .execute(db)
    .await?;
    Ok(())
}
/// Searches by who answered them, and the browsers seen in the last 30 days.
pub async fn usage(db: &SqlitePool, all_time: bool) -> Result<Value> {
    let since = if all_time {
        String::new()
    } else {
        Utc::now().format("%Y-%m-01").to_string()
    };
    let mut searches = json!({"google":0,"parallel":0});
    for row in sqlx::query(
        "SELECT source,sum(count) AS count FROM search_counts WHERE day>=? AND source IN ('google','parallel') GROUP BY source",
    )
    .bind(since)
    .fetch_all(db)
    .await?
    {
        searches[row.get::<&str, _>("source")] = json!(row.get::<i64, _>("count"));
    }
    let nodes: Vec<_> = sqlx::query("SELECT * FROM nodes WHERE seen>? ORDER BY name,id")
        .bind(Utc::now().timestamp_millis() - 30 * 86_400_000)
        .fetch_all(db)
        .await?
        .iter()
        .map(|r| json!({"id":r.get::<String,_>("id"),"name":r.get::<String,_>("name"),"version":r.get::<String,_>("version"),"seen":r.get::<i64,_>("seen")}))
        .collect();
    Ok(json!({"searches":searches,"nodes":nodes}))
}

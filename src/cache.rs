use anyhow::{Result, anyhow};
use chrono::Utc;
use moka::{Expiry, future::Cache};
use serde::{Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};
use sqlx::SqlitePool;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

#[derive(Clone)]
struct Stored {
    json: Arc<str>,
    expires: i64,
}

struct UntilExpiry;
impl Expiry<String, Stored> for UntilExpiry {
    fn expire_after_create(&self, _: &String, stored: &Stored, _: Instant) -> Option<Duration> {
        let left = stored.expires - Utc::now().timestamp_millis();
        Some(Duration::from_millis(left.max(0) as u64))
    }
}

/// Successful results, kept in SQLite so they survive restarts. The memory layer
/// also makes concurrent identical requests share one load. Failures are not kept.
pub struct Results {
    db: SqlitePool,
    memory: Cache<String, Stored>,
}
impl Results {
    pub fn new(db: SqlitePool) -> Self {
        Self {
            db,
            memory: Cache::builder()
                .max_capacity(32_000_000)
                .weigher(|_, v: &Stored| v.json.len().max(1) as u32)
                .expire_after(UntilExpiry)
                .build(),
        }
    }

    pub async fn get_or_load<T: Serialize + DeserializeOwned>(
        &self,
        kind: &str,
        input: &[&str],
        ttl: Duration,
        load: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        let key = key(kind, input);
        let stored = self
            .memory
            .try_get_with(key.clone(), async {
                if let Some(stored) = self.read::<T>(&key).await {
                    return Ok(stored);
                }
                let stored = Stored {
                    json: serde_json::to_string(&load.await?)?.into(),
                    expires: Utc::now().timestamp_millis() + ttl.as_millis() as i64,
                };
                self.write(&key, &stored).await;
                Ok::<_, anyhow::Error>(stored)
            })
            .await
            .map_err(|e| anyhow!("{e:#}"))?;
        Ok(serde_json::from_str(&stored.json)?)
    }

    // A broken cache must not break a request, so database errors count as misses.
    async fn read<T: DeserializeOwned>(&self, key: &str) -> Option<Stored> {
        let row = sqlx::query_as::<_, (String, i64)>(
            "SELECT value,expires FROM result_cache WHERE key=? AND expires>?",
        )
        .bind(key)
        .bind(Utc::now().timestamp_millis())
        .fetch_optional(&self.db)
        .await
        .unwrap_or_else(|e| {
            eprintln!("cache read: {e}");
            None
        });
        let (json, expires) = row?;
        // An entry written in an older format is loaded again.
        serde_json::from_str::<T>(&json).ok()?;
        Some(Stored {
            json: json.into(),
            expires,
        })
    }

    async fn write(&self, key: &str, stored: &Stored) {
        if let Err(e) = sqlx::query(
            "INSERT INTO result_cache(key,value,expires) VALUES(?,?,?)
            ON CONFLICT(key) DO UPDATE SET value=excluded.value,expires=excluded.expires",
        )
        .bind(key)
        .bind(stored.json.as_ref())
        .bind(stored.expires)
        .execute(&self.db)
        .await
        {
            eprintln!("cache write: {e}");
        }
    }
}

fn key(kind: &str, input: &[&str]) -> String {
    let mut hash = Sha256::new();
    for part in input {
        hash.update((part.len() as u64).to_le_bytes());
        hash.update(part.as_bytes());
    }
    format!("{kind}:{:x}", hash.finalize())
}

#[cfg(test)]
mod tests {
    use super::Results;
    use crate::db;
    use anyhow::{Result, bail};
    use std::time::Duration;
    use uuid::Uuid;

    const HOUR: Duration = Duration::from_secs(3600);

    async fn get(cache: &Results, input: &str, ttl: Duration, fresh: &str) -> Result<String> {
        cache
            .get_or_load("page", &[input], ttl, async { Ok(fresh.to_owned()) })
            .await
    }

    #[tokio::test]
    async fn keeps_successes_until_they_expire() {
        let dir = std::env::temp_dir().join(format!("mcp-web-test-{}", Uuid::new_v4()));
        let pool = db::open(&dir).await.unwrap();
        let cache = Results::new(pool.clone());

        let failed: Result<String> = cache
            .get_or_load("page", &["a"], HOUR, async { bail!("offline") })
            .await;
        assert_eq!(failed.unwrap_err().to_string(), "offline");
        assert_eq!(get(&cache, "a", HOUR, "first").await.unwrap(), "first");
        assert_eq!(get(&cache, "a", HOUR, "second").await.unwrap(), "first");
        assert_eq!(get(&cache, "b", HOUR, "other").await.unwrap(), "other");

        // A new instance has empty memory, like the server after a restart.
        let restarted = Results::new(pool.clone());
        assert_eq!(get(&restarted, "a", HOUR, "second").await.unwrap(), "first");

        let brief = Duration::from_millis(20);
        assert_eq!(get(&cache, "c", brief, "old").await.unwrap(), "old");
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert_eq!(get(&cache, "c", HOUR, "new").await.unwrap(), "new");

        pool.close().await;
        std::fs::remove_dir_all(dir).unwrap();
    }
}

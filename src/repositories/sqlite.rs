use anyhow::Result;
use sqlx::{sqlite::SqlitePoolOptions, SqlitePool};

use super::database::CachedPayload;

#[derive(Clone)]
pub struct SqliteRepository {
    pool: SqlitePool,
}

impl SqliteRepository {
    pub async fn connect(url: &str) -> Result<Self> {
        let url = if url.starts_with("sqlite://") && !url.contains('?') {
            format!("{url}?mode=rwc")
        } else {
            url.to_owned()
        };
        Ok(Self {
            pool: SqlitePoolOptions::new()
                .max_connections(5)
                .connect(&url)
                .await?,
        })
    }

    pub async fn migrate(&self) -> Result<()> {
        sqlx::migrate!("./migrations").run(&self.pool).await?;
        Ok(())
    }

    pub async fn set_offset(&self, offset: i64) -> Result<()> {
        sqlx::query("INSERT INTO update_state(key, value) VALUES('offset', ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value")
            .bind(offset.to_string()).execute(&self.pool).await?;
        Ok(())
    }

    pub async fn offset(&self) -> Result<i64> {
        Ok(
            sqlx::query_scalar::<_, String>("SELECT value FROM update_state WHERE key='offset'")
                .fetch_optional(&self.pool)
                .await?
                .and_then(|value| value.parse().ok())
                .unwrap_or(0),
        )
    }

    pub async fn get_cache(
        &self,
        provider: &str,
        resource: &str,
        entity_key: &str,
    ) -> Result<Option<CachedPayload>> {
        Ok(sqlx::query_as::<_, (String, i64)>(
            "SELECT payload, fetched_at FROM provider_cache \
             WHERE provider = ? AND resource = ? AND entity_key = ?",
        )
        .bind(provider)
        .bind(resource)
        .bind(entity_key)
        .fetch_optional(&self.pool)
        .await?
        .map(|(payload, fetched_at)| CachedPayload {
            payload,
            fetched_at,
        }))
    }

    pub async fn set_cache_entries(
        &self,
        provider: &str,
        entity_key: &str,
        entries: &[(&str, &str)],
        fetched_at: i64,
    ) -> Result<()> {
        let mut transaction = self.pool.begin().await?;
        for &(resource, payload) in entries {
            sqlx::query(
                "INSERT INTO provider_cache(provider, resource, entity_key, payload, fetched_at) \
             VALUES(?, ?, ?, ?, ?) \
             ON CONFLICT(provider, resource, entity_key) DO UPDATE SET \
             payload = excluded.payload, fetched_at = excluded.fetched_at",
            )
            .bind(provider)
            .bind(resource)
            .bind(entity_key)
            .bind(payload)
            .bind(fetched_at)
            .execute(&mut *transaction)
            .await?;
        }
        transaction.commit().await?;
        Ok(())
    }

    pub async fn claim_provider_request(
        &self,
        provider: &str,
        windows: &[(i64, i64)],
        now: impl FnOnce() -> i64,
    ) -> Result<bool> {
        let mut transaction = self.pool.begin().await?;
        // Taking the writer lock first serializes admission across connections.
        // The reserved timestamp -1 is excluded from all request counts.
        sqlx::query(
            "INSERT INTO provider_request_buckets(provider, requested_at, request_count) \
             VALUES(?, -1, 0) ON CONFLICT(provider, requested_at) DO UPDATE SET request_count = 0",
        )
        .bind(provider)
        .execute(&mut *transaction)
        .await?;
        let now = now();
        for (window_seconds, limit) in windows {
            anyhow::ensure!(
                *window_seconds > 0 && *limit > 0,
                "invalid request budget window"
            );
            if Self::count_provider_requests(&mut transaction, provider, *window_seconds, now)
                .await?
                >= *limit
            {
                transaction.rollback().await?;
                return Ok(false);
            }
        }
        sqlx::query(
            "INSERT INTO provider_request_buckets(provider, requested_at, request_count) \
             VALUES(?, ?, 1) ON CONFLICT(provider, requested_at) DO UPDATE SET \
             request_count = provider_request_buckets.request_count + 1",
        )
        .bind(provider)
        .bind(now)
        .execute(&mut *transaction)
        .await?;
        if let Some(longest_window) = windows.iter().map(|(seconds, _)| *seconds).max() {
            sqlx::query(
                "DELETE FROM provider_request_buckets WHERE provider = ? \
                 AND requested_at >= 0 AND requested_at < ?",
            )
            .bind(provider)
            .bind(now.saturating_sub(longest_window))
            .execute(&mut *transaction)
            .await?;
        }
        transaction.commit().await?;
        Ok(true)
    }

    pub async fn provider_request_count(
        &self,
        provider: &str,
        window_seconds: i64,
        now: i64,
    ) -> Result<i64> {
        anyhow::ensure!(window_seconds > 0, "request budget window must be positive");
        let mut connection = self.pool.acquire().await?;
        Self::count_provider_requests(&mut connection, provider, window_seconds, now).await
    }

    async fn count_provider_requests(
        connection: &mut sqlx::SqliteConnection,
        provider: &str,
        window_seconds: i64,
        now: i64,
    ) -> Result<i64> {
        let cutoff = now.saturating_sub(window_seconds);
        // Include the entire cutoff second. Legacy fixed buckets lack timestamps,
        // so keep their full count until the last possible request has expired.
        Ok(sqlx::query_scalar(
            "SELECT CAST(COALESCE(SUM(request_count), 0) AS BIGINT) FROM ( \
                 SELECT request_count FROM provider_request_buckets \
                 WHERE provider = ? AND requested_at >= ? \
                 UNION ALL \
                 SELECT request_count FROM provider_request_windows \
                 WHERE provider = ? AND window_seconds = ? AND window_start > ? \
             ) AS active_requests",
        )
        .bind(provider)
        .bind(cutoff.max(0))
        .bind(provider)
        .bind(window_seconds)
        .bind(cutoff.saturating_sub(window_seconds))
        .fetch_one(connection)
        .await?)
    }

    pub async fn try_acquire_sync_lease(
        &self,
        lease_name: &str,
        owner: &str,
        now: i64,
        lease_seconds: i64,
    ) -> Result<bool> {
        anyhow::ensure!(lease_seconds > 0, "sync lease duration must be positive");
        let lease = sqlx::query_scalar::<_, String>(
            "INSERT INTO provider_sync_lease(lease_name, owner, expires_at) VALUES(?, ?, ?) \
             ON CONFLICT(lease_name) DO UPDATE SET owner = excluded.owner, expires_at = excluded.expires_at \
             WHERE provider_sync_lease.expires_at <= ? OR provider_sync_lease.owner = ? \
             RETURNING owner",
        )
        .bind(lease_name)
        .bind(owner)
        .bind(now.saturating_add(lease_seconds))
        .bind(now)
        .bind(owner)
        .fetch_optional(&self.pool)
        .await?;
        Ok(lease.as_deref() == Some(owner))
    }

    pub async fn release_sync_lease(&self, lease_name: &str, owner: &str) -> Result<()> {
        sqlx::query("DELETE FROM provider_sync_lease WHERE lease_name = ? AND owner = ?")
            .bind(lease_name)
            .bind(owner)
            .execute(&self.pool)
            .await?;
        Ok(())
    }
}

#[cfg(test)]
#[tokio::test]
async fn atomic_cache_rollback_and_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", directory.path().join("atomic.db").display());
    let repository = SqliteRepository::connect(&url).await.unwrap();
    repository.migrate().await.unwrap();
    let original = [("matches", "[]"), ("matches_raw", "{}")];
    repository
        .set_cache_entries("opendota", "all", &original, 10)
        .await
        .unwrap();
    repository
        .set_cache_entries("pandascore", "all", &original, 20)
        .await
        .unwrap();
    sqlx::query(
        "CREATE TRIGGER reject_cache_payload BEFORE INSERT ON provider_cache
         WHEN NEW.payload = 'invalid' BEGIN SELECT RAISE(ABORT, 'forced cache error'); END",
    )
    .execute(&repository.pool)
    .await
    .unwrap();

    for entries in [
        [("matches", "invalid"), ("matches_raw", "[1]")],
        [("matches", "[1]"), ("matches_raw", "invalid")],
    ] {
        assert!(repository
            .set_cache_entries("opendota", "all", &entries, 30)
            .await
            .is_err());
    }
    repository.pool.close().await;
    let reopened = SqliteRepository::connect(&url).await.unwrap();
    for (provider, fetched_at) in [("opendota", 10), ("pandascore", 20)] {
        for (resource, payload) in original {
            let cached = reopened
                .get_cache(provider, resource, "all")
                .await
                .unwrap()
                .unwrap();
            assert_eq!(cached.payload, payload);
            assert_eq!(cached.fetched_at, fetched_at);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn stores_telegram_update_offset() {
        let directory = tempfile::tempdir().unwrap();
        let database_path = directory.path().join("test.db");
        std::fs::File::create(&database_path).unwrap();
        let repo = SqliteRepository::connect(&format!("sqlite://{}", database_path.display()))
            .await
            .unwrap();
        repo.migrate().await.unwrap();
        let removed_tables = sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' \
             AND name IN ('subscriptions', 'notification_deliveries', 'widget_messages')",
        )
        .fetch_one(&repo.pool)
        .await
        .unwrap();
        assert_eq!(removed_tables, 0);
        repo.set_offset(9).await.unwrap();
        assert_eq!(repo.offset().await.unwrap(), 9);
    }

    #[tokio::test]
    async fn provider_cache_isolated_by_source_and_resource() {
        let directory = tempfile::tempdir().unwrap();
        let database_path = directory.path().join("cache.db");
        std::fs::File::create(&database_path).unwrap();
        let repo = SqliteRepository::connect(&format!("sqlite://{}", database_path.display()))
            .await
            .unwrap();
        repo.migrate().await.unwrap();
        repo.set_cache_entries("opendota", "opendota~42", &[("match", "{}")], 10)
            .await
            .unwrap();
        repo.set_cache_entries("pandascore", "pandascore~42", &[("match", "[]")], 20)
            .await
            .unwrap();

        assert_eq!(
            repo.get_cache("opendota", "match", "opendota~42")
                .await
                .unwrap()
                .unwrap()
                .payload,
            "{}"
        );
        assert_eq!(
            repo.get_cache("pandascore", "match", "pandascore~42")
                .await
                .unwrap()
                .unwrap()
                .payload,
            "[]"
        );
        assert!(repo
            .get_cache("opendota", "match", "pandascore~42")
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn sync_lease_is_exclusive_until_released_or_expired() {
        let directory = tempfile::tempdir().unwrap();
        let database_path = directory.path().join("lease.db");
        std::fs::File::create(&database_path).unwrap();
        let repo = SqliteRepository::connect(&format!("sqlite://{}", database_path.display()))
            .await
            .unwrap();
        repo.migrate().await.unwrap();

        assert!(repo
            .try_acquire_sync_lease("poller", "instance-a", 100, 30)
            .await
            .unwrap());
        assert!(!repo
            .try_acquire_sync_lease("poller", "instance-b", 101, 30)
            .await
            .unwrap());
        assert!(repo
            .try_acquire_sync_lease("poller", "instance-b", 130, 30)
            .await
            .unwrap());
        repo.release_sync_lease("poller", "instance-b")
            .await
            .unwrap();
        assert!(repo
            .try_acquire_sync_lease("poller", "instance-a", 131, 30)
            .await
            .unwrap());
    }
}

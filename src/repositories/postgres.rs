use anyhow::Result;
use sqlx::{postgres::PgPoolOptions, PgPool};

use super::database::CachedPayload;

#[derive(Clone)]
pub struct PostgresRepository {
    pool: PgPool,
}

impl PostgresRepository {
    pub async fn connect(url: &str) -> Result<Self> {
        Ok(Self {
            pool: PgPoolOptions::new()
                .max_connections(10)
                .connect(url)
                .await?,
        })
    }

    pub async fn migrate(&self) -> Result<()> {
        sqlx::migrate!("./migrations/postgres")
            .run(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn set_offset(&self, offset: i64) -> Result<()> {
        sqlx::query(
            "INSERT INTO update_state(key, value) VALUES('offset', $1) \
             ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        )
        .bind(offset.to_string())
        .execute(&self.pool)
        .await?;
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
             WHERE provider = $1 AND resource = $2 AND entity_key = $3",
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
             VALUES($1, $2, $3, $4, $5) \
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
             VALUES($1, -1, 0) ON CONFLICT(provider, requested_at) DO UPDATE SET request_count = 0",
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
             VALUES($1, $2, 1) ON CONFLICT(provider, requested_at) DO UPDATE SET \
             request_count = provider_request_buckets.request_count + 1",
        )
        .bind(provider)
        .bind(now)
        .execute(&mut *transaction)
        .await?;
        if let Some(longest_window) = windows.iter().map(|(seconds, _)| *seconds).max() {
            sqlx::query(
                "DELETE FROM provider_request_buckets WHERE provider = $1 \
                 AND requested_at >= 0 AND requested_at < $2",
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
        connection: &mut sqlx::PgConnection,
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
                 WHERE provider = $1 AND requested_at >= $2 \
                 UNION ALL \
                 SELECT request_count FROM provider_request_windows \
                 WHERE provider = $3 AND window_seconds = $4 AND window_start > $5 \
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
            "INSERT INTO provider_sync_lease(lease_name, owner, expires_at) VALUES($1, $2, $3) \
             ON CONFLICT(lease_name) DO UPDATE SET owner = EXCLUDED.owner, expires_at = EXCLUDED.expires_at \
             WHERE provider_sync_lease.expires_at <= $4 OR provider_sync_lease.owner = $2 \
             RETURNING owner",
        )
        .bind(lease_name)
        .bind(owner)
        .bind(now.saturating_add(lease_seconds))
        .bind(now)
        .fetch_optional(&self.pool)
        .await?;
        Ok(lease.as_deref() == Some(owner))
    }

    pub async fn release_sync_lease(&self, lease_name: &str, owner: &str) -> Result<()> {
        sqlx::query("DELETE FROM provider_sync_lease WHERE lease_name = $1 AND owner = $2")
            .bind(lease_name)
            .bind(owner)
            .execute(&self.pool)
            .await?;
        Ok(())
    }
}

#[cfg(test)]
#[tokio::test]
#[ignore = "requires TEST_POSTGRES_URL pointing to a disposable PostgreSQL database"]
async fn postgres_cache_and_lease_integration() {
    let url = std::env::var("TEST_POSTGRES_URL").unwrap();
    let first = PostgresRepository::connect(&url).await.unwrap();
    first.migrate().await.unwrap();
    let second = PostgresRepository::connect(&url).await.unwrap();
    let namespace = format!("test-{:?}", std::time::SystemTime::now());
    let entries = [("matches", "[]"), ("matches_raw", "{}")];
    first
        .set_cache_entries(&namespace, "all", &entries, 10)
        .await
        .unwrap();
    for invalid in [
        [("matches", "\0"), ("matches_raw", "[1]")],
        [("matches", "[1]"), ("matches_raw", "\0")],
    ] {
        assert!(first
            .set_cache_entries(&namespace, "all", &invalid, 20)
            .await
            .is_err());
    }
    first.pool.close().await;
    for (resource, payload) in entries {
        let entry = second
            .get_cache(&namespace, resource, "all")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(entry.payload, payload);
        assert_eq!(entry.fetched_at, 10);
        assert!(second
            .get_cache("other-provider", resource, &namespace)
            .await
            .unwrap()
            .is_none());
    }

    let third = PostgresRepository::connect(&url).await.unwrap();
    for kind in ["worker", "resource"] {
        let name = format!("{namespace}-{kind}");
        let (left, right) = tokio::join!(
            second.try_acquire_sync_lease(&name, "a", 100, 60),
            third.try_acquire_sync_lease(&name, "b", 100, 60),
        );
        assert_ne!(left.unwrap(), right.unwrap());
        assert!(third
            .try_acquire_sync_lease(&name, "c", 161, 60)
            .await
            .unwrap());
    }
}

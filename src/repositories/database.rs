use anyhow::Result;
use serde::{Deserialize, Serialize};

use super::{postgres::PostgresRepository, sqlite::SqliteRepository};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CachedPayload {
    pub payload: String,
    pub fetched_at: i64,
}

#[derive(Clone)]
pub enum DatabaseRepository {
    Sqlite(SqliteRepository),
    Postgres(PostgresRepository),
}

impl DatabaseRepository {
    pub async fn connect(url: &str) -> Result<Self> {
        if url.starts_with("postgres://") || url.starts_with("postgresql://") {
            Ok(Self::Postgres(PostgresRepository::connect(url).await?))
        } else {
            Ok(Self::Sqlite(SqliteRepository::connect(url).await?))
        }
    }

    pub async fn migrate(&self) -> Result<()> {
        match self {
            Self::Sqlite(repository) => repository.migrate().await,
            Self::Postgres(repository) => repository.migrate().await,
        }
    }

    pub async fn set_offset(&self, offset: i64) -> Result<()> {
        match self {
            Self::Sqlite(repository) => repository.set_offset(offset).await,
            Self::Postgres(repository) => repository.set_offset(offset).await,
        }
    }

    pub async fn offset(&self) -> Result<i64> {
        match self {
            Self::Sqlite(repository) => repository.offset().await,
            Self::Postgres(repository) => repository.offset().await,
        }
    }

    pub async fn get_cache(
        &self,
        provider: &str,
        resource: &str,
        entity_key: &str,
    ) -> Result<Option<CachedPayload>> {
        match self {
            Self::Sqlite(repository) => repository.get_cache(provider, resource, entity_key).await,
            Self::Postgres(repository) => {
                repository.get_cache(provider, resource, entity_key).await
            }
        }
    }

    pub async fn set_cache(
        &self,
        provider: &str,
        resource: &str,
        entity_key: &str,
        payload: &str,
        fetched_at: i64,
    ) -> Result<()> {
        self.set_cache_entries(provider, entity_key, &[(resource, payload)], fetched_at)
            .await
    }

    pub async fn set_cache_entries(
        &self,
        provider: &str,
        entity_key: &str,
        entries: &[(&str, &str)],
        fetched_at: i64,
    ) -> Result<()> {
        match self {
            Self::Sqlite(repository) => {
                repository
                    .set_cache_entries(provider, entity_key, entries, fetched_at)
                    .await
            }
            Self::Postgres(repository) => {
                repository
                    .set_cache_entries(provider, entity_key, entries, fetched_at)
                    .await
            }
        }
    }

    pub async fn claim_provider_request(
        &self,
        provider: &str,
        windows: &[(i64, i64)],
        now: impl FnOnce() -> i64,
    ) -> Result<bool> {
        match self {
            Self::Sqlite(repository) => {
                repository
                    .claim_provider_request(provider, windows, now)
                    .await
            }
            Self::Postgres(repository) => {
                repository
                    .claim_provider_request(provider, windows, now)
                    .await
            }
        }
    }

    pub async fn provider_request_count(
        &self,
        provider: &str,
        window_seconds: i64,
        now: i64,
    ) -> Result<i64> {
        match self {
            Self::Sqlite(repository) => {
                repository
                    .provider_request_count(provider, window_seconds, now)
                    .await
            }
            Self::Postgres(repository) => {
                repository
                    .provider_request_count(provider, window_seconds, now)
                    .await
            }
        }
    }

    pub async fn try_acquire_sync_lease(
        &self,
        lease_name: &str,
        owner: &str,
        now: i64,
        lease_seconds: i64,
    ) -> Result<bool> {
        match self {
            Self::Sqlite(repository) => {
                repository
                    .try_acquire_sync_lease(lease_name, owner, now, lease_seconds)
                    .await
            }
            Self::Postgres(repository) => {
                repository
                    .try_acquire_sync_lease(lease_name, owner, now, lease_seconds)
                    .await
            }
        }
    }

    pub async fn release_sync_lease(&self, lease_name: &str, owner: &str) -> Result<()> {
        match self {
            Self::Sqlite(repository) => repository.release_sync_lease(lease_name, owner).await,
            Self::Postgres(repository) => repository.release_sync_lease(lease_name, owner).await,
        }
    }
}

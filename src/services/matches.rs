use crate::{
    domain::r#match::{DataSource, Match, ProviderRef, Tournament},
    providers::{http::ProviderError, MatchProvider, ProviderData, SyncJob},
    repositories::database::DatabaseRepository,
};
use anyhow::{Context, Result};
use serde::{de::DeserializeOwned, Serialize};
use std::{
    collections::HashMap,
    future::Future,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::Mutex;

#[derive(Clone)]
pub struct MatchService<P> {
    provider: P,
    cache: Option<DatabaseRepository>,
    cache_ttls: CacheTtls,
    sync_intervals: SyncIntervals,
    cache_metrics: Arc<CacheMetrics>,
    in_flight: Arc<Mutex<HashMap<String, std::sync::Weak<Mutex<()>>>>>,
}

fn unique_owner_id() -> String {
    let hostname = std::env::var("HOSTNAME").unwrap_or_else(|_| "unknown-host".to_owned());
    let epoch_nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("{hostname}-{}-{epoch_nanos}", std::process::id())
}

#[derive(Default)]
struct CacheMetrics {
    hits: AtomicU64,
    misses: AtomicU64,
}

#[derive(Clone, Copy, Debug)]
pub struct CacheTtls {
    pub live: Duration,
    pub recent: Duration,
    pub archive: Duration,
    pub details: Duration,
}

impl Default for CacheTtls {
    fn default() -> Self {
        Self {
            live: Duration::from_secs(60),
            recent: Duration::from_secs(600),
            archive: Duration::from_secs(1800),
            details: Duration::from_secs(900),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct SyncIntervals {
    pub opendota_live: Duration,
    pub opendota_recent: Duration,
    pub opendota_tournaments: Duration,
    pub opendota_reference: Duration,
    pub pandascore_running: Duration,
    pub pandascore_incidents: Duration,
    pub pandascore_upcoming: Duration,
    pub pandascore_past: Duration,
    pub pandascore_tournaments: Duration,
    pub pandascore_reference: Duration,
}

impl Default for SyncIntervals {
    fn default() -> Self {
        Self {
            opendota_live: Duration::from_secs(120),
            opendota_recent: Duration::from_secs(900),
            opendota_tournaments: Duration::from_secs(86_400),
            opendota_reference: Duration::from_secs(86_400),
            pandascore_running: Duration::from_secs(60),
            pandascore_incidents: Duration::from_secs(120),
            pandascore_upcoming: Duration::from_secs(300),
            pandascore_past: Duration::from_secs(600),
            pandascore_tournaments: Duration::from_secs(1800),
            pandascore_reference: Duration::from_secs(86_400),
        }
    }
}

#[derive(Clone, Debug)]
pub struct ServiceResponse<T> {
    pub data: T,
    pub source: DataSource,
    pub fetched_at: i64,
    pub stale: bool,
}

impl<P: MatchProvider> MatchService<P> {
    #[cfg(test)]
    pub fn with_cache(provider: P, cache: DatabaseRepository, cache_ttls: CacheTtls) -> Self {
        Self::with_cache_and_sync(provider, cache, cache_ttls, SyncIntervals::default())
    }

    pub fn with_cache_and_sync(
        provider: P,
        cache: DatabaseRepository,
        cache_ttls: CacheTtls,
        sync_intervals: SyncIntervals,
    ) -> Self {
        Self {
            provider,
            cache: Some(cache),
            cache_ttls,
            sync_intervals,
            cache_metrics: Arc::new(CacheMetrics::default()),
            in_flight: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn default_source(&self) -> Option<DataSource> {
        self.provider.source_priority().into_iter().next()
    }

    pub fn configured_sources(&self) -> Vec<DataSource> {
        self.provider.source_priority()
    }

    pub async fn check_database(&self) -> Result<()> {
        let cache = self.cache.as_ref().context("database unavailable")?;
        cache.offset().await?;
        Ok(())
    }

    pub fn cache_hit_rate(&self) -> Option<f64> {
        let hits = self.cache_metrics.hits.load(Ordering::Relaxed);
        let misses = self.cache_metrics.misses.load(Ordering::Relaxed);
        let lookups = hits + misses;
        (lookups > 0).then(|| hits as f64 / lookups as f64)
    }

    pub fn cache_counters(&self) -> (u64, u64) {
        (
            self.cache_metrics.hits.load(Ordering::Relaxed),
            self.cache_metrics.misses.load(Ordering::Relaxed),
        )
    }

    pub async fn synchronize_job(&self, job: SyncJob) -> Result<()> {
        let lock = self
            .resource_lock(format!("{}:{}:all", job.source(), job.resource()))
            .await;
        let _guard = lock.lock().await;
        let Some(cache) = &self.cache else {
            anyhow::bail!("background synchronization requires the provider cache");
        };
        if cache
            .get_cache(job.source().as_str(), job.resource(), "all")
            .await?
            .is_some_and(|entry| entry.fetched_at >= now_timestamp() - 1)
        {
            return Ok(());
        }
        let lease_name = format!("provider-sync:{}:{}", job.source(), job.resource());
        let owner = unique_owner_id();
        let now = now_timestamp();
        if !cache
            .try_acquire_sync_lease(&lease_name, &owner, now, 3_600)
            .await?
        {
            for _ in 0..20 {
                tokio::time::sleep(Duration::from_millis(250)).await;
                if cache
                    .get_cache(job.source().as_str(), job.resource(), "all")
                    .await?
                    .is_some()
                {
                    return Ok(());
                }
            }
            anyhow::bail!(
                "another application instance is synchronizing {}:{}",
                job.source(),
                job.resource()
            );
        }

        let result = async {
            let data = self.provider.synchronize(job).await?;
            anyhow::ensure!(
                data.source == job.source() && data.resource == job.resource(),
                "provider returned sync data for the wrong source or resource"
            );
            let fetched_at = now_timestamp();
            let payload = serde_json::to_string(&data.payload)
                .with_context(|| format!("could not serialize {} sync data", data.resource))?;
            let raw = data
                .raw_payload
                .as_ref()
                .map(serde_json::to_string)
                .transpose()
                .with_context(|| format!("could not serialize raw {} sync data", data.resource))?;
            let raw_resource = format!("{}_raw", data.resource);
            let mut entries = vec![(data.resource, payload.as_str())];
            if let Some(raw) = raw.as_deref() {
                entries.push((&raw_resource, raw));
            }
            cache
                .set_cache_entries(data.source.as_str(), "all", &entries, fetched_at)
                .await?;
            tracing::info!(
                provider = %data.source,
                resource = data.resource,
                fetched_at,
                "provider synchronization succeeded"
            );
            Ok(())
        }
        .await;
        let release = cache.release_sync_lease(&lease_name, &owner).await;
        match (result, release) {
            (Ok(()), Ok(())) => Ok(()),
            (Err(error), Ok(())) => Err(error),
            (Ok(()), Err(error)) => Err(error).context("could not release provider sync lease"),
            (Err(error), Err(release_error)) => Err(error).context(format!(
                "provider sync also failed to release lease: {release_error:#}"
            )),
        }
    }

    pub async fn should_pause_background(&self, source: DataSource) -> Result<bool> {
        self.provider
            .should_pause_background(source)
            .await
            .with_context(|| format!("could not inspect {source} request budget"))
    }

    async fn sync_job_due(&self, job: SyncJob, interval: Duration) -> Result<bool> {
        let Some(cache) = &self.cache else {
            return Ok(true);
        };
        let Some(entry) = cache
            .get_cache(job.source().as_str(), job.resource(), "all")
            .await?
        else {
            return Ok(true);
        };
        Ok(now_timestamp().saturating_sub(entry.fetched_at) >= interval.as_secs() as i64)
    }

    pub async fn live(&self) -> Result<ServiceResponse<Vec<Match>>> {
        if let Some(response) = self.cached_provider_matches(true).await? {
            return Ok(response);
        }
        self.initialize_collection(&[SyncJob::OpenDotaLive, SyncJob::PandaScoreRunning])
            .await;
        if let Some(response) = self.cached_provider_matches(true).await? {
            return Ok(response);
        }
        let provider = self.provider.clone();
        self.cached(
            "live",
            "all",
            self.cache_ttls.live,
            None,
            move || async move { provider.live_matches().await },
        )
        .await
    }

    pub async fn upcoming(&self) -> Result<ServiceResponse<Vec<Match>>> {
        anyhow::ensure!(
            self.configured_sources().contains(&DataSource::PandaScore),
            "upcoming Dota 2 matches require a configured PandaScore API token"
        );
        if let Some(cache) = &self.cache {
            if let Some((data, fetched_at, stale)) = self
                .synced_cache::<Vec<Match>>(
                    cache,
                    DataSource::PandaScore,
                    "matches_upcoming",
                    self.sync_intervals.pandascore_upcoming,
                )
                .await?
            {
                return Ok(ServiceResponse {
                    data,
                    source: DataSource::PandaScore,
                    fetched_at,
                    stale,
                });
            }
        }
        self.initialize_collection(&[SyncJob::PandaScoreUpcoming])
            .await;
        if let Some(cache) = &self.cache {
            if let Some((data, fetched_at, stale)) = self
                .synced_cache::<Vec<Match>>(
                    cache,
                    DataSource::PandaScore,
                    "matches_upcoming",
                    self.sync_intervals.pandascore_upcoming,
                )
                .await?
            {
                return Ok(ServiceResponse {
                    data,
                    source: DataSource::PandaScore,
                    fetched_at,
                    stale,
                });
            }
        }

        let provider = self.provider.clone();
        self.cached(
            "upcoming",
            "all",
            self.sync_intervals.pandascore_upcoming,
            Some(DataSource::PandaScore),
            move || async move { provider.upcoming_matches().await },
        )
        .await
    }

    pub async fn recent(&self) -> Result<ServiceResponse<Vec<Match>>> {
        if let Some(response) = self.cached_provider_matches(false).await? {
            return Ok(response);
        }
        self.initialize_collection(&[SyncJob::OpenDotaRecent, SyncJob::PandaScorePast])
            .await;
        if let Some(response) = self.cached_provider_matches(false).await? {
            return Ok(response);
        }
        let provider = self.provider.clone();
        self.cached(
            "recent",
            "all",
            self.cache_ttls.recent,
            None,
            move || async move { provider.recent_matches().await },
        )
        .await
    }

    pub async fn get_match(&self, reference: ProviderRef) -> Result<ServiceResponse<Match>> {
        let provider = self.provider.clone();
        let entity_key = reference.key();
        self.cached(
            "match",
            &entity_key,
            self.cache_ttls.details,
            Some(reference.source),
            move || async move { provider.get_match(reference).await },
        )
        .await
    }

    pub async fn tournaments(&self) -> Result<ServiceResponse<Vec<Tournament>>> {
        if let Some(response) = self.cached_provider_tournaments().await? {
            return Ok(response);
        }
        self.initialize_collection(&[
            SyncJob::OpenDotaTournaments,
            SyncJob::PandaScoreTournamentsUpcoming,
        ])
        .await;
        if let Some(response) = self.cached_provider_tournaments().await? {
            return Ok(response);
        }
        let provider = self.provider.clone();
        self.cached(
            "tournaments",
            "all",
            self.cache_ttls.archive,
            None,
            move || async move { provider.tournaments().await },
        )
        .await
    }

    pub async fn tournament_matches(
        &self,
        reference: ProviderRef,
    ) -> Result<ServiceResponse<Vec<Match>>> {
        let provider = self.provider.clone();
        let entity_key = reference.key();
        self.cached(
            "tournament_matches",
            &entity_key,
            self.cache_ttls.details,
            Some(reference.source),
            move || async move { provider.tournament_matches(reference).await },
        )
        .await
    }

    async fn cached<T, F, Fut>(
        &self,
        resource: &'static str,
        entity_key: &str,
        ttl: Duration,
        only_source: Option<DataSource>,
        load: F,
    ) -> Result<ServiceResponse<T>>
    where
        T: DeserializeOwned + Serialize + Send,
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<ProviderData<T>>> + Send,
    {
        if self.cache.is_none() {
            return self.fresh(load().await?);
        }

        if let Some(response) = self
            .cached_response(resource, entity_key, ttl, only_source)
            .await?
        {
            return Ok(response);
        }

        let lock = self.resource_lock(format!("{resource}:{entity_key}")).await;
        let _guard = lock.lock().await;
        if let Some(response) = self
            .cached_response(resource, entity_key, ttl, only_source)
            .await?
        {
            return Ok(response);
        }

        match load().await {
            Ok(data) => {
                self.store(resource, entity_key, &data).await?;
                self.fresh(data)
            }
            Err(error) => {
                let can_serve_stale = error
                    .downcast_ref::<ProviderError>()
                    .is_some_and(ProviderError::can_serve_stale);
                if can_serve_stale {
                    if let Some(mut response) = self
                        .cached_response(
                            resource,
                            entity_key,
                            maximum_cache_age(resource),
                            only_source,
                        )
                        .await?
                    {
                        tracing::warn!(
                            provider = %response.source,
                            resource,
                            fetched_at = response.fetched_at,
                            "serving stale provider cache after a transient external API failure"
                        );
                        response.stale = true;
                        return Ok(response);
                    }
                }
                Err(error)
            }
        }
    }

    async fn cached_response<T: DeserializeOwned>(
        &self,
        resource: &str,
        entity_key: &str,
        ttl: Duration,
        only_source: Option<DataSource>,
    ) -> Result<Option<ServiceResponse<T>>> {
        let Some(cache) = &self.cache else {
            return Ok(None);
        };
        let now = now_timestamp();
        let sources = match only_source {
            Some(source) => vec![source],
            None => self.provider.source_priority(),
        };
        for source in sources {
            let Some(entry) = cache
                .get_cache(source.as_str(), resource, entity_key)
                .await?
            else {
                self.cache_metrics.misses.fetch_add(1, Ordering::Relaxed);
                continue;
            };
            let age = now.saturating_sub(entry.fetched_at).max(0) as u64;
            if age <= ttl.min(maximum_cache_age(resource)).as_secs() {
                let data = serde_json::from_str(&entry.payload)
                    .with_context(|| format!("cached {resource} data is invalid JSON"))?;
                self.cache_metrics.hits.fetch_add(1, Ordering::Relaxed);
                return Ok(Some(ServiceResponse {
                    data,
                    source,
                    fetched_at: entry.fetched_at,
                    stale: false,
                }));
            }
        }
        Ok(None)
    }

    async fn cached_provider_matches(
        &self,
        live: bool,
    ) -> Result<Option<ServiceResponse<Vec<Match>>>> {
        let Some(cache) = &self.cache else {
            return Ok(None);
        };
        let mut opendota = None;
        let mut pandascore = None;
        if self.configured_sources().contains(&DataSource::OpenDota) {
            let (resource, ttl) = if live {
                ("matches_live", self.sync_intervals.opendota_live)
            } else {
                ("matches_recent", self.sync_intervals.opendota_recent)
            };
            opendota = self
                .synced_cache::<Vec<Match>>(cache, DataSource::OpenDota, resource, ttl)
                .await?;
        }
        if self.configured_sources().contains(&DataSource::PandaScore) {
            let (resource, ttl) = if live {
                ("matches_running", self.sync_intervals.pandascore_running)
            } else {
                ("matches_past", self.sync_intervals.pandascore_past)
            };
            pandascore = self
                .synced_cache::<Vec<Match>>(cache, DataSource::PandaScore, resource, ttl)
                .await?;
        }
        if opendota.is_none() && pandascore.is_none() {
            return Ok(None);
        }

        let data = match (&opendota, &pandascore) {
            (Some((opendota_matches, _, _)), Some((pandascore_matches, _, _))) => {
                crate::services::reconcile::reconcile_matches(
                    opendota_matches.clone(),
                    pandascore_matches.clone(),
                )
            }
            (Some((matches, _, _)), None) | (None, Some((matches, _, _))) => matches.clone(),
            (None, None) => Vec::new(),
        };
        let source = if opendota.is_some() {
            DataSource::OpenDota
        } else {
            DataSource::PandaScore
        };
        let fetched_at = [opendota.as_ref(), pandascore.as_ref()]
            .into_iter()
            .flatten()
            .map(|(_, fetched_at, _)| *fetched_at)
            .min()
            .unwrap_or_else(now_timestamp);
        let stale = [opendota.as_ref(), pandascore.as_ref()]
            .into_iter()
            .flatten()
            .any(|(_, _, stale)| *stale);
        Ok(Some(ServiceResponse {
            data,
            source,
            fetched_at,
            stale,
        }))
    }

    async fn cached_provider_tournaments(
        &self,
    ) -> Result<Option<ServiceResponse<Vec<Tournament>>>> {
        let Some(cache) = &self.cache else {
            return Ok(None);
        };
        let mut opendota = None;
        let mut pandascore = None;
        if self.configured_sources().contains(&DataSource::OpenDota) {
            opendota = self
                .synced_cache::<Vec<Tournament>>(
                    cache,
                    DataSource::OpenDota,
                    "tournaments",
                    self.sync_intervals.opendota_tournaments,
                )
                .await?;
        }
        if self.configured_sources().contains(&DataSource::PandaScore) {
            pandascore = self
                .synced_cache::<Vec<Tournament>>(
                    cache,
                    DataSource::PandaScore,
                    "tournaments_upcoming",
                    self.sync_intervals.pandascore_tournaments,
                )
                .await?;
        }
        if opendota.is_none() && pandascore.is_none() {
            return Ok(None);
        }
        let data = match (&opendota, &pandascore) {
            (Some((opendota_values, _, _)), Some((pandascore_values, _, _))) => {
                crate::services::reconcile::reconcile_tournaments(
                    opendota_values.clone(),
                    pandascore_values.clone(),
                )
            }
            (Some((values, _, _)), None) | (None, Some((values, _, _))) => values.clone(),
            (None, None) => Vec::new(),
        };
        let source = if opendota.is_some() {
            DataSource::OpenDota
        } else {
            DataSource::PandaScore
        };
        let fetched_at = [opendota.as_ref(), pandascore.as_ref()]
            .into_iter()
            .flatten()
            .map(|(_, fetched_at, _)| *fetched_at)
            .min()
            .unwrap_or_else(now_timestamp);
        let stale = [opendota.as_ref(), pandascore.as_ref()]
            .into_iter()
            .flatten()
            .any(|(_, _, stale)| *stale);
        Ok(Some(ServiceResponse {
            data,
            source,
            fetched_at,
            stale,
        }))
    }

    async fn synced_cache<T: DeserializeOwned>(
        &self,
        cache: &DatabaseRepository,
        source: DataSource,
        resource: &str,
        ttl: Duration,
    ) -> Result<Option<(T, i64, bool)>> {
        let entry = cache.get_cache(source.as_str(), resource, "all").await?;
        let Some(entry) = entry else {
            self.cache_metrics.misses.fetch_add(1, Ordering::Relaxed);
            return Ok(None);
        };
        let age = now_timestamp().saturating_sub(entry.fetched_at).max(0) as u64;
        let Some(stale) = cache_staleness(resource, age, ttl) else {
            self.cache_metrics.misses.fetch_add(1, Ordering::Relaxed);
            return Ok(None);
        };
        let data = serde_json::from_str(&entry.payload)
            .with_context(|| format!("cached {resource} data is invalid JSON"))?;
        if stale {
            self.cache_metrics.misses.fetch_add(1, Ordering::Relaxed);
        } else {
            self.cache_metrics.hits.fetch_add(1, Ordering::Relaxed);
        }
        Ok(Some((data, entry.fetched_at, stale)))
    }

    async fn initialize_collection(&self, jobs: &[SyncJob]) {
        for job in jobs {
            if !self.configured_sources().contains(&job.source()) {
                continue;
            }
            if let Err(error) = self.synchronize_job(*job).await {
                tracing::warn!(
                    provider = %job.source(),
                    resource = job.resource(),
                    %error,
                    "initial provider synchronization failed"
                );
            }
        }
    }

    async fn resource_lock(&self, key: String) -> Arc<Mutex<()>> {
        let mut in_flight = self.in_flight.lock().await;
        in_flight.retain(|_, lock| lock.strong_count() > 0);
        if let Some(lock) = in_flight.get(&key).and_then(std::sync::Weak::upgrade) {
            return lock;
        }
        let lock = Arc::new(Mutex::new(()));
        in_flight.insert(key, Arc::downgrade(&lock));
        lock
    }

    async fn store<T: Serialize>(
        &self,
        resource: &str,
        entity_key: &str,
        data: &ProviderData<T>,
    ) -> Result<()> {
        if let Some(cache) = &self.cache {
            let payload = serde_json::to_string(&data.data)
                .with_context(|| format!("could not serialize {resource} cache data"))?;
            cache
                .set_cache(
                    data.source.as_str(),
                    resource,
                    entity_key,
                    &payload,
                    now_timestamp(),
                )
                .await?;
        }
        Ok(())
    }

    fn fresh<T>(&self, data: ProviderData<T>) -> Result<ServiceResponse<T>> {
        Ok(ServiceResponse {
            data: data.data,
            source: data.source,
            fetched_at: now_timestamp(),
            stale: false,
        })
    }
}

fn maximum_cache_age(resource: &str) -> Duration {
    let seconds = match resource {
        "live" | "matches_live" | "matches_running" => 5 * 60,
        "upcoming" | "matches_upcoming" => 24 * 60 * 60,
        "match" => 30 * 24 * 60 * 60,
        _ => 7 * 24 * 60 * 60,
    };
    Duration::from_secs(seconds)
}

fn cache_staleness(resource: &str, age: u64, ttl: Duration) -> Option<bool> {
    (age <= maximum_cache_age(resource).as_secs()).then_some(age > ttl.as_secs())
}

#[cfg(test)]
#[test]
fn live_cache_age_boundaries_for_both_providers() {
    for (resource, seconds) in [("matches_live", 120), ("matches_running", 60)] {
        let ttl = Duration::from_secs(seconds);
        assert_eq!(cache_staleness(resource, seconds - 1, ttl), Some(false));
        assert_eq!(cache_staleness(resource, seconds, ttl), Some(false));
        assert_eq!(cache_staleness(resource, seconds + 1, ttl), Some(true));
        assert_eq!(cache_staleness(resource, 300, ttl), Some(true));
        assert_eq!(cache_staleness(resource, 301, ttl), None);
    }
}

fn now_timestamp() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

pub async fn run_background_sync<P: MatchProvider>(
    service: MatchService<P>,
    repository: DatabaseRepository,
    intervals: SyncIntervals,
) -> Result<()> {
    let owner = unique_owner_id();
    let jobs = [
        (SyncJob::OpenDotaLive, intervals.opendota_live, true),
        (
            SyncJob::OpenDotaTournaments,
            intervals.opendota_tournaments,
            false,
        ),
        (
            SyncJob::PandaScoreRunning,
            intervals.pandascore_running,
            true,
        ),
        (
            SyncJob::PandaScoreIncidents,
            intervals.pandascore_incidents,
            true,
        ),
        (SyncJob::OpenDotaRecent, intervals.opendota_recent, false),
        (
            SyncJob::PandaScoreUpcoming,
            intervals.pandascore_upcoming,
            false,
        ),
        (SyncJob::PandaScorePast, intervals.pandascore_past, false),
        (
            SyncJob::PandaScoreTournamentsUpcoming,
            intervals.pandascore_tournaments,
            false,
        ),
        (
            SyncJob::OpenDotaReference,
            intervals.opendota_reference,
            false,
        ),
        (
            SyncJob::PandaScoreReference,
            intervals.pandascore_reference,
            false,
        ),
    ];
    let configured_sources = service.configured_sources();
    let mut last_run = std::collections::HashMap::<SyncJob, i64>::new();
    let mut last_metrics_log = 0_i64;

    loop {
        let now = now_timestamp();
        if now.saturating_sub(last_metrics_log) >= 300 {
            let (cache_hits, cache_misses) = service.cache_counters();
            tracing::info!(
                cache_hits,
                cache_misses,
                cache_hit_rate = ?service.cache_hit_rate(),
                "provider cache counters"
            );
            if configured_sources.contains(&DataSource::OpenDota) {
                match repository
                    .provider_request_count("opendota", 30 * 24 * 60 * 60, now)
                    .await
                {
                    Ok(requests_30d) => tracing::info!(
                        requests_30d,
                        target_30d = crate::providers::http::OPENDOTA_REQUESTS_PER_30_DAYS,
                        target_per_minute = crate::providers::http::OPENDOTA_REQUESTS_PER_MINUTE,
                        "OpenDota API request budget"
                    ),
                    Err(error) => tracing::error!(%error, "could not read OpenDota request count"),
                }
            }
            if configured_sources.contains(&DataSource::PandaScore) {
                let per_minute = repository
                    .provider_request_count("pandascore", 60, now)
                    .await;
                let per_hour = repository
                    .provider_request_count("pandascore", 60 * 60, now)
                    .await;
                match (per_minute, per_hour) {
                    (Ok(requests_minute), Ok(requests_hour)) => tracing::info!(
                        requests_minute,
                        target_minute = 30,
                        requests_hour,
                        target_hour = 800,
                        "PandaScore API request budget"
                    ),
                    (Err(error), _) | (_, Err(error)) => {
                        tracing::error!(%error, "could not read PandaScore request count")
                    }
                }
            }
            last_metrics_log = now;
        }
        let owns_lease = match repository
            .try_acquire_sync_lease("provider-background-sync", &owner, now, 3_600)
            .await
        {
            Ok(owns_lease) => owns_lease,
            Err(error) => {
                tracing::error!(%error, "could not acquire provider synchronization lease");
                false
            }
        };
        if owns_lease {
            for (job, interval, high_priority) in jobs {
                if !configured_sources.contains(&job.source()) {
                    continue;
                }
                let due = last_run
                    .get(&job)
                    .is_none_or(|last| now.saturating_sub(*last) >= interval.as_secs() as i64);
                if !due {
                    continue;
                }
                match service.sync_job_due(job, interval).await {
                    Ok(false) => {
                        last_run.insert(job, now);
                        continue;
                    }
                    Ok(true) => {}
                    Err(error) => {
                        tracing::error!(
                            provider = %job.source(),
                            resource = job.resource(),
                            %error,
                            "could not check cached provider synchronization state"
                        );
                        last_run.insert(job, now);
                        continue;
                    }
                }

                if !high_priority {
                    match service.should_pause_background(job.source()).await {
                        Ok(true) => {
                            tracing::warn!(
                                provider = %job.source(),
                                resource = job.resource(),
                                "pausing low-priority synchronization near request budget"
                            );
                            last_run.insert(job, now);
                            continue;
                        }
                        Ok(false) => {}
                        Err(error) => {
                            tracing::error!(
                                provider = %job.source(),
                                resource = job.resource(),
                                %error,
                                "pausing low-priority synchronization because budget state is unavailable"
                            );
                            last_run.insert(job, now);
                            continue;
                        }
                    }
                }

                let lease_renewed = match repository
                    .try_acquire_sync_lease("provider-background-sync", &owner, now, 3_600)
                    .await
                {
                    Ok(lease_renewed) => lease_renewed,
                    Err(error) => {
                        tracing::error!(%error, "could not renew provider synchronization lease");
                        false
                    }
                };
                if !lease_renewed {
                    break;
                }

                if let Err(error) = service.synchronize_job(job).await {
                    tracing::warn!(
                        provider = %job.source(),
                        resource = job.resource(),
                        %error,
                        "provider synchronization failed"
                    );
                }
                last_run.insert(job, now_timestamp());
            }
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}

pub fn format_match(m: &Match) -> String {
    let radiant_score = if m.radiant.score_known {
        m.radiant.score.to_string()
    } else {
        "—".to_owned()
    };
    let dire_score = if m.dire.score_known {
        m.dire.score.to_string()
    } else {
        "—".to_owned()
    };
    format!(
        "⚔️ {} — {}\n{}:{}\n🏆 {}\n🎯 пики: {}, баны: {}",
        m.radiant.name,
        m.dire.name,
        radiant_score,
        dire_score,
        m.tournament.as_deref().unwrap_or("без турнира"),
        m.draft.iter().filter(|item| item.is_pick).count(),
        m.draft.iter().filter(|item| !item.is_pick).count()
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        domain::r#match::{DraftAction, Team},
        providers::http::ProviderError,
    };
    use async_trait::async_trait;
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };

    #[derive(Clone)]
    struct MockProvider {
        calls: Arc<AtomicUsize>,
        unauthorized: bool,
    }

    #[derive(Clone)]
    struct SyncMockProvider {
        calls: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl MatchProvider for SyncMockProvider {
        fn source_priority(&self) -> Vec<DataSource> {
            vec![DataSource::OpenDota, DataSource::PandaScore]
        }

        async fn live_matches(&self) -> Result<ProviderData<Vec<Match>>> {
            Ok(ProviderData::new(DataSource::OpenDota, Vec::new()))
        }

        async fn recent_matches(&self) -> Result<ProviderData<Vec<Match>>> {
            Ok(ProviderData::new(DataSource::OpenDota, Vec::new()))
        }

        async fn get_match(&self, reference: ProviderRef) -> Result<ProviderData<Match>> {
            Ok(ProviderData::new(
                reference.source,
                Match {
                    id: reference.id,
                    provider: reference.source,
                    ..Default::default()
                },
            ))
        }

        async fn tournaments(&self) -> Result<ProviderData<Vec<Tournament>>> {
            Ok(ProviderData::new(DataSource::OpenDota, Vec::new()))
        }

        async fn tournament_matches(
            &self,
            reference: ProviderRef,
        ) -> Result<ProviderData<Vec<Match>>> {
            Ok(ProviderData::new(reference.source, Vec::new()))
        }

        async fn synchronize(&self, job: SyncJob) -> Result<crate::providers::ProviderSyncData> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(crate::providers::ProviderSyncData {
                source: job.source(),
                resource: job.resource(),
                payload: serde_json::json!([{"id": 1001}]),
                raw_payload: Some(serde_json::json!([{"id": "raw-1001"}])),
            })
        }
    }

    #[async_trait]
    impl MatchProvider for MockProvider {
        fn source_priority(&self) -> Vec<DataSource> {
            vec![DataSource::PandaScore, DataSource::OpenDota]
        }

        async fn live_matches(&self) -> Result<ProviderData<Vec<Match>>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.unauthorized {
                return Err(ProviderError::Unauthorized {
                    provider: DataSource::PandaScore,
                }
                .into());
            }
            Err(ProviderError::RateLimited {
                provider: DataSource::PandaScore,
            }
            .into())
        }

        async fn recent_matches(&self) -> Result<ProviderData<Vec<Match>>> {
            Ok(ProviderData::new(DataSource::PandaScore, Vec::new()))
        }

        async fn get_match(&self, reference: ProviderRef) -> Result<ProviderData<Match>> {
            Ok(ProviderData::new(
                reference.source,
                Match {
                    id: reference.id,
                    provider: reference.source,
                    ..Default::default()
                },
            ))
        }

        async fn tournaments(&self) -> Result<ProviderData<Vec<Tournament>>> {
            Ok(ProviderData::new(DataSource::PandaScore, Vec::new()))
        }

        async fn tournament_matches(
            &self,
            reference: ProviderRef,
        ) -> Result<ProviderData<Vec<Match>>> {
            Ok(ProviderData::new(reference.source, Vec::new()))
        }
    }

    #[test]
    fn formats_draft_counts() {
        let value = Match {
            radiant: Team {
                name: "R".into(),
                score: 1,
                ..Default::default()
            },
            dire: Team {
                name: "D".into(),
                score: 2,
                ..Default::default()
            },
            draft: vec![
                DraftAction {
                    is_pick: true,
                    ..Default::default()
                },
                DraftAction {
                    is_pick: false,
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        assert!(format_match(&value).contains("пики: 1, баны: 1"));
    }

    #[tokio::test]
    async fn serves_transient_stale_cache_but_not_credential_errors() {
        let directory = tempfile::tempdir().unwrap();
        let database_path = directory.path().join("cache.db");
        std::fs::File::create(&database_path).unwrap();
        let repository =
            DatabaseRepository::connect(&format!("sqlite://{}", database_path.display()))
                .await
                .unwrap();
        repository.migrate().await.unwrap();
        let fetched_at = now_timestamp() - 120;
        repository
            .set_cache("pandascore", "live", "all", "[]", fetched_at)
            .await
            .unwrap();

        let calls = Arc::new(AtomicUsize::new(0));
        let service = MatchService::with_cache(
            MockProvider {
                calls: calls.clone(),
                unauthorized: false,
            },
            repository.clone(),
            CacheTtls {
                live: Duration::ZERO,
                ..CacheTtls::default()
            },
        );
        let stale = service.live().await.unwrap();
        assert!(stale.stale);
        assert_eq!(stale.source, DataSource::PandaScore);
        assert_eq!(stale.fetched_at, fetched_at);
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        repository
            .set_cache("pandascore", "live", "all", "[]", now_timestamp() - 301)
            .await
            .unwrap();
        assert!(service.live().await.is_err());
        repository
            .set_cache("pandascore", "live", "all", "[]", fetched_at)
            .await
            .unwrap();

        let unauthorized = MatchService::with_cache(
            MockProvider {
                calls: Arc::new(AtomicUsize::new(0)),
                unauthorized: true,
            },
            repository,
            CacheTtls {
                live: Duration::ZERO,
                ..CacheTtls::default()
            },
        );
        assert!(unauthorized.live().await.is_err());
    }

    #[tokio::test]
    async fn synchronized_collections_combine_sources_and_mark_expired_data_stale() {
        let directory = tempfile::tempdir().unwrap();
        let database_path = directory.path().join("sync-cache.db");
        std::fs::File::create(&database_path).unwrap();
        let repository =
            DatabaseRepository::connect(&format!("sqlite://{}", database_path.display()))
                .await
                .unwrap();
        repository.migrate().await.unwrap();
        let now = now_timestamp();
        repository
            .set_cache("opendota", "matches_live", "all", "[]", now - 121)
            .await
            .unwrap();
        repository
            .set_cache("pandascore", "matches_running", "all", "[]", now - 20)
            .await
            .unwrap();

        let service = MatchService::with_cache(
            MockProvider {
                calls: Arc::new(AtomicUsize::new(0)),
                unauthorized: false,
            },
            repository.clone(),
            CacheTtls::default(),
        );
        let response = service.live().await.unwrap();
        assert!(response.data.is_empty());
        assert!(response.stale);
        assert_eq!(response.source, DataSource::OpenDota);
        assert_eq!(response.fetched_at, now - 121);

        repository
            .set_cache("opendota", "matches_live", "all", "[]", now)
            .await
            .unwrap();
        assert!(!service.live().await.unwrap().stale);
    }

    #[tokio::test]
    async fn background_sync_persists_normalized_and_raw_cache_with_singleflight() {
        let directory = tempfile::tempdir().unwrap();
        let database_path = directory.path().join("sync-job.db");
        std::fs::File::create(&database_path).unwrap();
        let repository =
            DatabaseRepository::connect(&format!("sqlite://{}", database_path.display()))
                .await
                .unwrap();
        repository.migrate().await.unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let service = MatchService::with_cache(
            SyncMockProvider {
                calls: calls.clone(),
            },
            repository.clone(),
            CacheTtls::default(),
        );

        service
            .synchronize_job(SyncJob::PandaScoreUpcoming)
            .await
            .unwrap();
        service
            .synchronize_job(SyncJob::PandaScoreUpcoming)
            .await
            .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            repository
                .get_cache("pandascore", "matches_upcoming", "all")
                .await
                .unwrap()
                .unwrap()
                .payload,
            r#"[{"id":1001}]"#
        );
        assert_eq!(
            repository
                .get_cache("pandascore", "matches_upcoming_raw", "all")
                .await
                .unwrap()
                .unwrap()
                .payload,
            r#"[{"id":"raw-1001"}]"#
        );
    }
}

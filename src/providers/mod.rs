use crate::domain::r#match::{DataSource, Match, ProviderRef, Tournament};
use anyhow::{bail, Result};
use async_trait::async_trait;
use serde_json::Value;

pub mod http;
pub mod opendota;
pub mod pandascore;
pub mod router;

#[derive(Clone, Debug, PartialEq)]
pub struct ProviderData<T> {
    pub source: DataSource,
    pub data: T,
}

impl<T> ProviderData<T> {
    pub fn new(source: DataSource, data: T) -> Self {
        Self { source, data }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SyncJob {
    OpenDotaLive,
    OpenDotaRecent,
    OpenDotaTournaments,
    OpenDotaReference,
    PandaScoreRunning,
    PandaScoreUpcoming,
    PandaScorePast,
    PandaScoreIncidents,
    PandaScoreTournamentsUpcoming,
    PandaScoreReference,
}

impl SyncJob {
    pub fn source(self) -> DataSource {
        match self {
            Self::OpenDotaLive
            | Self::OpenDotaRecent
            | Self::OpenDotaTournaments
            | Self::OpenDotaReference => DataSource::OpenDota,
            Self::PandaScoreRunning
            | Self::PandaScoreUpcoming
            | Self::PandaScorePast
            | Self::PandaScoreIncidents
            | Self::PandaScoreTournamentsUpcoming
            | Self::PandaScoreReference => DataSource::PandaScore,
        }
    }

    pub fn resource(self) -> &'static str {
        match self {
            Self::OpenDotaLive => "matches_live",
            Self::OpenDotaRecent => "matches_recent",
            Self::OpenDotaTournaments => "tournaments",
            Self::OpenDotaReference => "reference_catalogues",
            Self::PandaScoreRunning => "matches_running",
            Self::PandaScoreUpcoming => "matches_upcoming",
            Self::PandaScorePast => "matches_past",
            Self::PandaScoreIncidents => "incidents",
            Self::PandaScoreTournamentsUpcoming => "tournaments_upcoming",
            Self::PandaScoreReference => "reference_catalogues",
        }
    }
}

#[derive(Clone, Debug)]
pub struct ProviderSyncData {
    pub source: DataSource,
    pub resource: &'static str,
    pub payload: Value,
    pub raw_payload: Option<Value>,
}

#[async_trait]
pub trait MatchProvider: Clone + Send + Sync + 'static {
    fn source_priority(&self) -> Vec<DataSource>;
    async fn live_matches(&self) -> Result<ProviderData<Vec<Match>>>;
    async fn upcoming_matches(&self) -> Result<ProviderData<Vec<Match>>> {
        bail!("provider does not supply upcoming matches")
    }
    async fn recent_matches(&self) -> Result<ProviderData<Vec<Match>>>;
    async fn get_match(&self, reference: ProviderRef) -> Result<ProviderData<Match>>;
    async fn tournaments(&self) -> Result<ProviderData<Vec<Tournament>>>;
    async fn tournament_matches(&self, reference: ProviderRef) -> Result<ProviderData<Vec<Match>>>;
    async fn synchronize(&self, job: SyncJob) -> Result<ProviderSyncData> {
        bail!(
            "provider does not implement background job {}",
            job.resource()
        )
    }

    async fn should_pause_background(&self, _source: DataSource) -> Result<bool> {
        Ok(false)
    }
}

pub fn ensure_source(reference: ProviderRef, expected: DataSource) -> Result<i64> {
    if reference.source != expected {
        bail!(
            "provider ID belongs to {}, but this operation is routed to {}",
            reference.source,
            expected
        );
    }
    Ok(reference.id)
}

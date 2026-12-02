use crate::{
    domain::r#match::{DataSource, Match, ProviderRef, Tournament},
    providers::{
        ensure_source, opendota::OpenDotaClient, pandascore::PandaScoreClient, MatchProvider,
        ProviderData,
    },
    services::reconcile::{reconcile_matches, reconcile_tournaments},
};
use anyhow::{bail, Result};
use async_trait::async_trait;

#[derive(Clone)]
enum ProviderClient {
    OpenDota(OpenDotaClient),
    PandaScore(PandaScoreClient),
}

impl ProviderClient {
    fn source(&self) -> DataSource {
        match self {
            Self::OpenDota(_) => DataSource::OpenDota,
            Self::PandaScore(_) => DataSource::PandaScore,
        }
    }

    async fn live_matches(&self) -> Result<ProviderData<Vec<Match>>> {
        match self {
            Self::OpenDota(client) => <OpenDotaClient as MatchProvider>::live_matches(client).await,
            Self::PandaScore(client) => client.live_matches().await,
        }
    }

    async fn upcoming_matches(&self) -> Result<ProviderData<Vec<Match>>> {
        match self {
            Self::OpenDota(client) => {
                <OpenDotaClient as MatchProvider>::upcoming_matches(client).await
            }
            Self::PandaScore(client) => {
                <PandaScoreClient as MatchProvider>::upcoming_matches(client).await
            }
        }
    }

    async fn recent_matches(&self) -> Result<ProviderData<Vec<Match>>> {
        match self {
            Self::OpenDota(client) => {
                <OpenDotaClient as MatchProvider>::recent_matches(client).await
            }
            Self::PandaScore(client) => client.recent_matches().await,
        }
    }

    async fn get_match(&self, reference: ProviderRef) -> Result<ProviderData<Match>> {
        match self {
            Self::OpenDota(client) => {
                <OpenDotaClient as MatchProvider>::get_match(client, reference).await
            }
            Self::PandaScore(client) => client.get_match(reference).await,
        }
    }

    async fn tournaments(&self) -> Result<ProviderData<Vec<Tournament>>> {
        match self {
            Self::OpenDota(client) => <OpenDotaClient as MatchProvider>::tournaments(client).await,
            Self::PandaScore(client) => client.tournaments().await,
        }
    }

    async fn tournament_matches(&self, reference: ProviderRef) -> Result<ProviderData<Vec<Match>>> {
        match self {
            Self::OpenDota(client) => {
                <OpenDotaClient as MatchProvider>::tournament_matches(client, reference).await
            }
            Self::PandaScore(client) => client.tournament_matches(reference).await,
        }
    }

    async fn synchronize(&self, job: super::SyncJob) -> Result<super::ProviderSyncData> {
        match self {
            Self::OpenDota(client) => {
                <OpenDotaClient as MatchProvider>::synchronize(client, job).await
            }
            Self::PandaScore(client) => {
                <PandaScoreClient as MatchProvider>::synchronize(client, job).await
            }
        }
    }

    async fn should_pause_background(&self, source: DataSource) -> Result<bool> {
        match self {
            Self::OpenDota(client) => {
                <OpenDotaClient as MatchProvider>::should_pause_background(client, source).await
            }
            Self::PandaScore(client) => {
                <PandaScoreClient as MatchProvider>::should_pause_background(client, source).await
            }
        }
    }
}

#[derive(Clone)]
pub struct ProviderRouter {
    primary: ProviderClient,
    fallback: Option<ProviderClient>,
}

impl ProviderRouter {
    pub fn new(
        primary: DataSource,
        opendota: OpenDotaClient,
        pandascore: Option<PandaScoreClient>,
    ) -> Result<Self> {
        let opendota = ProviderClient::OpenDota(opendota);
        let pandascore = pandascore.map(ProviderClient::PandaScore);
        let (primary, fallback) = match primary {
            DataSource::OpenDota => (opendota, pandascore),
            DataSource::PandaScore => {
                let primary = pandascore.ok_or_else(|| {
                    anyhow::anyhow!("PandaScore is selected, but no API token was configured")
                })?;
                (primary, Some(opendota))
            }
        };
        Ok(Self { primary, fallback })
    }

    fn provider_for(&self, source: DataSource) -> Result<&ProviderClient> {
        if self.primary.source() == source {
            return Ok(&self.primary);
        }
        if let Some(fallback) = &self.fallback {
            if fallback.source() == source {
                return Ok(fallback);
            }
        }
        bail!("provider {source} is not configured")
    }
}

#[async_trait]
impl MatchProvider for ProviderRouter {
    fn source_priority(&self) -> Vec<DataSource> {
        let mut sources = vec![self.primary.source()];
        if let Some(fallback) = &self.fallback {
            sources.push(fallback.source());
        }
        sources
    }

    async fn live_matches(&self) -> Result<ProviderData<Vec<Match>>> {
        let Some(fallback) = &self.fallback else {
            return self.primary.live_matches().await;
        };
        let (opendota, pandascore) = match self.primary.source() {
            DataSource::OpenDota => {
                tokio::join!(self.primary.live_matches(), fallback.live_matches())
            }
            DataSource::PandaScore => {
                tokio::join!(fallback.live_matches(), self.primary.live_matches())
            }
        };
        merge_match_responses(opendota, pandascore, "live matches")
    }

    async fn upcoming_matches(&self) -> Result<ProviderData<Vec<Match>>> {
        self.provider_for(DataSource::PandaScore)?
            .upcoming_matches()
            .await
    }

    async fn recent_matches(&self) -> Result<ProviderData<Vec<Match>>> {
        let Some(fallback) = &self.fallback else {
            return self.primary.recent_matches().await;
        };
        let (opendota, pandascore) = match self.primary.source() {
            DataSource::OpenDota => {
                tokio::join!(self.primary.recent_matches(), fallback.recent_matches())
            }
            DataSource::PandaScore => {
                tokio::join!(fallback.recent_matches(), self.primary.recent_matches())
            }
        };
        merge_match_responses(opendota, pandascore, "recent matches")
    }

    async fn get_match(&self, reference: ProviderRef) -> Result<ProviderData<Match>> {
        let provider = self.provider_for(reference.source)?;
        ensure_source(reference, provider.source())?;
        provider.get_match(reference).await
    }

    async fn tournaments(&self) -> Result<ProviderData<Vec<Tournament>>> {
        let Some(fallback) = &self.fallback else {
            return self.primary.tournaments().await;
        };
        let (opendota, pandascore) = match self.primary.source() {
            DataSource::OpenDota => {
                tokio::join!(self.primary.tournaments(), fallback.tournaments())
            }
            DataSource::PandaScore => {
                tokio::join!(fallback.tournaments(), self.primary.tournaments())
            }
        };
        merge_tournament_responses(opendota, pandascore)
    }

    async fn tournament_matches(&self, reference: ProviderRef) -> Result<ProviderData<Vec<Match>>> {
        let provider = self.provider_for(reference.source)?;
        ensure_source(reference, provider.source())?;
        provider.tournament_matches(reference).await
    }

    async fn synchronize(&self, job: super::SyncJob) -> Result<super::ProviderSyncData> {
        let provider = self.provider_for(job.source())?;
        provider.synchronize(job).await
    }

    async fn should_pause_background(&self, source: DataSource) -> Result<bool> {
        self.provider_for(source)?
            .should_pause_background(source)
            .await
    }
}

fn merge_match_responses(
    opendota: Result<ProviderData<Vec<Match>>>,
    pandascore: Result<ProviderData<Vec<Match>>>,
    collection_name: &str,
) -> Result<ProviderData<Vec<Match>>> {
    match (opendota, pandascore) {
        (Ok(opendota), Ok(pandascore)) => Ok(ProviderData::new(
            DataSource::OpenDota,
            reconcile_matches(opendota.data, pandascore.data),
        )),
        (Ok(data), Err(error)) | (Err(error), Ok(data)) => {
            tracing::warn!(
                collection = collection_name,
                %error,
                "one provider is unavailable; serving the other provider's whole collection"
            );
            Ok(data)
        }
        (Err(opendota), Err(pandascore)) => {
            bail!("both providers failed to load {collection_name}: OpenDota: {opendota:#}; PandaScore: {pandascore:#}")
        }
    }
}

fn merge_tournament_responses(
    opendota: Result<ProviderData<Vec<Tournament>>>,
    pandascore: Result<ProviderData<Vec<Tournament>>>,
) -> Result<ProviderData<Vec<Tournament>>> {
    match (opendota, pandascore) {
        (Ok(opendota), Ok(pandascore)) => Ok(ProviderData::new(
            DataSource::OpenDota,
            reconcile_tournaments(opendota.data, pandascore.data),
        )),
        (Ok(data), Err(error)) | (Err(error), Ok(data)) => {
            tracing::warn!(
                %error,
                "one provider is unavailable; serving the other provider's whole tournament collection"
            );
            Ok(data)
        }
        (Err(opendota), Err(pandascore)) => {
            bail!("both providers failed to load tournament catalogues: OpenDota: {opendota:#}; PandaScore: {pandascore:#}")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::r#match::Team;
    use chrono::{TimeZone, Utc};
    use std::time::Duration;

    fn opendota() -> OpenDotaClient {
        OpenDotaClient::with_budget(
            "https://api.opendota.com/api".to_owned(),
            Duration::from_secs(1),
            2,
            None,
        )
        .unwrap()
    }

    fn pandascore() -> PandaScoreClient {
        PandaScoreClient::with_budget(
            "https://api.pandascore.co".to_owned(),
            "test-token-not-a-secret".to_owned(),
            Duration::from_secs(1),
            2,
            None,
        )
        .unwrap()
    }

    fn match_record(source: DataSource, id: i64, left: &str, right: &str) -> Match {
        Match {
            id,
            provider: source,
            started_at: Some(Utc.with_ymd_and_hms(2026, 12, 1, 12, 0, 0).unwrap()),
            tournament: Some("ESL One".to_owned()),
            radiant: Team {
                name: left.to_owned(),
                ..Default::default()
            },
            dire: Team {
                name: right.to_owned(),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    #[test]
    fn configures_both_providers_in_one_router() {
        let router =
            ProviderRouter::new(DataSource::OpenDota, opendota(), Some(pandascore())).unwrap();
        assert_eq!(
            router.source_priority(),
            vec![DataSource::OpenDota, DataSource::PandaScore]
        );
    }

    #[test]
    fn merges_confidently_matched_results_but_keeps_both_external_ids() {
        let response = merge_match_responses(
            Ok(ProviderData::new(
                DataSource::OpenDota,
                vec![match_record(DataSource::OpenDota, 81, "Team A", "Team B")],
            )),
            Ok(ProviderData::new(
                DataSource::PandaScore,
                vec![match_record(DataSource::PandaScore, 19, "Team B", "Team A")],
            )),
            "test",
        )
        .unwrap();
        assert_eq!(response.data.len(), 1);
        assert_eq!(response.data[0].id, 81);
        assert_eq!(response.data[0].provider, DataSource::OpenDota);
        assert_eq!(
            response.data[0].schedule_ref,
            Some(ProviderRef {
                source: DataSource::PandaScore,
                id: 19
            })
        );
    }

    #[test]
    fn provider_outage_returns_the_other_providers_whole_collection() {
        let only_pandascore = vec![match_record(DataSource::PandaScore, 19, "Team A", "Team B")];
        let response = merge_match_responses(
            Err(anyhow::anyhow!("OpenDota unavailable")),
            Ok(ProviderData::new(
                DataSource::PandaScore,
                only_pandascore.clone(),
            )),
            "test",
        )
        .unwrap();
        assert_eq!(response.data, only_pandascore);
    }
}

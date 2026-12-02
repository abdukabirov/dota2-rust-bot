use crate::{
    domain::r#match::{DataSource, Game, Match, ProviderRef, Team, Tournament},
    providers::{
        ensure_source,
        http::{ApiHttpClient, ProviderError, ProviderRequestBudget},
        MatchProvider, ProviderData, ProviderSyncData, SyncJob,
    },
};
use anyhow::{Context, Result};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{collections::HashSet, time::Duration};

const PAGE_SIZE: usize = 100;

#[derive(Clone)]
pub struct PandaScoreClient {
    http: ApiHttpClient,
    base_url: String,
    token: String,
}

impl PandaScoreClient {
    pub fn with_budget(
        base_url: String,
        token: String,
        timeout: Duration,
        max_concurrent_requests: usize,
        budget: Option<ProviderRequestBudget>,
    ) -> Result<Self> {
        anyhow::ensure!(!token.trim().is_empty(), "PandaScore API token is empty");
        anyhow::ensure!(
            base_url.starts_with("https://") || base_url.starts_with("http://"),
            "PANDASCORE_BASE_URL must be an absolute HTTP URL"
        );
        Ok(Self {
            http: ApiHttpClient::with_budget(timeout, max_concurrent_requests, budget)?,
            base_url: base_url.trim_end_matches('/').to_owned(),
            token,
        })
    }

    async fn get<T: for<'de> Deserialize<'de>>(&self, path: &str) -> Result<T> {
        self.http
            .get_json(
                DataSource::PandaScore,
                &format!("{}{path}", self.base_url),
                Some(&self.token),
            )
            .await
            .with_context(|| format!("PandaScore request failed for {path}"))
    }

    async fn pages<T: for<'de> Deserialize<'de>>(&self, path: &str) -> Result<Vec<T>> {
        self.get::<Vec<T>>(&page_url(path)).await
    }

    async fn match_list(&self, path: &str) -> Result<Vec<Match>> {
        self.match_list_with_raw(path)
            .await
            .map(|(matches, _)| matches)
    }

    async fn match_list_with_raw(&self, path: &str) -> Result<(Vec<Match>, Value)> {
        let rows = self.pages::<ApiMatch>(path).await?;
        let raw = serde_json::to_value(&rows)?;
        let matches = rows.into_iter().map(Match::from).collect();
        Ok((matches, raw))
    }

    async fn upcoming_tournaments(&self) -> Result<Vec<Tournament>> {
        let rows = self
            .pages::<ApiTournament>("/dota2/tournaments/upcoming")
            .await?;
        let mut seen = HashSet::new();
        let mut tournaments = rows
            .into_iter()
            .filter_map(|row| {
                let league_name = row.league.as_ref()?.name.as_deref()?;
                let series = tournament_series(league_name)?;
                if !seen.insert(row.id) {
                    return None;
                }
                let serie_name = row
                    .serie
                    .as_ref()
                    .and_then(|serie| serie.full_name.as_deref())
                    .or_else(|| row.serie.as_ref().and_then(|serie| serie.name.as_deref()));
                let name = match (serie_name, row.name.as_deref()) {
                    (Some(serie), Some(tournament))
                        if !serie.trim().is_empty() && !tournament.trim().is_empty() =>
                    {
                        format!("{serie} — {tournament}")
                    }
                    (Some(serie), _) if !serie.trim().is_empty() => serie.to_owned(),
                    (_, Some(tournament)) if !tournament.trim().is_empty() => tournament.to_owned(),
                    _ => return None,
                };
                Some(Tournament {
                    id: row.id,
                    provider: DataSource::PandaScore,
                    canonical_id: None,
                    schedule_ref: None,
                    name,
                    series: series.to_owned(),
                })
            })
            .collect::<Vec<_>>();
        tournaments.sort_by(|left, right| {
            left.series
                .cmp(&right.series)
                .then_with(|| right.id.cmp(&left.id))
                .then_with(|| left.name.cmp(&right.name))
        });
        Ok(tournaments)
    }

    async fn reference_catalogues(&self) -> Result<Value> {
        let leagues = self
            .get::<Vec<Value>>("/dota2/leagues?per_page=100&page=1")
            .await?;
        let teams = self
            .get::<Vec<Value>>("/dota2/teams?per_page=100&page=1")
            .await?;
        Ok(json!({ "leagues": leagues, "teams": teams }))
    }

    async fn synchronize_job(&self, job: SyncJob) -> Result<ProviderSyncData> {
        let (payload, raw_payload) = match job {
            SyncJob::PandaScoreRunning => {
                let (matches, raw) = self.match_list_with_raw("/dota2/matches/running").await?;
                (serde_json::to_value(matches)?, Some(raw))
            }
            SyncJob::PandaScoreUpcoming => {
                let (matches, raw) = self.match_list_with_raw("/dota2/matches/upcoming").await?;
                (serde_json::to_value(matches)?, Some(raw))
            }
            SyncJob::PandaScorePast => {
                let (matches, raw) = self.match_list_with_raw("/dota2/matches/past").await?;
                (serde_json::to_value(matches)?, Some(raw))
            }
            SyncJob::PandaScoreIncidents => (
                self.get::<Vec<Value>>("/incidents?filter[videogame]=dota2&per_page=100&page=1")
                    .await?
                    .into(),
                None,
            ),
            SyncJob::PandaScoreTournamentsUpcoming => (
                serde_json::to_value(self.upcoming_tournaments().await?)?,
                None,
            ),
            SyncJob::PandaScoreReference => (self.reference_catalogues().await?, None),
            _ => anyhow::bail!("sync job {} does not belong to PandaScore", job.resource()),
        };
        Ok(ProviderSyncData {
            source: DataSource::PandaScore,
            resource: job.resource(),
            payload,
            raw_payload,
        })
    }

    pub async fn should_pause_background(&self) -> Result<bool, ProviderError> {
        self.http.should_pause_background().await
    }
}

#[async_trait]
impl MatchProvider for PandaScoreClient {
    fn source_priority(&self) -> Vec<DataSource> {
        vec![DataSource::PandaScore]
    }

    async fn live_matches(&self) -> Result<ProviderData<Vec<Match>>> {
        Ok(ProviderData::new(
            DataSource::PandaScore,
            self.match_list("/dota2/matches/running").await?,
        ))
    }

    async fn upcoming_matches(&self) -> Result<ProviderData<Vec<Match>>> {
        Ok(ProviderData::new(
            DataSource::PandaScore,
            self.match_list("/dota2/matches/upcoming").await?,
        ))
    }

    async fn recent_matches(&self) -> Result<ProviderData<Vec<Match>>> {
        Ok(ProviderData::new(
            DataSource::PandaScore,
            self.match_list("/dota2/matches/past").await?,
        ))
    }

    async fn get_match(&self, reference: ProviderRef) -> Result<ProviderData<Match>> {
        let _id = ensure_source(reference, DataSource::PandaScore)?;
        anyhow::bail!(
            "PandaScore match details are not requested from the Historical endpoint; use OpenDota details"
        )
    }

    async fn tournaments(&self) -> Result<ProviderData<Vec<Tournament>>> {
        Ok(ProviderData::new(
            DataSource::PandaScore,
            self.upcoming_tournaments().await?,
        ))
    }

    async fn tournament_matches(&self, reference: ProviderRef) -> Result<ProviderData<Vec<Match>>> {
        let tournament_id = ensure_source(reference, DataSource::PandaScore)?;
        let mut matches = self
            .match_list(&format!("/dota2/tournaments/{tournament_id}/matches"))
            .await?;
        matches.sort_by(|left, right| {
            right
                .started_at
                .cmp(&left.started_at)
                .then_with(|| right.id.cmp(&left.id))
        });
        Ok(ProviderData::new(DataSource::PandaScore, matches))
    }

    async fn synchronize(&self, job: SyncJob) -> Result<ProviderSyncData> {
        self.synchronize_job(job).await
    }

    async fn should_pause_background(&self, source: DataSource) -> Result<bool> {
        ensure_source(ProviderRef { source, id: 1 }, DataSource::PandaScore)?;
        Ok(self.should_pause_background().await?)
    }
}

fn tournament_series(name: &str) -> Option<&'static str> {
    let name = name.to_ascii_lowercase();
    if name.contains("blast") {
        Some("BLAST")
    } else if name.contains("esl") {
        Some("ESL")
    } else if name.contains("international") {
        Some("The International")
    } else if name.contains("dreamleague") || name.contains("dream league") {
        Some("DreamLeague")
    } else {
        None
    }
}

fn page_url(path: &str) -> String {
    let separator = if path.contains('?') { '&' } else { '?' };
    format!("{path}{separator}per_page={PAGE_SIZE}&page=1")
}

#[derive(Debug, Deserialize, Serialize)]
struct ApiMatch {
    id: i64,
    #[serde(default)]
    serie_id: Option<i64>,
    #[serde(default)]
    begin_at: Option<DateTime<Utc>>,
    #[serde(default, alias = "scheduled_at")]
    schedule_at: Option<DateTime<Utc>>,
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    number_of_games: Option<u8>,
    #[serde(default)]
    winner_id: Option<i64>,
    #[serde(default)]
    opponents: Vec<ApiOpponent>,
    #[serde(default)]
    results: Vec<ApiResult>,
    #[serde(default)]
    games: Vec<ApiGame>,
    #[serde(default)]
    tournament: Option<ApiNamedResource>,
    #[serde(default)]
    serie: Option<ApiSerie>,
}

#[derive(Debug, Deserialize)]
struct ApiTournament {
    id: i64,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    league: Option<ApiNamedResource>,
    #[serde(default)]
    serie: Option<ApiSerie>,
}

#[derive(Debug, Deserialize, Serialize)]
struct ApiSerie {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    full_name: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
struct ApiNamedResource {
    #[serde(default)]
    name: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
struct ApiOpponent {
    #[serde(default)]
    opponent: Option<ApiTeam>,
}

#[derive(Debug, Deserialize, Serialize)]
struct ApiTeam {
    id: i64,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    image_url: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
struct ApiResult {
    team_id: i64,
    #[serde(default)]
    score: Option<u16>,
}

#[derive(Debug, Deserialize, Serialize)]
struct ApiGame {
    id: i64,
    #[serde(default)]
    position: Option<u8>,
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    begin_at: Option<DateTime<Utc>>,
    #[serde(default)]
    winner: Option<ApiGameWinner>,
}

#[derive(Debug, Deserialize, Serialize)]
struct ApiGameWinner {
    #[serde(default)]
    id: Option<i64>,
}

impl From<ApiMatch> for Match {
    fn from(value: ApiMatch) -> Self {
        let teams = value
            .opponents
            .into_iter()
            .filter_map(|opponent| opponent.opponent)
            .take(2)
            .collect::<Vec<_>>();
        let radiant_id = teams.first().map(|team| team.id);
        let dire_id = teams.get(1).map(|team| team.id);
        let score_for = |team_id: Option<i64>| {
            team_id
                .and_then(|id| value.results.iter().find(|result| result.team_id == id))
                .and_then(|result| result.score)
        };
        let winner_team_id = value.winner_id.or_else(|| {
            let scores = value
                .results
                .iter()
                .filter_map(|result| result.score.map(|score| (result.team_id, score)))
                .collect::<Vec<_>>();
            if scores.len() != 2 || scores[0].1 == scores[1].1 {
                None
            } else {
                Some(if scores[0].1 > scores[1].1 {
                    scores[0].0
                } else {
                    scores[1].0
                })
            }
        });
        let finished = value.status.as_deref() == Some("finished");
        let games = value
            .games
            .into_iter()
            .filter_map(|game| {
                let position = game.position?;
                Some(Game {
                    id: game.id,
                    position,
                    started_at: game.begin_at,
                    finished: game.status.as_deref().map(|status| status == "finished"),
                    winner_team_id: game.winner.and_then(|winner| winner.id),
                })
            })
            .collect();
        let tournament = value
            .tournament
            .and_then(|tournament| tournament.name)
            .or_else(|| value.serie.and_then(|serie| serie.full_name.or(serie.name)));

        Self {
            id: value.id,
            provider: DataSource::PandaScore,
            canonical_id: None,
            schedule_ref: None,
            sides_known: false,
            series_id: None,
            event_series_id: value.serie_id,
            series_type: None,
            number_of_games: value.number_of_games,
            radiant: Team {
                name: team_name(teams.first()),
                score: score_for(radiant_id).unwrap_or_default(),
                score_known: score_for(radiant_id).is_some(),
                team_id: radiant_id,
                logo_url: teams
                    .first()
                    .and_then(|team| safe_image_url(team.image_url.as_deref())),
            },
            dire: Team {
                name: team_name(teams.get(1)),
                score: score_for(dire_id).unwrap_or_default(),
                score_known: score_for(dire_id).is_some(),
                team_id: dire_id,
                logo_url: teams
                    .get(1)
                    .and_then(|team| safe_image_url(team.image_url.as_deref())),
            },
            radiant_win: None,
            winner_team_id,
            tournament,
            started_at: value.begin_at.or(value.schedule_at),
            finished,
            draft: Vec::new(),
            games,
        }
    }
}

fn team_name(team: Option<&ApiTeam>) -> String {
    team.and_then(|team| team.name.as_deref())
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .unwrap_or_default()
        .to_owned()
}

fn safe_image_url(url: Option<&str>) -> Option<String> {
    let url = url?;
    let parsed = url::Url::parse(url).ok()?;
    (parsed.scheme() == "https" && parsed.host_str().is_some()).then(|| url.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_series_match_games_without_assigning_radiant_dire_sides() {
        let value: ApiMatch = serde_json::from_str(
            r#"{
                "id": 41,
                "serie_id": 7,
                "begin_at": "2025-02-01T12:00:00Z",
                "status": "finished",
                "number_of_games": 3,
                "winner_id": 22,
                "opponents": [
                    {"opponent":{"id":11,"name":"Team A","image_url":"https://cdn.example/a.png"}},
                    {"opponent":{"id":22,"name":"Team B","image_url":"http://unsafe.example/b.png"}}
                ],
                "results": [
                    {"team_id":11,"score":1},
                    {"team_id":22,"score":2}
                ],
                "games": [
                    {"id":101,"position":1,"status":"finished","winner":{"id":11}},
                    {"id":102,"position":2,"status":"finished","winner":{"id":22}}
                ]
            }"#,
        )
        .expect("PandaScore match response should deserialize");

        let value = Match::from(value);
        assert_eq!(value.provider, DataSource::PandaScore);
        assert!(!value.sides_known);
        assert_eq!(value.id, 41);
        assert_eq!(value.event_series_id, Some(7));
        assert_eq!(value.winner_team_id, Some(22));
        assert_eq!(value.radiant.score, 1);
        assert!(value.radiant.score_known);
        assert_eq!(value.dire.score, 2);
        assert!(value.dire.score_known);
        assert!(value.radiant.logo_url.is_some());
        assert!(value.dire.logo_url.is_none());
        assert_eq!(value.games.len(), 2);
        assert_eq!(value.games[1].id, 102);
        assert_eq!(value.games[1].winner_team_id, Some(22));
        assert!(value.draft.is_empty());
    }

    #[test]
    fn leaves_unknown_teams_scores_and_game_positions_unset() {
        let value: ApiMatch = serde_json::from_str(
            r#"{
                "id": 42,
                "opponents": [],
                "results": [],
                "games": [{"id":103,"status":"running"}]
            }"#,
        )
        .unwrap();
        let value = Match::from(value);
        assert!(value.radiant.name.is_empty());
        assert!(!value.radiant.score_known);
        assert!(!value.dire.score_known);
        assert!(value.games.is_empty());
        assert!(value.winner_team_id.is_none());
        assert!(value.radiant_win.is_none());
    }

    #[test]
    fn selects_only_the_supported_tournament_series() {
        assert_eq!(tournament_series("BLAST Slam IX"), Some("BLAST"));
        assert_eq!(tournament_series("ESL One"), Some("ESL"));
        assert_eq!(
            tournament_series("The International"),
            Some("The International")
        );
        assert_eq!(tournament_series("Dream League"), Some("DreamLeague"));
        assert_eq!(tournament_series("Community Cup"), None);
    }

    #[test]
    fn scheduled_polling_requests_one_hundred_records_on_one_page() {
        assert_eq!(
            page_url("/dota2/matches/upcoming"),
            "/dota2/matches/upcoming?per_page=100&page=1"
        );
        assert_eq!(
            page_url("/incidents?filter[videogame]=dota2"),
            "/incidents?filter[videogame]=dota2&per_page=100&page=1"
        );
    }

    #[test]
    fn identifies_restricted_match_details_as_a_provider_error() {
        let error = crate::providers::http::ProviderError::Forbidden {
            provider: DataSource::PandaScore,
        };
        assert!(!error.can_serve_stale());
    }
}

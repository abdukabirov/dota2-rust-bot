use crate::domain::r#match::{DataSource, Match, ProviderRef, Tournament};
const MATCH_TIME_TOLERANCE_SECONDS: i64 = 10 * 60;

pub fn reconcile_tournaments(
    opendota_tournaments: Vec<Tournament>,
    pandascore_tournaments: Vec<Tournament>,
) -> Vec<Tournament> {
    let candidates = pandascore_tournaments
        .iter()
        .map(|pandascore_tournament| {
            opendota_tournaments
                .iter()
                .enumerate()
                .filter_map(|(index, opendota_tournament)| {
                    let same_name = normalized_name(Some(&opendota_tournament.name))
                        == normalized_name(Some(&pandascore_tournament.name));
                    let same_series = normalized_name(Some(&opendota_tournament.series))
                        == normalized_name(Some(&pandascore_tournament.series));
                    (same_name && same_series).then_some(index)
                })
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    let mut opendota_candidate_counts = vec![0; opendota_tournaments.len()];
    for candidate_matches in &candidates {
        if candidate_matches.len() == 1 {
            opendota_candidate_counts[candidate_matches[0]] += 1;
        }
    }

    let mut used_opendota = vec![false; opendota_tournaments.len()];
    let mut result = Vec::with_capacity(opendota_tournaments.len() + pandascore_tournaments.len());
    for (pandascore_tournament, candidate_matches) in
        pandascore_tournaments.into_iter().zip(candidates)
    {
        if candidate_matches.len() == 1 {
            let index = candidate_matches[0];
            if opendota_candidate_counts[index] == 1 && !used_opendota[index] {
                let mut canonical = opendota_tournaments[index].clone();
                canonical.canonical_id = Some(format!(
                    "canonical:tournament:{}~{}+{}~{}",
                    canonical.provider,
                    canonical.id,
                    pandascore_tournament.provider,
                    pandascore_tournament.id
                ));
                canonical.schedule_ref = Some(ProviderRef {
                    source: pandascore_tournament.provider,
                    id: pandascore_tournament.id,
                });
                used_opendota[index] = true;
                result.push(canonical);
                continue;
            }
        }
        result.push(pandascore_tournament);
    }
    result.extend(
        opendota_tournaments
            .into_iter()
            .enumerate()
            .filter_map(|(index, value)| (!used_opendota[index]).then_some(value)),
    );
    result.sort_by(|left, right| {
        left.series
            .cmp(&right.series)
            .then_with(|| right.id.cmp(&left.id))
            .then_with(|| left.name.cmp(&right.name))
    });
    result
}

pub fn reconcile_matches(
    opendota_matches: Vec<Match>,
    pandascore_matches: Vec<Match>,
) -> Vec<Match> {
    let candidates = pandascore_matches
        .iter()
        .map(|pandascore_match| {
            opendota_matches
                .iter()
                .enumerate()
                .filter_map(|(index, opendota_match)| {
                    matches_same_fixture(opendota_match, pandascore_match).then_some(index)
                })
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    let mut opendota_candidate_counts = vec![0; opendota_matches.len()];
    for candidate_matches in &candidates {
        for &index in candidate_matches {
            opendota_candidate_counts[index] += 1;
        }
    }

    let mut used_opendota = vec![false; opendota_matches.len()];
    let mut result = Vec::with_capacity(opendota_matches.len() + pandascore_matches.len());
    for (pandascore_match, candidate_matches) in pandascore_matches.into_iter().zip(candidates) {
        if candidate_matches.len() == 1 {
            let index = candidate_matches[0];
            if opendota_candidate_counts[index] == 1 && !used_opendota[index] {
                let mut canonical = opendota_matches[index].clone();
                supplement_from_schedule(&mut canonical, &pandascore_match);
                canonical.canonical_id = Some(format!(
                    "canonical:{}+{}",
                    ProviderRef {
                        source: DataSource::OpenDota,
                        id: canonical.id,
                    }
                    .key(),
                    ProviderRef {
                        source: DataSource::PandaScore,
                        id: pandascore_match.id,
                    }
                    .key()
                ));
                canonical.schedule_ref = Some(ProviderRef {
                    source: DataSource::PandaScore,
                    id: pandascore_match.id,
                });
                used_opendota[index] = true;
                result.push(canonical);
                continue;
            }
        }
        result.push(pandascore_match);
    }
    result.extend(
        opendota_matches
            .into_iter()
            .enumerate()
            .filter_map(|(index, value)| (!used_opendota[index]).then_some(value)),
    );
    result.sort_by(|left, right| {
        right
            .started_at
            .cmp(&left.started_at)
            .then_with(|| left.provider.as_str().cmp(right.provider.as_str()))
            .then_with(|| left.id.cmp(&right.id))
    });
    result
}

fn matches_same_fixture(opendota_match: &Match, pandascore_match: &Match) -> bool {
    if opendota_match.provider != DataSource::OpenDota
        || pandascore_match.provider != DataSource::PandaScore
        || opendota_match.id <= 0
        || pandascore_match.id <= 0
        || opendota_match.finished != pandascore_match.finished
    {
        return false;
    }
    let Some(opendota_time) = opendota_match.started_at else {
        return false;
    };
    let Some(pandascore_time) = pandascore_match.started_at else {
        return false;
    };
    if (opendota_time - pandascore_time).num_seconds().abs() > MATCH_TIME_TOLERANCE_SECONDS {
        return false;
    }
    let Some(opendota_tournament) = normalized_name(opendota_match.tournament.as_deref()) else {
        return false;
    };
    let Some(pandascore_tournament) = normalized_name(pandascore_match.tournament.as_deref())
    else {
        return false;
    };
    if opendota_tournament != pandascore_tournament {
        return false;
    }
    let Some(opendota_teams) = team_names(opendota_match) else {
        return false;
    };
    let Some(pandascore_teams) = team_names(pandascore_match) else {
        return false;
    };
    if opendota_teams != pandascore_teams {
        return false;
    }
    results_compatible(opendota_match, pandascore_match)
}

fn team_names(value: &Match) -> Option<[String; 2]> {
    let radiant = normalized_name(Some(&value.radiant.name))?;
    let dire = normalized_name(Some(&value.dire.name))?;
    if radiant == dire {
        return None;
    }
    let mut names = [radiant, dire];
    names.sort();
    Some(names)
}

fn results_compatible(opendota_match: &Match, pandascore_match: &Match) -> bool {
    for opendota_team in [&opendota_match.radiant, &opendota_match.dire] {
        let Some(name) = normalized_name(Some(&opendota_team.name)) else {
            return false;
        };
        let pandascore_team = [&pandascore_match.radiant, &pandascore_match.dire]
            .into_iter()
            .find(|team| normalized_name(Some(&team.name)).as_deref() == Some(name.as_str()));
        let Some(pandascore_team) = pandascore_team else {
            return false;
        };
        if opendota_team.score_known
            && pandascore_team.score_known
            && opendota_team.score != pandascore_team.score
        {
            return false;
        }
    }

    let opendota_winner = winner_name(opendota_match);
    let pandascore_winner = winner_name(pandascore_match);
    match (opendota_winner, pandascore_winner) {
        (Some(left), Some(right)) => left == right,
        _ => true,
    }
}

fn winner_name(value: &Match) -> Option<String> {
    let winner_id = value.winner_team_id?;
    [&value.radiant, &value.dire]
        .into_iter()
        .find(|team| team.team_id == Some(winner_id))
        .and_then(|team| normalized_name(Some(&team.name)))
}

fn supplement_from_schedule(opendota_match: &mut Match, pandascore_match: &Match) {
    if opendota_match.tournament.is_none() {
        opendota_match.tournament = pandascore_match.tournament.clone();
    }
    if opendota_match.started_at.is_none() {
        opendota_match.started_at = pandascore_match.started_at;
    }
    if opendota_match.number_of_games.is_none() {
        opendota_match.number_of_games = pandascore_match.number_of_games;
    }
    for (opendota_team, pandascore_team) in [
        (&mut opendota_match.radiant, &pandascore_match.radiant),
        (&mut opendota_match.dire, &pandascore_match.dire),
    ] {
        if opendota_team.name.trim().is_empty() {
            opendota_team.name = pandascore_team.name.clone();
        }
        if opendota_team.logo_url.is_none() {
            opendota_team.logo_url = pandascore_team.logo_url.clone();
        }
        if !opendota_team.score_known
            && pandascore_team.score_known
            && normalized_name(Some(&opendota_team.name))
                == normalized_name(Some(&pandascore_team.name))
        {
            opendota_team.score = pandascore_team.score;
            opendota_team.score_known = true;
        }
    }
    if opendota_match.radiant_win.is_none() {
        if let Some(winner) = winner_name(pandascore_match) {
            opendota_match.radiant_win = Some(
                normalized_name(Some(&opendota_match.radiant.name)).as_deref() == Some(&winner),
            );
        }
    }
}

fn normalized_name(value: Option<&str>) -> Option<String> {
    let value = value?.trim();
    if value.is_empty() {
        return None;
    }
    let normalized = value
        .chars()
        .flat_map(char::to_lowercase)
        .filter(|character| character.is_alphanumeric())
        .collect::<String>();
    (!normalized.is_empty()).then_some(normalized)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::r#match::Team;
    use chrono::{TimeZone, Utc};

    fn match_record(source: DataSource, id: i64, left: &str, right: &str) -> Match {
        Match {
            id,
            provider: source,
            tournament: Some("ESL One Birmingham".to_owned()),
            started_at: Some(Utc.with_ymd_and_hms(2026, 12, 1, 12, 0, 0).unwrap()),
            radiant: Team {
                name: left.to_owned(),
                team_id: Some(if source == DataSource::OpenDota {
                    11
                } else {
                    901
                }),
                ..Default::default()
            },
            dire: Team {
                name: right.to_owned(),
                team_id: Some(if source == DataSource::OpenDota {
                    22
                } else {
                    902
                }),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    #[test]
    fn matches_across_different_provider_ids_and_retains_both_references() {
        let merged = reconcile_matches(
            vec![match_record(DataSource::OpenDota, 77, "Team A", "Team B")],
            vec![match_record(DataSource::PandaScore, 88, "Team B", "Team A")],
        );
        assert_eq!(merged.len(), 1);
        assert_eq!(merged[0].provider, DataSource::OpenDota);
        assert_eq!(merged[0].id, 77);
        assert!(merged[0].canonical_id.is_some());
        assert_eq!(
            merged[0].schedule_ref,
            Some(ProviderRef {
                source: DataSource::PandaScore,
                id: 88
            })
        );
    }

    #[test]
    fn rejects_duplicate_candidates_and_conflicting_match_facts() {
        let first = match_record(DataSource::OpenDota, 10, "Team A", "Team B");
        let second = match_record(DataSource::OpenDota, 11, "Team A", "Team B");
        let schedule = match_record(DataSource::PandaScore, 10, "Team A", "Team B");
        assert_eq!(
            reconcile_matches(vec![first.clone(), second], vec![schedule.clone()]).len(),
            3
        );

        let mut conflicting = schedule;
        conflicting.tournament = Some("The International".to_owned());
        assert_eq!(reconcile_matches(vec![first], vec![conflicting]).len(), 2);
    }

    #[test]
    fn same_numeric_ids_do_not_match_different_teams_or_tournaments() {
        let opendota = match_record(DataSource::OpenDota, 55, "Team A", "Team B");
        let mut pandascore = match_record(DataSource::PandaScore, 55, "Team C", "Team D");
        assert_eq!(
            reconcile_matches(vec![opendota.clone()], vec![pandascore.clone()]).len(),
            2
        );
        pandascore.radiant.name = "Team A".to_owned();
        pandascore.dire.name = "Team B".to_owned();
        pandascore.tournament = None;
        assert_eq!(reconcile_matches(vec![opendota], vec![pandascore]).len(), 2);
    }

    #[test]
    fn does_not_merge_two_pandascore_candidates_for_one_opendota_match() {
        let opendota = match_record(DataSource::OpenDota, 10, "Team A", "Team B");
        let first = match_record(DataSource::PandaScore, 20, "Team A", "Team B");
        let second = match_record(DataSource::PandaScore, 21, "Team A", "Team B");

        let matches = reconcile_matches(vec![opendota], vec![first, second]);
        assert_eq!(matches.len(), 3);
        assert!(matches.iter().all(|value| value.canonical_id.is_none()));
    }

    #[test]
    fn ambiguous_pandascore_match_blocks_merge_with_its_shared_candidate() {
        let x = match_record(DataSource::OpenDota, 10, "Team A", "Team B");
        let mut y = match_record(DataSource::OpenDota, 11, "Team A", "Team B");
        y.started_at = x
            .started_at
            .map(|time| time + chrono::Duration::minutes(10));
        let a = match_record(DataSource::PandaScore, 20, "Team A", "Team B");
        let mut b = match_record(DataSource::PandaScore, 21, "Team A", "Team B");
        b.started_at = x.started_at.map(|time| time - chrono::Duration::minutes(1));

        let matches = reconcile_matches(vec![x, y], vec![a, b]);
        assert_eq!(matches.len(), 4);
        assert!(matches
            .iter()
            .all(|value| value.canonical_id.is_none() && value.schedule_ref.is_none()));
    }

    #[test]
    fn merges_two_independent_pairs() {
        let matches = reconcile_matches(
            vec![
                match_record(DataSource::OpenDota, 10, "Team A", "Team B"),
                match_record(DataSource::OpenDota, 11, "Team C", "Team D"),
            ],
            vec![
                match_record(DataSource::PandaScore, 21, "Team D", "Team C"),
                match_record(DataSource::PandaScore, 20, "Team B", "Team A"),
            ],
        );

        assert_eq!(matches.len(), 2);
        for (value, (opendota_id, pandascore_id)) in matches.iter().zip([(10, 20), (11, 21)]) {
            assert_eq!(value.provider, DataSource::OpenDota);
            assert_eq!(value.id, opendota_id);
            assert_eq!(
                value.schedule_ref,
                Some(ProviderRef {
                    source: DataSource::PandaScore,
                    id: pandascore_id,
                })
            );
        }
    }

    #[test]
    fn does_not_merge_matches_outside_the_start_time_tolerance() {
        let opendota = match_record(DataSource::OpenDota, 10, "Team A", "Team B");
        let mut pandascore = match_record(DataSource::PandaScore, 20, "Team A", "Team B");
        pandascore.started_at = opendota
            .started_at
            .map(|time| time + chrono::Duration::minutes(11));

        assert_eq!(reconcile_matches(vec![opendota], vec![pandascore]).len(), 2);
    }

    #[test]
    fn does_not_merge_conflicting_results() {
        let mut opendota = match_record(DataSource::OpenDota, 1, "Team A", "Team B");
        opendota.radiant.score = 2;
        opendota.radiant.score_known = true;
        let mut pandascore = match_record(DataSource::PandaScore, 2, "Team A", "Team B");
        pandascore.radiant.score = 1;
        pandascore.radiant.score_known = true;
        assert_eq!(reconcile_matches(vec![opendota], vec![pandascore]).len(), 2);
    }
}

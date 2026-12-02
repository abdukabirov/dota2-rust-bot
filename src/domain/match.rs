use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::{fmt, str::FromStr};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum DataSource {
    #[default]
    #[serde(rename = "opendota")]
    OpenDota,
    #[serde(rename = "pandascore")]
    PandaScore,
}

impl DataSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::OpenDota => "opendota",
            Self::PandaScore => "pandascore",
        }
    }
}

impl fmt::Display for DataSource {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl FromStr for DataSource {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "opendota" => Ok(Self::OpenDota),
            "pandascore" => Ok(Self::PandaScore),
            _ => Err(format!("unknown data source: {value}")),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ProviderRef {
    pub source: DataSource,
    pub id: i64,
}

impl ProviderRef {
    pub fn key(self) -> String {
        format!("{}~{}", self.source, self.id)
    }

    pub fn parse_key(value: &str, legacy_source: DataSource) -> Result<Self, String> {
        if let Some((source, id)) = value.split_once('~') {
            let source = source.parse::<DataSource>()?;
            let id = id
                .parse::<i64>()
                .map_err(|_| "provider ID must be an integer".to_owned())?;
            if id <= 0 {
                return Err("provider ID must be positive".to_owned());
            }
            return Ok(Self { source, id });
        }

        let id = value
            .parse::<i64>()
            .map_err(|_| "provider key must be source~id".to_owned())?;
        if id <= 0 {
            return Err("provider ID must be positive".to_owned());
        }
        Ok(Self {
            source: legacy_source,
            id,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn provider_keys_preserve_source_and_reject_invalid_ids() {
        let value = ProviderRef::parse_key("pandascore~42", DataSource::OpenDota).unwrap();
        assert_eq!(value.source, DataSource::PandaScore);
        assert_eq!(value.id, 42);
        assert_eq!(value.key(), "pandascore~42");

        let legacy = ProviderRef::parse_key("42", DataSource::OpenDota).unwrap();
        assert_eq!(legacy.source, DataSource::OpenDota);
        assert!(ProviderRef::parse_key("pandascore~0", DataSource::OpenDota).is_err());
        assert!(ProviderRef::parse_key("other~42", DataSource::OpenDota).is_err());
    }

    #[test]
    fn provider_json_names_are_stable_and_compact() {
        assert_eq!(
            serde_json::to_string(&DataSource::OpenDota).unwrap(),
            r#""opendota""#
        );
        assert_eq!(
            serde_json::to_string(&DataSource::PandaScore).unwrap(),
            r#""pandascore""#
        );
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Team {
    pub name: String,
    pub score: u16,
    #[serde(default)]
    pub score_known: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub team_id: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub logo_url: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct DraftAction {
    pub hero_id: u32,
    pub hero_name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hero_image_url: Option<String>,
    pub is_pick: bool,
    pub is_radiant: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Match {
    pub id: i64,
    #[serde(default)]
    pub provider: DataSource,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub canonical_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule_ref: Option<ProviderRef>,
    #[serde(default = "default_sides_known")]
    pub sides_known: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub series_id: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event_series_id: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub series_type: Option<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub number_of_games: Option<u8>,
    pub radiant: Team,
    pub dire: Team,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub radiant_win: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub winner_team_id: Option<i64>,
    pub tournament: Option<String>,
    pub started_at: Option<DateTime<Utc>>,
    pub finished: bool,
    pub draft: Vec<DraftAction>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub games: Vec<Game>,
}

fn default_sides_known() -> bool {
    true
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Game {
    pub id: i64,
    pub position: u8,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_at: Option<DateTime<Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub finished: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub winner_team_id: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Tournament {
    pub id: i64,
    #[serde(default)]
    pub provider: DataSource,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub canonical_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule_ref: Option<ProviderRef>,
    pub name: String,
    pub series: String,
}

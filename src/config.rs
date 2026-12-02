use crate::domain::r#match::DataSource;
use anyhow::{Context, Result};
use std::{env, net::SocketAddr, time::Duration};
use url::Url;

#[derive(Clone)]
pub struct Config {
    pub telegram_bot_token: String,
    pub database_url: String,
    pub opendota_base_url: String,
    pub pandascore_base_url: String,
    pub pandascore_api_token: Option<String>,
    pub match_provider: DataSource,
    pub provider_max_concurrent_requests: usize,
    pub http_timeout: Duration,
    pub opendota_live_interval: Duration,
    pub opendota_recent_interval: Duration,
    pub opendota_reference_interval: Duration,
    pub pandascore_running_interval: Duration,
    pub pandascore_incidents_interval: Duration,
    pub pandascore_upcoming_interval: Duration,
    pub pandascore_past_interval: Duration,
    pub pandascore_tournaments_interval: Duration,
    pub pandascore_reference_interval: Duration,
    pub log_filter: String,
    pub web_bind: SocketAddr,
    pub web_app_url: Option<Url>,
}

impl Config {
    pub fn from_env() -> Result<Self> {
        let token = required("TELEGRAM_BOT_TOKEN")?;
        if token.len() < 20 || token == "replace-me" {
            anyhow::bail!("TELEGRAM_BOT_TOKEN is invalid");
        }
        let database_url = required("DATABASE_URL")?;
        if !database_url.starts_with("sqlite://")
            && !database_url.starts_with("postgres://")
            && !database_url.starts_with("postgresql://")
        {
            anyhow::bail!("DATABASE_URL must use sqlite://, postgres://, or postgresql://");
        }
        let opendota_base_url = env::var("OPEN_DOTA_BASE_URL")
            .unwrap_or_else(|_| "https://api.opendota.com/api".to_owned());
        if !opendota_base_url.starts_with("https://") && !opendota_base_url.starts_with("http://") {
            anyhow::bail!("OPEN_DOTA_BASE_URL must be an absolute HTTP URL");
        }
        let pandascore_base_url = env::var("PANDASCORE_BASE_URL")
            .unwrap_or_else(|_| "https://api.pandascore.co".to_owned());
        if !pandascore_base_url.starts_with("https://") {
            anyhow::bail!("PANDASCORE_BASE_URL must use HTTPS");
        }
        let pandascore_api_token = env::var("PANDASCORE_API_TOKEN")
            .ok()
            .filter(|value| !value.trim().is_empty());
        let match_provider = env::var("MATCH_PROVIDER")
            .unwrap_or_else(|_| "opendota".to_owned())
            .parse::<DataSource>()
            .map_err(anyhow::Error::msg)?;
        if match_provider == DataSource::PandaScore && pandascore_api_token.is_none() {
            anyhow::bail!("PANDASCORE_API_TOKEN must be set when MATCH_PROVIDER=pandascore");
        }
        let web_bind = env::var("WEB_BIND")
            .unwrap_or_else(|_| "0.0.0.0:8080".to_owned())
            .parse()
            .context("WEB_BIND must be a valid socket address")?;
        let web_app_url = env::var("WEB_APP_URL")
            .ok()
            .filter(|value| !value.trim().is_empty())
            .map(|value| {
                let url =
                    Url::parse(value.trim()).context("WEB_APP_URL must be a valid absolute URL")?;
                if url.scheme() != "https" || url.host_str().is_none() {
                    anyhow::bail!("WEB_APP_URL must use HTTPS and include a host");
                }
                Ok(url)
            })
            .transpose()?;
        Ok(Self {
            telegram_bot_token: token,
            database_url,
            opendota_base_url,
            pandascore_base_url,
            pandascore_api_token,
            match_provider,
            provider_max_concurrent_requests: positive_usize(
                "PROVIDER_MAX_CONCURRENT_REQUESTS",
                8,
            )?,
            http_timeout: seconds("HTTP_TIMEOUT_SECS", 10)?,
            opendota_live_interval: seconds("OPENDOTA_LIVE_INTERVAL_SECS", 120)?,
            opendota_recent_interval: seconds("OPENDOTA_RECENT_INTERVAL_SECS", 900)?,
            opendota_reference_interval: seconds("OPENDOTA_REFERENCE_INTERVAL_SECS", 86_400)?,
            pandascore_running_interval: seconds("PANDASCORE_RUNNING_INTERVAL_SECS", 60)?,
            pandascore_incidents_interval: seconds("PANDASCORE_INCIDENTS_INTERVAL_SECS", 120)?,
            pandascore_upcoming_interval: seconds("PANDASCORE_UPCOMING_INTERVAL_SECS", 300)?,
            pandascore_past_interval: seconds("PANDASCORE_PAST_INTERVAL_SECS", 600)?,
            pandascore_tournaments_interval: seconds("PANDASCORE_TOURNAMENTS_INTERVAL_SECS", 1800)?,
            pandascore_reference_interval: seconds("PANDASCORE_REFERENCE_INTERVAL_SECS", 86_400)?,
            log_filter: env::var("RUST_LOG").unwrap_or_else(|_| "info".to_owned()),
            web_bind,
            web_app_url,
        })
    }
}

fn positive_usize(name: &str, default: usize) -> Result<usize> {
    let value = env::var(name).unwrap_or_else(|_| default.to_string());
    let parsed = value
        .parse::<usize>()
        .with_context(|| format!("{name} must be a positive integer"))?;
    if parsed == 0 {
        anyhow::bail!("{name} must be greater than zero");
    }
    Ok(parsed)
}

fn required(name: &str) -> Result<String> {
    env::var(name).with_context(|| format!("{name} must be set"))
}

fn seconds(name: &str, default: u64) -> Result<Duration> {
    let value = env::var(name).unwrap_or_else(|_| default.to_string());
    let seconds = value
        .parse()
        .with_context(|| format!("{name} must be an integer"))?;
    if seconds == 0 {
        anyhow::bail!("{name} must be greater than zero");
    }
    Ok(Duration::from_secs(seconds))
}

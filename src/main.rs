mod config;
mod domain;
mod providers;
mod repositories;
mod services;
mod telegram;
mod web;

use anyhow::Result;
use config::Config;
use domain::r#match::DataSource;
use providers::http::{
    ProviderRequestBudget, RequestWindow, OPENDOTA_REQUESTS_PER_30_DAYS,
    OPENDOTA_REQUESTS_PER_MINUTE,
};
use repositories::database::DatabaseRepository;
use services::matches::{run_background_sync, CacheTtls, MatchService, SyncIntervals};
use teloxide::prelude::*;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv().ok();
    let config = Config::from_env()?;
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::new(&config.log_filter))
        .init();
    let repository = DatabaseRepository::connect(&config.database_url).await?;
    repository.migrate().await?;
    let opendota_budget = ProviderRequestBudget::new(
        DataSource::OpenDota,
        repository.clone(),
        vec![
            RequestWindow {
                seconds: 60,
                limit: OPENDOTA_REQUESTS_PER_MINUTE,
            },
            RequestWindow {
                seconds: 30 * 24 * 60 * 60,
                limit: OPENDOTA_REQUESTS_PER_30_DAYS,
            },
        ],
    )?;
    let opendota = providers::opendota::OpenDotaClient::with_budget(
        config.opendota_base_url,
        config.http_timeout,
        config.provider_max_concurrent_requests,
        Some(opendota_budget),
    )?;
    let pandascore = config
        .pandascore_api_token
        .map(|token| {
            let budget = ProviderRequestBudget::new(
                DataSource::PandaScore,
                repository.clone(),
                vec![
                    RequestWindow {
                        seconds: 60,
                        limit: 30,
                    },
                    RequestWindow {
                        seconds: 60 * 60,
                        limit: 800,
                    },
                ],
            )?;
            providers::pandascore::PandaScoreClient::with_budget(
                config.pandascore_base_url.clone(),
                token,
                config.http_timeout,
                config.provider_max_concurrent_requests,
                Some(budget),
            )
        })
        .transpose()?;
    let provider =
        providers::router::ProviderRouter::new(config.match_provider, opendota, pandascore)?;
    let sync_intervals = SyncIntervals {
        opendota_live: config.opendota_live_interval,
        opendota_recent: config.opendota_recent_interval,
        opendota_tournaments: config.opendota_reference_interval,
        opendota_reference: config.opendota_reference_interval,
        pandascore_running: config.pandascore_running_interval,
        pandascore_incidents: config.pandascore_incidents_interval,
        pandascore_upcoming: config.pandascore_upcoming_interval,
        pandascore_past: config.pandascore_past_interval,
        pandascore_tournaments: config.pandascore_tournaments_interval,
        pandascore_reference: config.pandascore_reference_interval,
    };
    let service = MatchService::with_cache_and_sync(
        provider,
        repository.clone(),
        CacheTtls::default(),
        sync_intervals,
    );
    let sync_worker = tokio::spawn(run_background_sync(
        service.clone(),
        repository.clone(),
        sync_intervals,
    ));
    let bot = Bot::new(config.telegram_bot_token.clone());
    let listener = tokio::net::TcpListener::bind(config.web_bind).await?;
    tracing::info!(address = %listener.local_addr()?, "Mini App server listening");
    let web_server = tokio::spawn(web::serve(
        listener,
        service.clone(),
        config.telegram_bot_token.clone(),
    ));
    let bot_result = tokio::select! {
        result = telegram::run(bot, service, repository, config.web_app_url) => result,
        result = web_server => {
            result??;
            anyhow::bail!("Mini App server stopped unexpectedly");
        },
        result = sync_worker => {
            result??;
            anyhow::bail!("provider synchronization worker stopped unexpectedly");
        }
    };
    bot_result
}

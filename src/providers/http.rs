use crate::{domain::r#match::DataSource, repositories::database::DatabaseRepository};
use reqwest::{Client, StatusCode};
use serde::de::DeserializeOwned;
use std::{
    sync::{
        atomic::{AtomicI64, Ordering},
        Arc,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use thiserror::Error;
use tokio::{sync::Semaphore, time::sleep};

const MAX_ATTEMPTS: u32 = 3;
const MAX_RETRY_AFTER: u64 = 900;
pub const OPENDOTA_REQUESTS_PER_MINUTE: i64 = 60;
pub const OPENDOTA_REQUESTS_PER_30_DAYS: i64 = 40_000;

#[derive(Debug, Error)]
pub enum ProviderError {
    #[error("{provider} rejected the API credentials (HTTP 401)")]
    Unauthorized { provider: DataSource },
    #[error("{provider} denied access to this endpoint (HTTP 403)")]
    Forbidden { provider: DataSource },
    #[error("{provider} resource was not found (HTTP 404)")]
    NotFound { provider: DataSource },
    #[error("{provider} rate limit reached (HTTP 429)")]
    RateLimited { provider: DataSource },
    #[error("{provider} returned HTTP {status}")]
    HttpStatus {
        provider: DataSource,
        status: StatusCode,
    },
    #[error("{provider} request failed")]
    Network {
        provider: DataSource,
        #[source]
        error: reqwest::Error,
    },
    #[error("{provider} returned invalid JSON")]
    InvalidJson {
        provider: DataSource,
        #[source]
        error: reqwest::Error,
    },
    #[error("request concurrency limiter is closed")]
    ConcurrencyLimiterClosed,
    #[error("{provider} internal request budget is exhausted")]
    RequestBudgetExhausted { provider: DataSource },
    #[error("{provider} request budget storage failed")]
    RequestBudgetStorage {
        provider: DataSource,
        #[source]
        error: anyhow::Error,
    },
}

impl ProviderError {
    pub fn can_serve_stale(&self) -> bool {
        match self {
            Self::RateLimited { .. }
            | Self::InvalidJson { .. }
            | Self::RequestBudgetExhausted { .. } => true,
            Self::HttpStatus { status, .. } => status.is_server_error(),
            Self::Network { error, .. } => error.is_timeout() || error.is_connect(),
            _ => false,
        }
    }

    fn is_retryable(&self) -> bool {
        self.can_serve_stale()
    }
}

#[derive(Clone, Debug)]
pub struct RequestWindow {
    pub seconds: i64,
    pub limit: i64,
}

#[derive(Clone)]
pub struct ProviderRequestBudget {
    source: DataSource,
    repository: DatabaseRepository,
    windows: Arc<Vec<RequestWindow>>,
}

impl ProviderRequestBudget {
    pub fn new(
        source: DataSource,
        repository: DatabaseRepository,
        windows: Vec<RequestWindow>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            !windows.is_empty(),
            "at least one request budget window is required"
        );
        anyhow::ensure!(
            windows
                .iter()
                .all(|window| window.seconds > 0 && window.limit > 0),
            "request budget windows must have positive durations and limits"
        );
        Ok(Self {
            source,
            repository,
            windows: Arc::new(windows),
        })
    }

    async fn acquire(&self) -> Result<(), ProviderError> {
        let windows = self
            .windows
            .iter()
            .map(|window| (window.seconds, window.limit))
            .collect::<Vec<_>>();
        match self
            .repository
            .claim_provider_request(self.source.as_str(), &windows, now_timestamp)
            .await
        {
            Ok(true) => Ok(()),
            Ok(false) => Err(ProviderError::RequestBudgetExhausted {
                provider: self.source,
            }),
            Err(error) => Err(ProviderError::RequestBudgetStorage {
                provider: self.source,
                error,
            }),
        }
    }

    pub async fn should_pause_background(&self) -> Result<bool, ProviderError> {
        for window in self.windows.iter() {
            let count = self
                .repository
                .provider_request_count(self.source.as_str(), window.seconds, now_timestamp())
                .await
                .map_err(|error| ProviderError::RequestBudgetStorage {
                    provider: self.source,
                    error,
                })?;
            if count.saturating_mul(4) >= window.limit.saturating_mul(3) {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

#[derive(Clone)]
pub struct ApiHttpClient {
    client: Client,
    requests: Arc<Semaphore>,
    budget: Option<ProviderRequestBudget>,
    rate_limit_remaining: Arc<AtomicI64>,
}

impl ApiHttpClient {
    pub fn with_budget(
        timeout: Duration,
        max_concurrent_requests: usize,
        budget: Option<ProviderRequestBudget>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            max_concurrent_requests > 0,
            "max concurrent API requests must be greater than zero"
        );
        Ok(Self {
            client: Client::builder()
                .timeout(timeout)
                .redirect(reqwest::redirect::Policy::none())
                .retry(reqwest::retry::never())
                .build()?,
            requests: Arc::new(Semaphore::new(max_concurrent_requests)),
            budget,
            rate_limit_remaining: Arc::new(AtomicI64::new(-1)),
        })
    }

    pub async fn should_pause_background(&self) -> Result<bool, ProviderError> {
        match &self.budget {
            Some(budget) => budget.should_pause_background().await,
            None => Ok(false),
        }
    }

    pub async fn get_json<T: DeserializeOwned>(
        &self,
        source: DataSource,
        url: &str,
        token: Option<&str>,
    ) -> Result<T, ProviderError> {
        for attempt in 0..MAX_ATTEMPTS {
            let permit = self
                .requests
                .acquire()
                .await
                .map_err(|_| ProviderError::ConcurrencyLimiterClosed)?;
            if let Some(budget) = &self.budget {
                budget.acquire().await?;
            }
            let mut request = self.client.get(url);
            if let Some(token) = token {
                request = request.bearer_auth(token);
            }
            let response = request.send().await;
            drop(permit);

            match response {
                Ok(response) if response.status().is_success() => {
                    self.record_rate_limit_remaining(source, response.headers());
                    return response.json().await.map_err(|error| {
                        tracing::warn!(provider = %source, "external API returned invalid JSON");
                        ProviderError::InvalidJson {
                            provider: source,
                            error,
                        }
                    });
                }
                Ok(response) => {
                    let status = response.status();
                    self.record_rate_limit_remaining(source, response.headers());
                    let retry_after = retry_after_duration(response.headers());
                    let error = match status {
                        StatusCode::UNAUTHORIZED => {
                            ProviderError::Unauthorized { provider: source }
                        }
                        StatusCode::FORBIDDEN => ProviderError::Forbidden { provider: source },
                        StatusCode::NOT_FOUND => ProviderError::NotFound { provider: source },
                        StatusCode::TOO_MANY_REQUESTS => {
                            ProviderError::RateLimited { provider: source }
                        }
                        _ => ProviderError::HttpStatus {
                            provider: source,
                            status,
                        },
                    };
                    if attempt + 1 == MAX_ATTEMPTS || !error.is_retryable() {
                        tracing::warn!(provider = %source, %status, "external API request failed");
                        return Err(error);
                    }
                    if retry_after.is_some_and(|delay| delay > Duration::from_secs(MAX_RETRY_AFTER))
                    {
                        tracing::warn!(
                            provider = %source,
                            "Retry-After exceeds the automatic retry window; returning the rate-limit error"
                        );
                        return Err(error);
                    }
                    let delay = retry_after.unwrap_or_else(|| backoff(attempt));
                    tracing::warn!(
                        provider = %source,
                        %status,
                        retry_in_seconds = delay.as_secs(),
                        "retrying external API request"
                    );
                    sleep(delay).await;
                }
                Err(error) => {
                    let provider_error = ProviderError::Network {
                        provider: source,
                        error,
                    };
                    if attempt + 1 == MAX_ATTEMPTS || !provider_error.is_retryable() {
                        tracing::warn!(provider = %source, "external API network request failed");
                        return Err(provider_error);
                    }
                    let delay = backoff(attempt);
                    tracing::warn!(
                        provider = %source,
                        retry_in_ms = delay.as_millis(),
                        "retrying external API network request"
                    );
                    sleep(delay).await;
                }
            }
        }

        unreachable!("the retry loop always returns a response or error")
    }

    fn record_rate_limit_remaining(
        &self,
        source: DataSource,
        headers: &reqwest::header::HeaderMap,
    ) {
        let Some(remaining) = headers
            .get("X-Rate-Limit-Remaining")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<i64>().ok())
        else {
            return;
        };
        self.rate_limit_remaining
            .store(remaining.max(0), Ordering::Relaxed);
        let current = self.rate_limit_remaining.load(Ordering::Relaxed);
        tracing::debug!(
            provider = %source,
            rate_limit_remaining = current,
            "received provider rate-limit quota"
        );
    }
}

fn backoff(attempt: u32) -> Duration {
    Duration::from_millis(250 * 2_u64.pow(attempt))
}

fn retry_after_duration(headers: &reqwest::header::HeaderMap) -> Option<Duration> {
    let value = headers.get(reqwest::header::RETRY_AFTER)?.to_str().ok()?;
    if let Ok(seconds) = value.parse::<u64>() {
        return Some(Duration::from_secs(seconds));
    }
    let date = chrono::DateTime::parse_from_rfc2822(value).ok()?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH).ok()?;
    let now = chrono::DateTime::from_timestamp(now.as_secs() as i64, 0)?;
    Some(
        date.with_timezone(&chrono::Utc)
            .signed_duration_since(now)
            .to_std()
            .unwrap_or_default(),
    )
}

fn now_timestamp() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    async fn serve_responses(responses: Vec<&'static str>) -> (String, Arc<AtomicI64>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let request_count = Arc::new(AtomicI64::new(0));
        let count = request_count.clone();
        tokio::spawn(async move {
            for response in responses {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = [0_u8; 2048];
                let _ = stream.read(&mut request).await.unwrap();
                count.fetch_add(1, Ordering::SeqCst);
                stream.write_all(response.as_bytes()).await.unwrap();
                stream.shutdown().await.unwrap();
            }
        });
        (format!("http://{address}"), request_count)
    }

    #[test]
    fn only_transient_provider_failures_may_use_stale_cache() {
        assert!(ProviderError::RateLimited {
            provider: DataSource::PandaScore,
        }
        .can_serve_stale());
        assert!(ProviderError::HttpStatus {
            provider: DataSource::OpenDota,
            status: StatusCode::BAD_GATEWAY,
        }
        .can_serve_stale());
        assert!(!ProviderError::Unauthorized {
            provider: DataSource::PandaScore,
        }
        .can_serve_stale());
        assert!(!ProviderError::Forbidden {
            provider: DataSource::PandaScore,
        }
        .can_serve_stale());
        assert!(!ProviderError::NotFound {
            provider: DataSource::PandaScore,
        }
        .can_serve_stale());
    }

    #[test]
    fn parses_retry_after_seconds_and_http_dates() {
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert(reqwest::header::RETRY_AFTER, "12".parse().unwrap());
        assert_eq!(
            retry_after_duration(&headers),
            Some(Duration::from_secs(12))
        );
        headers.insert(reqwest::header::RETRY_AFTER, "120".parse().unwrap());
        assert_eq!(
            retry_after_duration(&headers),
            Some(Duration::from_secs(120))
        );
        headers.insert(reqwest::header::RETRY_AFTER, "invalid".parse().unwrap());
        assert_eq!(retry_after_duration(&headers), None);
    }

    #[tokio::test]
    async fn enforces_both_shared_windows_and_rolls_back_partial_reservations() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("budget.db");
        std::fs::File::create(&path).unwrap();
        let repository = DatabaseRepository::connect(&format!("sqlite://{}", path.display()))
            .await
            .unwrap();
        repository.migrate().await.unwrap();

        assert!(repository
            .claim_provider_request("pandascore", &[(60, 2), (3600, 3)], || 120)
            .await
            .unwrap());
        assert!(repository
            .claim_provider_request("pandascore", &[(60, 2), (3600, 3)], || 121)
            .await
            .unwrap());
        assert!(!repository
            .claim_provider_request("pandascore", &[(60, 2), (3600, 3)], || 122)
            .await
            .unwrap());
        assert_eq!(
            repository
                .provider_request_count("pandascore", 3600, 122)
                .await
                .unwrap(),
            2
        );

        assert!(repository
            .claim_provider_request("pandascore", &[(60, 2), (3600, 3)], || 182)
            .await
            .unwrap());
        assert!(!repository
            .claim_provider_request("pandascore", &[(60, 2), (3600, 3)], || 243)
            .await
            .unwrap());
        assert_eq!(
            repository
                .provider_request_count("pandascore", 3600, 243)
                .await
                .unwrap(),
            3
        );
        assert_eq!(
            repository
                .provider_request_count("pandascore", 60, 243)
                .await
                .unwrap(),
            0
        );
    }

    #[tokio::test]
    async fn opendota_budget_allows_details_above_old_limit_and_caps_at_40000() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("opendota-budget.db");
        std::fs::File::create(&path).unwrap();
        let database_url = format!("sqlite://{}?mode=rwc", path.display());
        let repository = DatabaseRepository::connect(&database_url).await.unwrap();
        repository.migrate().await.unwrap();

        assert_eq!(OPENDOTA_REQUESTS_PER_MINUTE, 60);
        assert_eq!(OPENDOTA_REQUESTS_PER_30_DAYS, 40_000);

        let now = now_timestamp();
        seed_request_count(&database_url, "opendota", 30 * 24 * 60 * 60, now, 25_000).await;

        let (base_url, request_count) = serve_responses(vec![
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 12\r\nConnection: close\r\n\r\n{\"ok\":true} ",
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 12\r\nConnection: close\r\n\r\n{\"ok\":true} ",
        ])
        .await;
        let budget = ProviderRequestBudget::new(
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
        )
        .unwrap();
        let client = ApiHttpClient::with_budget(Duration::from_secs(2), 1, Some(budget)).unwrap();

        let _: serde_json::Value = client
            .get_json(DataSource::OpenDota, &base_url, None)
            .await
            .expect("an on-demand detail request must remain available at 25,000 requests");

        seed_request_count(
            &database_url,
            "opendota",
            30 * 24 * 60 * 60,
            now_timestamp(),
            39_998,
        )
        .await;
        let _: serde_json::Value = client
            .get_json(DataSource::OpenDota, &base_url, None)
            .await
            .expect("the 40,000th request must be allowed");
        assert!(matches!(
            client
                .get_json::<serde_json::Value>(DataSource::OpenDota, &base_url, None)
                .await,
            Err(ProviderError::RequestBudgetExhausted {
                provider: DataSource::OpenDota
            })
        ));
        assert_eq!(request_count.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn opendota_budget_enforces_60_requests_per_minute() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("opendota-minute-budget.db");
        std::fs::File::create(&path).unwrap();
        let database_url = format!("sqlite://{}?mode=rwc", path.display());
        let repository = DatabaseRepository::connect(&database_url).await.unwrap();
        repository.migrate().await.unwrap();
        let now = now_timestamp();
        seed_request_count(&database_url, "opendota", 60, now, 60).await;

        let budget = ProviderRequestBudget::new(
            DataSource::OpenDota,
            repository,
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
        )
        .unwrap();
        assert!(matches!(
            budget.acquire().await,
            Err(ProviderError::RequestBudgetExhausted {
                provider: DataSource::OpenDota
            })
        ));
    }

    async fn seed_request_count(
        database_url: &str,
        provider: &str,
        window_seconds: i64,
        now: i64,
        request_count: i64,
    ) {
        let pool = sqlx::SqlitePool::connect(database_url).await.unwrap();
        let window_start = now.div_euclid(window_seconds) * window_seconds;
        sqlx::query(
            "INSERT INTO provider_request_windows(provider, window_seconds, window_start, request_count) \
             VALUES(?, ?, ?, ?) \
             ON CONFLICT(provider, window_seconds, window_start) DO UPDATE SET \
             request_count = excluded.request_count",
        )
        .bind(provider)
        .bind(window_seconds)
        .bind(window_start)
        .bind(request_count)
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;
    }

    #[tokio::test]
    async fn retries_a_429_after_retry_after_and_tracks_provider_quota_headers() {
        let directory = tempfile::tempdir().unwrap();
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("retry.db").display()
        );
        let repository = DatabaseRepository::connect(&database_url).await.unwrap();
        repository.migrate().await.unwrap();
        let budget = ProviderRequestBudget::new(
            DataSource::PandaScore,
            repository.clone(),
            vec![RequestWindow {
                seconds: 60,
                limit: 2,
            }],
        )
        .unwrap();
        let (base_url, request_count) = serve_responses(vec![
            "HTTP/1.1 429 Too Many Requests\r\nRetry-After: 0\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            "HTTP/1.1 200 OK\r\nX-Rate-Limit-Remaining: 499\r\nContent-Type: application/json\r\nContent-Length: 12\r\nConnection: close\r\n\r\n{\"ok\":true} ",
        ])
        .await;
        let client = ApiHttpClient::with_budget(Duration::from_secs(2), 1, Some(budget)).unwrap();
        let value: serde_json::Value = client
            .get_json(DataSource::PandaScore, &base_url, None)
            .await
            .unwrap();
        assert_eq!(value["ok"], true);
        assert_eq!(request_count.load(Ordering::SeqCst), 2);
        assert_eq!(
            repository
                .provider_request_count("pandascore", 60, now_timestamp())
                .await
                .unwrap(),
            2
        );
        assert_eq!(client.rate_limit_remaining.load(Ordering::Relaxed), 499);
    }

    #[tokio::test]
    async fn sqlite_sliding_windows() {
        let directory = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("sliding.db").display()
        );
        verify_sliding_windows(&url).await;
    }

    #[tokio::test]
    #[ignore = "requires TEST_POSTGRES_URL pointing to a disposable PostgreSQL database"]
    async fn postgres_sliding_windows() {
        verify_sliding_windows(&std::env::var("TEST_POSTGRES_URL").unwrap()).await;
    }

    async fn verify_sliding_windows(url: &str) {
        let repository = DatabaseRepository::connect(url).await.unwrap();
        repository.migrate().await.unwrap();
        let other = DatabaseRepository::connect(url).await.unwrap();
        let run = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        for seconds in [60, 3600, 30 * 24 * 60 * 60] {
            let provider = format!("sliding-test-{run}-{seconds}");
            let windows = [(seconds, 2)];
            let before = seconds - 1;
            let (first, second, third) = tokio::join!(
                repository.claim_provider_request(&provider, &windows, || before),
                other.claim_provider_request(&provider, &windows, || before),
                other.claim_provider_request(&provider, &windows, || before),
            );
            assert_eq!(
                [first, second, third]
                    .into_iter()
                    .filter(|result| *result.as_ref().unwrap())
                    .count(),
                2
            );

            let reopened = DatabaseRepository::connect(url).await.unwrap();
            for now in [before, seconds, before + seconds] {
                assert!(!reopened
                    .claim_provider_request(&provider, &windows, || now)
                    .await
                    .unwrap());
            }
            assert!(reopened
                .claim_provider_request(&provider, &windows, || before + seconds + 1)
                .await
                .unwrap());
            assert_eq!(
                reopened
                    .provider_request_count(&provider, seconds, before + seconds + 1)
                    .await
                    .unwrap(),
                1
            );
        }
    }
}

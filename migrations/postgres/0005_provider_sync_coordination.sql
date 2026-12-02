CREATE TABLE IF NOT EXISTS provider_request_windows (
    provider TEXT NOT NULL,
    window_seconds BIGINT NOT NULL,
    window_start BIGINT NOT NULL,
    request_count BIGINT NOT NULL,
    PRIMARY KEY (provider, window_seconds, window_start)
);

CREATE TABLE IF NOT EXISTS provider_sync_lease (
    lease_name TEXT PRIMARY KEY,
    owner TEXT NOT NULL,
    expires_at BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS provider_request_windows (
    provider TEXT NOT NULL,
    window_seconds INTEGER NOT NULL,
    window_start INTEGER NOT NULL,
    request_count INTEGER NOT NULL,
    PRIMARY KEY (provider, window_seconds, window_start)
);

CREATE TABLE IF NOT EXISTS provider_sync_lease (
    lease_name TEXT PRIMARY KEY,
    owner TEXT NOT NULL,
    expires_at INTEGER NOT NULL
);

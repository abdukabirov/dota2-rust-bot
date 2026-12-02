CREATE TABLE provider_request_buckets (
    provider TEXT NOT NULL,
    requested_at INTEGER NOT NULL,
    request_count INTEGER NOT NULL,
    PRIMARY KEY (provider, requested_at)
);

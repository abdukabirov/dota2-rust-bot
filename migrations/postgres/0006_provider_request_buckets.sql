CREATE TABLE provider_request_buckets (
    provider TEXT NOT NULL,
    requested_at BIGINT NOT NULL,
    request_count BIGINT NOT NULL,
    PRIMARY KEY (provider, requested_at)
);

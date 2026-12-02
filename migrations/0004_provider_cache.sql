CREATE TABLE IF NOT EXISTS provider_cache (
    provider TEXT NOT NULL,
    resource TEXT NOT NULL,
    entity_key TEXT NOT NULL,
    payload TEXT NOT NULL,
    fetched_at INTEGER NOT NULL,
    PRIMARY KEY (provider, resource, entity_key)
);

CREATE TABLE IF NOT EXISTS network_reading (
    event_id VARCHAR(64) PRIMARY KEY,
    device_id VARCHAR(64) NOT NULL,
    latency_ms INTEGER NOT NULL CHECK (latency_ms BETWEEN 0 AND 60000),
    observed_at TIMESTAMPTZ,
    region VARCHAR(2),
    team VARCHAR(40),
    CHECK ((region IS NULL) = (team IS NULL))
);

CREATE TABLE IF NOT EXISTS event_outbox (
    event_id VARCHAR(64) PRIMARY KEY REFERENCES network_reading (event_id),
    payload JSONB NOT NULL,
    available_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);

-- A pre-existing row gets migration time as a lower bound for its age.
ALTER TABLE event_outbox ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ NOT NULL DEFAULT now();
ALTER TABLE event_outbox ADD COLUMN IF NOT EXISTS attempts BIGINT NOT NULL DEFAULT 0;

CREATE INDEX IF NOT EXISTS ready_messages ON event_outbox(available_at, event_id) WHERE published_at IS NULL;
CREATE INDEX IF NOT EXISTS pending_age ON event_outbox(created_at) WHERE published_at IS NULL;

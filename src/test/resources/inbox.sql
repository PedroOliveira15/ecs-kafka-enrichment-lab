-- Owned by the downstream example. The publisher never initializes or writes these tables.
CREATE TABLE reading_inbox (
    event_id VARCHAR(64) PRIMARY KEY,
    payload JSONB NOT NULL
);

CREATE TABLE reading_count (
    device_id VARCHAR(64) PRIMARY KEY,
    total BIGINT NOT NULL CHECK (total > 0)
);

-- Create once in each fresh lab. A second claimant must never replace the evidence.
CREATE TABLE failover_gate (
    singleton INTEGER PRIMARY KEY DEFAULT 1 CHECK (singleton = 1),
    worker TEXT NOT NULL CHECK (worker IN ('worker-a', 'worker-b')),
    event_id TEXT NOT NULL CHECK (event_id = 'fail-0001'),
    attempt INTEGER NOT NULL CHECK (attempt = 1),
    reached_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    ready_at TIMESTAMPTZ,
    killed_at TIMESTAMPTZ,
    CHECK (ready_at IS NULL OR ready_at >= reached_at),
    CHECK (killed_at IS NULL OR (ready_at IS NOT NULL AND killed_at >= ready_at))
);

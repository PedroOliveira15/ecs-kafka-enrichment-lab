-- Only the continuous-traffic lab records a stop request separately from Docker's observed exit.
ALTER TABLE failover_gate
    ADD COLUMN requested_at TIMESTAMPTZ,
    ADD CHECK (requested_at IS NULL OR (ready_at IS NOT NULL AND ready_at <= requested_at)),
    ADD CHECK (killed_at IS NULL OR (requested_at IS NOT NULL AND requested_at <= killed_at));

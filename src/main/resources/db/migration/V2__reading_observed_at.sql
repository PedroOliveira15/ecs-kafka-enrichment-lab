-- Apply to the populated v1 schema before starting the first compatible reader.
-- The strict reader can keep inserting rows without a timestamp after expansion.
BEGIN;
SET LOCAL lock_timeout = '2s';
ALTER TABLE network_reading ADD COLUMN IF NOT EXISTS observed_at TIMESTAMPTZ;
COMMIT;

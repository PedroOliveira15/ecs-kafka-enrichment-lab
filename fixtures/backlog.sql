-- Insert one committed backlog to make batch boundaries deterministic in CI.
-- Row 1 has an expired claim. Row 34 belongs to a live claim and must be skipped.
WITH readings AS (
    INSERT INTO network_reading(event_id, device_id, latency_ms, region, team)
    SELECT 'backlog-' || lpad(i::text, 2, '0'), 'ONT-07', 325, 'MG', 'NOC-SOUTH'
    FROM generate_series(1, 34) i
    RETURNING *
)
INSERT INTO event_outbox(event_id, payload, available_at, attempts, created_at)
SELECT event_id,
       jsonb_build_object('eventId', event_id, 'deviceId', device_id, 'latencyMs', latency_ms,
                          'status', 'DEGRADED', 'region', region, 'team', team),
       CASE WHEN event_id = 'backlog-34' THEN now() + interval '1 hour' ELSE now() - interval '1 second' END,
       CASE WHEN event_id IN ('backlog-01', 'backlog-34') THEN 1 ELSE 0 END,
       now() - interval '5 seconds'
FROM readings;

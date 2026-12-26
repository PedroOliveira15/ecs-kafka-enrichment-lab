-- Disposable Compose database only. A sequence records the failed attempt outside the rollback.
CREATE SEQUENCE rejected_confirmation CACHE 1;

CREATE FUNCTION reject_confirmation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM nextval('rejected_confirmation');
    RAISE EXCEPTION 'Injected publication rollback' USING ERRCODE = 'P7101';
END;
$$;

CREATE TRIGGER reject_confirmation AFTER UPDATE OF published_at ON event_outbox
    FOR EACH ROW WHEN (NEW.event_id = 'evt-recovery' AND NEW.attempts = 1
        AND OLD.published_at IS NULL AND NEW.published_at IS NOT NULL)
    EXECUTE FUNCTION reject_confirmation();

-- Fail *after* the counter write to check that both it and the receipt roll back.
CREATE FUNCTION reject_effect() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Injected effect rollback' USING ERRCODE = 'P7102';
END;
$$;

CREATE TRIGGER reject_effect AFTER INSERT OR UPDATE ON reading_count
    FOR EACH ROW WHEN (NEW.device_id = 'ONT-07')
    EXECUTE FUNCTION reject_effect();

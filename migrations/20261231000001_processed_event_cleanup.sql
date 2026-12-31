-- migrate:up
-- Deletes the rows of processed_event that nobody needs any more, and takes the right to change or delete rows from the service
-- (ECM-65). Both consumers call inbox_cleanup() every hour.
--
-- Inserts of the service queue behind this lock, so it does not wait long. After "lock timeout" run it again.
SET LOCAL lock_timeout = '5s';
CREATE INDEX processed_event_processed_at ON public.processed_event (processed_at);

-- Deletes at most 5,000 rows older than 30 days, and returns how many. 0 means that none is left or that another worker is at it.
-- A row must live longer than Kafka keeps the message, or an event that comes again is handled again. provision.py in infra
-- refuses topics that keep one for 30 days. The caller cannot choose the age: a mistake there would delete rows that are needed.
CREATE FUNCTION public.inbox_cleanup() RETURNS bigint
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    deleted bigint;
BEGIN
    IF NOT pg_try_advisory_xact_lock(x'65636d2d696e626f'::bigint) THEN -- "ecm-inbo"; the lock is separate in each database
        RETURN 0;
    END IF;
    DELETE FROM public.processed_event WHERE event_id IN (
        SELECT event_id FROM public.processed_event WHERE processed_at < now() - interval '30 days' ORDER BY processed_at LIMIT 5000);
    GET DIAGNOSTICS deleted = ROW_COUNT;
    RETURN deleted;
END
$$;

DO $$
DECLARE
    app text := regexp_replace(current_user, '_migrate$', '_app');
BEGIN
    -- Default privileges gave the app role every right on the table.
    EXECUTE format('REVOKE ALL ON public.processed_event FROM PUBLIC, %I', app);
    EXECUTE format('GRANT SELECT, INSERT ON public.processed_event TO %I', app);
    REVOKE ALL ON FUNCTION public.inbox_cleanup() FROM PUBLIC;
    EXECUTE format('GRANT EXECUTE ON FUNCTION public.inbox_cleanup() TO %I', app);
END
$$;

-- migrate:down
-- The rights stay as they are: no version of the consumer needs more.
SET LOCAL lock_timeout = '5s';
DROP FUNCTION public.inbox_cleanup();
DROP INDEX public.processed_event_processed_at;

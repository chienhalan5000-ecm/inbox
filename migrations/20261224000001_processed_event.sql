-- migrate:up
-- The table that makes a consumer skip duplicates, the only definition (ADR 0009, ADR 0026). migrate.sh runs this file as
-- <svc>_migrate. Role names come from current_user.

-- One row for every event this service has handled. It is written in the same transaction as the result of the event, so an
-- event that Kafka delivers twice is skipped the second time.
-- shortcut: nothing deletes old rows yet. They must be kept longer than the topics keep their messages (ADR 0010); the
-- cleanup is ECM-65.
CREATE TABLE public.processed_event (
    event_id     uuid PRIMARY KEY,
    processed_at timestamptz NOT NULL DEFAULT now()
);

DO $$
DECLARE
    svc text := substring(current_user FROM '^(.+)_migrate$');
BEGIN
    IF svc IS NULL THEN
        RAISE EXCEPTION 'this must run as <svc>_migrate, not as %', current_user;
    END IF;
    EXECUTE format('GRANT INSERT ON public.processed_event TO %I', svc || '_app');
    -- dbmate makes its list of applied files before it runs this one, and default privileges let the app role write it.
    EXECUTE format('REVOKE ALL ON public.inbox_migrations FROM PUBLIC, %I', svc || '_app');
END
$$;

-- migrate:down
DROP TABLE public.processed_event;

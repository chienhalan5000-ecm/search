-- migrate:up

-- The app role gets write access to every new table by default. It must not be able to change the migration history.
REVOKE INSERT, UPDATE, DELETE ON schema_migrations FROM search_app;

-- One row for every event this service has handled. It is written in the same transaction as the result of the event,
-- so an event that Kafka delivers twice is skipped the second time (ADR 0009).
-- shortcut: nothing deletes old rows yet. They must be kept longer than the topics keep their messages (ADR 0010);
-- add a cleanup before the first real event stream (ECM-9).
CREATE TABLE processed_event (
    event_id     uuid PRIMARY KEY,
    processed_at timestamptz NOT NULL DEFAULT now()
);

-- migrate:down

DROP TABLE processed_event;
GRANT INSERT, UPDATE, DELETE ON schema_migrations TO search_app;

-- migrate:up

-- The app role gets write access to every new table by default. It must not be able to change the migration history.
-- The table processed_event was made here too, until it moved to the package inbox (ADR 0026).
REVOKE INSERT, UPDATE, DELETE ON schema_migrations FROM search_app;

-- migrate:down

GRANT INSERT, UPDATE, DELETE ON schema_migrations TO search_app;

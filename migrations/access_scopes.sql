ALTER TABLE query_history_streams ADD COLUMN access_scope jsonb;

-- Access to legacy rows cannot be inferred from the current package.
DROP INDEX query_history_key;
CREATE UNIQUE INDEX query_history_key ON query_history_streams
    (instance, operation, variant, contract, md5(args::text), md5(access_scope::text))
    WHERE access_scope IS NOT NULL;

DROP INDEX query_history_due;
CREATE INDEX query_history_due ON query_history_streams (next_at)
    WHERE mode = 'interval' AND access_scope IS NOT NULL;

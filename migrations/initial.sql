CREATE TABLE query_history_streams (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    instance uuid NOT NULL,
    operation text NOT NULL,
    variant text NOT NULL,
    contract bigint NOT NULL,
    args jsonb NOT NULL,
    mode text NOT NULL CHECK (mode IN ('off', 'snapshot', 'update', 'interval')),
    interval_seconds integer,
    next_at timestamptz,
    revision uuid NOT NULL DEFAULT gen_random_uuid(),
    last_hash bytea,
    CHECK (CASE WHEN mode = 'interval' THEN interval_seconds IS NOT NULL AND interval_seconds > 0 AND next_at IS NOT NULL
                ELSE interval_seconds IS NULL AND next_at IS NULL END)
);
-- Large argument objects do not fit in a B-tree key. Compare the full value on every match.
CREATE UNIQUE INDEX query_history_key ON query_history_streams
    (instance, operation, variant, contract, md5(args::text));
CREATE INDEX query_history_due ON query_history_streams (next_at) WHERE mode = 'interval';

CREATE TABLE query_history_samples (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    stream uuid NOT NULL REFERENCES query_history_streams(id),
    captured_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    mode text NOT NULL,
    package_version text NOT NULL,
    result jsonb NOT NULL
);
CREATE INDEX query_history_page ON query_history_samples (stream, id DESC);
CREATE INDEX query_history_range ON query_history_samples (stream, captured_at);

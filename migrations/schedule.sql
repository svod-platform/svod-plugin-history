ALTER TABLE query_history_streams
    ADD COLUMN retention_seconds integer CHECK (retention_seconds BETWEEN 1 AND 315360000),
    ADD COLUMN tracked_since timestamptz NOT NULL DEFAULT statement_timestamp(),
    ADD COLUMN attempts integer NOT NULL DEFAULT 0 CHECK (attempts BETWEEN 0 AND 3),
    ADD COLUMN retry_at timestamptz,
    ADD COLUMN claim_token uuid;

CREATE TABLE query_history_intervals (
    stream uuid NOT NULL REFERENCES query_history_streams(id),
    starts_at timestamptz NOT NULL,
    ends_at timestamptz NOT NULL CHECK (ends_at > starts_at),
    reason text,
    PRIMARY KEY (stream, starts_at)
);
CREATE INDEX query_history_gap_lookup ON query_history_intervals (stream, starts_at)
    WHERE reason IS NOT NULL;
CREATE INDEX query_history_retained_streams ON query_history_streams (id)
    WHERE retention_seconds IS NOT NULL;


CREATE TABLE query_history_expired_blobs (
    stream uuid NOT NULL REFERENCES query_history_streams(id),
    payload uuid NOT NULL,
    retry_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    PRIMARY KEY (stream, payload)
);
CREATE INDEX query_history_expired_due ON query_history_expired_blobs (retry_at);

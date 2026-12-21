ALTER TABLE query_history_samples
    ADD COLUMN payload_blob uuid,
    ALTER COLUMN result DROP NOT NULL,
    ADD CONSTRAINT query_history_sample_payload CHECK ((result IS NULL) <> (payload_blob IS NULL));

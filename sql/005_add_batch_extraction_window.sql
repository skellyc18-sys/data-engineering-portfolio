ALTER TABLE pipeline_batches
    ADD COLUMN window_start TIMESTAMPTZ,
    ADD COLUMN window_end TIMESTAMPTZ;

UPDATE pipeline_batches
SET window_start = TIMESTAMPTZ '2026-12-10 00:00:00+00',
    window_end = TIMESTAMPTZ '2026-12-11 00:00:00+00'
WHERE batch_id = 'batch_2026_12_14_e6309a492253424a8601339090439060';

ALTER TABLE pipeline_batches
    ALTER COLUMN window_start SET NOT NULL,
    ALTER COLUMN window_end SET NOT NULL,
    ADD CONSTRAINT pipeline_batches_valid_window_check
        CHECK (window_start < window_end),
    ADD CONSTRAINT pipeline_batches_unique_extraction
        UNIQUE (window_start, window_end, source_identifier, input_checksum);
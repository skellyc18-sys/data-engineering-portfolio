
CREATE TABLE pipeline_watermarks (

    source_id VARCHAR PRIMARY KEY,
    watermark_date DATE NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    last_run_id VARCHAR NOT NULL
        REFERENCES pipeline_runs(run_id)

);

CREATE TABLE pipeline_checkpoints (

    batch_id VARCHAR PRIMARY KEY
        REFERENCES pipeline_batches(batch_id),
    last_processed_position BIGINT NOT NULL DEFAULT 0 CHECK (last_processed_position >= 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    last_run_id VARCHAR NOT NULL
        REFERENCES pipeline_runs(run_id)

);
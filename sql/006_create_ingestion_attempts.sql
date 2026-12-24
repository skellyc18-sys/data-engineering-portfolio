CREATE TABLE ingestion_attempts (
    attempt_id VARCHAR(100) PRIMARY KEY,
    merchant_id VARCHAR(100) NOT NULL,
    source_identifier VARCHAR(100) NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    status TEXT NOT NULL DEFAULT 'RUNNING'
        CHECK (status IN (
            'RUNNING',
            'FAILED',
            'DUPLICATE',
            'SUCCESS'
        )),
    stage TEXT NOT NULL,
    started_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ,
    batch_id VARCHAR(100)
        REFERENCES pipeline_batches(batch_id),
    run_id VARCHAR(100)
        REFERENCES pipeline_runs(run_id),
    error_type TEXT,
    trigger_type TEXT NOT NULL
        CHECK (trigger_type IN (
            'SCHEDULED',
            'MANUAL',
            'EVENT'
        )),
    triggered_by TEXT NOT NULL,

    CHECK (window_start < window_end),
    CHECK (started_at <= finished_at)
);
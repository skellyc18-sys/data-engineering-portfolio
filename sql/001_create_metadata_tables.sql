
CREATE TABLE pipeline_batches (

    batch_id VARCHAR PRIMARY KEY,
    source_identifier VARCHAR NOT NULL,
    input_checksum CHAR(64) NOT NULL,
    source_arrived_at TIMESTAMPTZ NOT NULL,

    total_records BIGINT NOT NULL
        CHECK (total_records >= 0),

    processed_records BIGINT NOT NULL DEFAULT 0
        CHECK (processed_records >= 0),

    failed_records BIGINT NOT NULL DEFAULT 0
        CHECK (failed_records >= 0),

    input_total_amount NUMERIC(18,2) NOT NULL,
    output_total_amount NUMERIC(18,2),
    input_total_fee NUMERIC(18,2) NOT NULL,
    output_total_fee NUMERIC(18,2),

    batch_status TEXT NOT NULL DEFAULT 'PENDING'
        CHECK (batch_status IN (
            'PENDING',
            'RUNNING',
            'PARTIAL_SUCCESS',
            'SUCCESS',
            'FAILED'
        )),

    delivered_at TIMESTAMPTZ,

    CHECK (processed_records + failed_records <= total_records)

);

CREATE TABLE pipeline_runs (
    run_id VARCHAR PRIMARY KEY,
    batch_id VARCHAR NOT NULL
        REFERENCES pipeline_batches(batch_id),
    status TEXT NOT NULL DEFAULT 'PENDING'
        CHECK (status IN (
            'PENDING',
            'RUNNING',
            'RETRYING',
            'SUCCESS',
            'PARTIAL_SUCCESS',
            'FAILED',
            'SKIPPED'
        )),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    started_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    input_records BIGINT CHECK (input_records >= 0),
    processed_records BIGINT NOT NULL DEFAULT 0 CHECK (processed_records >= 0),
    failed_records BIGINT NOT NULL DEFAULT 0 CHECK (failed_records >= 0),
    input_total_amount NUMERIC(18,2),
    output_total_amount NUMERIC(18,2),
    input_total_fee NUMERIC(18,2),
    output_total_fee NUMERIC(18,2),
    trigger_type TEXT NOT NULL
        CHECK (trigger_type IN (
            'SCHEDULED',
            'MANUAL',
            'EVENT'
        )),
    triggered_by VARCHAR NOT NULL,
    retry_count BIGINT NOT NULL DEFAULT 0 CHECK (retry_count >= 0),
    last_heartbeat_at TIMESTAMPTZ,
    last_progress_at TIMESTAMPTZ,
    force_reprocess BOOLEAN NOT NULL DEFAULT FALSE,
    skip_reason TEXT,

    CHECK (input_records >= processed_records + failed_records),
    CHECK (finished_at >= started_at),
    CHECK (started_at >= created_at)

);

CREATE TABLE pipeline_errors (
    error_id VARCHAR PRIMARY KEY,
    run_id VARCHAR NOT NULL
        REFERENCES pipeline_runs(run_id),
    transaction_id VARCHAR,
    error_type TEXT NOT NULL,
    error_message TEXT NOT NULL,
    error_timestamp TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    pipeline_stage TEXT NOT NULL
        CHECK (pipeline_stage IN (
            'EXTRACT',
            'STORE',
            'VALIDATE',
            'TRANSFORM',
            'LOAD',
            'DELIVER'
        ))

);
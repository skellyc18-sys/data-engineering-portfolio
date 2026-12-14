LOCK TABLE pipeline_batches, pipeline_runs
	IN ACCESS EXCLUSIVE MODE;

DO $$
BEGIN
	IF EXISTS (SELECT 1 FROM pipeline_batches)
		OR EXISTS (SELECT 1 FROM pipeline_runs)
	THEN
		RAISE EXCEPTION 'Migration aborted: existing metadata requires backfill';
	END IF;
END;
$$;

CREATE TABLE financial_batch_metrics (
	batch_id VARCHAR NOT NULL,
	currency CHAR(3) NOT NULL,

	input_total_amount NUMERIC(18,2),
	output_total_amount NUMERIC(18,2),
	input_total_fee NUMERIC(18,2),
	output_total_fee NUMERIC(18,2),

	PRIMARY KEY (batch_id, currency),

	FOREIGN KEY (batch_id)
		REFERENCES pipeline_batches(batch_id)
);

CREATE TABLE financial_run_metrics (
	run_id VARCHAR NOT NULL,
	currency CHAR(3) NOT NULL,

	input_total_amount NUMERIC(18,2),
	output_total_amount NUMERIC(18,2),
	input_total_fee NUMERIC(18,2),
	output_total_fee NUMERIC(18,2),

	PRIMARY KEY (run_id, currency),

	FOREIGN KEY (run_id)
		REFERENCES pipeline_runs(run_id)
);

ALTER TABLE pipeline_batches
	DROP COLUMN input_total_amount,
	DROP COLUMN output_total_amount,
	DROP COLUMN input_total_fee,
	DROP COLUMN output_total_fee;

ALTER TABLE pipeline_runs
	DROP COLUMN input_total_amount,
	DROP COLUMN output_total_amount,
	DROP COLUMN input_total_fee,
	DROP COLUMN output_total_fee;
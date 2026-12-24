from datetime import datetime, date
import psycopg

def register_batch(
        connection: psycopg.Connection,
        batch_id: str,
        source_identifier: str,
        input_checksum: str,
        source_arrived_at: datetime,
        total_records: int,
        window_start: datetime,
        window_end: datetime
) -> None:

    with connection.cursor() as cursor:
        cursor.execute("""
            INSERT INTO pipeline_batches (
            batch_id,
            source_identifier,
            input_checksum,
            source_arrived_at,
            total_records,
            window_start,
            window_end
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s)
        """, (
            batch_id,
            source_identifier,
            input_checksum,
            source_arrived_at,
            total_records,
            window_start,
            window_end
            ))

def register_run(
        connection: psycopg.Connection,
        run_id: str,
        batch_id: str,
        input_records: int,
        trigger_type: str,
        triggered_by: str
) -> None:
    with connection.cursor() as cursor:
        cursor.execute("""
            INSERT INTO pipeline_runs (
                run_id,
                batch_id,
                input_records,
                trigger_type,
                triggered_by
            )
            VALUES (%s, %s, %s, %s, %s)
        """, (
            run_id,
            batch_id,
            input_records,
            trigger_type,
            triggered_by
        ))

def update_run(
        connection: psycopg.Connection,
        run_id: str,
        status: str,
        processed_records: int,
        failed_records: int
) -> None:

    with connection.cursor() as cursor:
        cursor.execute("""
            UPDATE pipeline_runs
            SET
                status = %s,
                processed_records = %s,
                failed_records = %s,
                last_heartbeat_at = clock_timestamp(),
                last_progress_at = clock_timestamp()
            WHERE run_id = %s;
        """, (
            status,
            processed_records,
            failed_records,
            run_id
        ))
        if cursor.rowcount == 0:
            raise ValueError(f"Run not found: {run_id}")

def register_error(
        connection: psycopg.Connection,
        error_id: str,
        run_id: str,
        transaction_id: str | None,
        error_type: str,
        error_message: str,
        pipeline_stage: str
) -> None:

    with connection.cursor() as cursor:
        cursor.execute("""
            INSERT INTO pipeline_errors (
                error_id,
                run_id,
                transaction_id,
                error_type,
                error_message,
                pipeline_stage
            )
            VALUES (%s, %s, %s, %s, %s, %s)
        """, (
            error_id,
            run_id,
            transaction_id,
            error_type,
            error_message,
            pipeline_stage
        ))

def get_checkpoint(
        connection: psycopg.Connection,
        batch_id: str,
) -> int:
    with connection.cursor() as cursor:
        cursor.execute("""
            SELECT last_processed_position
            FROM pipeline_checkpoints
            WHERE batch_id = %s
        """, (batch_id,))

        result = cursor.fetchone()

        return result[0] if result is not None else 0

def update_checkpoint(
        connection: psycopg.Connection,
        batch_id: str,
        last_processed_position: int,
        last_run_id: str
) -> None:

    with connection.cursor() as cursor:
        cursor.execute("""
            INSERT INTO pipeline_checkpoints (
                batch_id,
                last_processed_position,
                last_run_id
            )
            VALUES (%s, %s, %s)
            ON CONFLICT (batch_id)
            DO UPDATE SET
                last_processed_position = EXCLUDED.last_processed_position,
                last_run_id = EXCLUDED.last_run_id,
                updated_at = clock_timestamp()
            WHERE EXCLUDED.last_processed_position >
                pipeline_checkpoints.last_processed_position;
        """, (
            batch_id,
            last_processed_position,
            last_run_id
        ))

def get_watermark(
        connection: psycopg.Connection,
        source_id: str
) -> date | None:

    with connection.cursor() as cursor:
        cursor.execute("""
            SELECT watermark_date
            FROM pipeline_watermarks
            WHERE source_id = %s;
        """, (source_id,))

        result = cursor.fetchone()

        return result[0] if result is not None else None

def update_watermark(
        connection: psycopg.Connection,
        source_id: str,
        watermark_date: date,
        last_run_id: str
) -> None:

    with connection.cursor() as cursor:
        cursor.execute("""
            INSERT INTO pipeline_watermarks (
                source_id,
                watermark_date,
                last_run_id
            )
            VALUES (%s, %s, %s)
            ON CONFLICT (source_id)
            DO UPDATE SET
                watermark_date = EXCLUDED.watermark_date,
                last_run_id = EXCLUDED.last_run_id,
                updated_at = clock_timestamp()
            WHERE EXCLUDED.watermark_date >
                pipeline_watermarks.watermark_date;
        """, (
            source_id,
            watermark_date,
            last_run_id
        ))

def find_existing_batch(
    connection: psycopg.Connection,
    source_identifier: str,
    window_start: datetime,
    window_end: datetime,
    input_checksum: str
) -> str | None:
    with connection.cursor() as cursor:
        cursor.execute("""
            SELECT batch_id
            FROM pipeline_batches
            WHERE source_identifier = %s
                AND window_start = %s
                AND window_end = %s
                AND input_checksum = %s
        """, (
            source_identifier,
            window_start,
            window_end,
            input_checksum
        ))
        result = cursor.fetchone()

        return result[0] if result is not None else None

def register_ingestion_attempt(
    connection: psycopg.Connection,
    attempt_id: str,
    merchant_id: str,
    source_identifier: str,
    window_start: datetime,
    window_end: datetime,
    started_at: datetime,
    trigger_type: str,
    triggered_by: str
) -> None:
    with connection.cursor() as cursor:
        cursor.execute("""
            INSERT INTO ingestion_attempts (
            attempt_id,
            merchant_id,
            source_identifier,
            window_start,
            window_end,
            stage,
            started_at,
            trigger_type,
            triggered_by
            )
            VALUES (%s, %s, %s, %s, %s, 'INITIALIZATION', %s, %s, %s)
        """, (
            attempt_id,
            merchant_id,
            source_identifier,
            window_start,
            window_end,
            started_at,
            trigger_type,
            triggered_by
        ))

def update_ingestion_stage(
    connection: psycopg.Connection,
    attempt_id: str,
    stage: str
) -> None:
    with connection.cursor() as cursor:
        cursor.execute("""
            UPDATE ingestion_attempts
            SET stage = %s
            WHERE attempt_id = %s
                AND status = 'RUNNING'
        """, (
            stage,
            attempt_id
        ))

def finish_ingestion_attempt(
    connection: psycopg.Connection,
    attempt_id: str,
    status: str,
    stage: str,
    finished_at: datetime,
    batch_id: str | None = None,
    run_id: str | None = None,
    error_type: str | None = None
) -> None:
    if status not in ("SUCCESS", "FAILED", "DUPLICATE"):
        raise ValueError(f"Invalid status value: {status}")
    with connection.cursor() as cursor:
        cursor.execute("""
            UPDATE ingestion_attempts
            SET
                status = %s,
                stage = %s,
                finished_at = %s,
                batch_id = %s,
                run_id = %s,
                error_type = %s
            WHERE attempt_id = %s
                AND status = 'RUNNING'
        """, (
            status,
            stage,
            finished_at,
            batch_id,
            run_id,
            error_type,
            attempt_id
        ))

def find_run_for_batch(
    connection: psycopg.Connection,
    batch_id: str
) -> str | None:

    with connection.cursor() as cursor:
        cursor.execute("""
            SELECT run_id
            FROM pipeline_runs
            WHERE batch_id=%s
            ORDER BY created_at, run_id
            LIMIT 1
        """, (batch_id,))

        result = cursor.fetchone()

        return result[0] if result is not None else None

# __tests__
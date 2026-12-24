import logging
from datetime import datetime, timezone
from uuid import uuid4
from decimal import Decimal
import time
from psycopg.errors import SerializationFailure, DeadlockDetected
import json
from pathlib import Path

from src.mercadopago_adapter import (
    get_mercadopago_config,
    fetch_all_orders
)

from src.raw_storage import (
    sanitize_data,
    serialize_data,
    calculate_checksum
)
from src.raw_storage import build_raw_path, write_raw_file, write_manifest
from src.database import get_connection
from src.metadata_manager import (
    register_batch,
    register_run,
    find_existing_batch,
    register_ingestion_attempt,
    update_ingestion_stage,
    finish_ingestion_attempt
)
from src.financial_metadata_manager import register_financial_batch_metrics, register_financial_run_metrics
from src.data_validator import validate_orders

logger = logging.getLogger(__name__)

def register_ingestion_metadata(
        connection,
        batch_id,
        run_id,
        source_id,
        checksum,
        extracted_at,
        total_records,
        begin_date,
        end_date,
        currency_totals,
        trigger_type,
        triggered_by
) -> None:
    register_batch(
        connection=connection,
        batch_id=batch_id,
        source_identifier=str(source_id),
        input_checksum=checksum,
        source_arrived_at=extracted_at,
        total_records=total_records,
        window_start=begin_date,
        window_end=end_date
    )
    for currency, amount in currency_totals.items():
        register_financial_batch_metrics(
            connection=connection,
            batch_id=batch_id,
            currency=currency,
            input_total_amount=amount,
            input_total_fee=None
        )
    register_run(
        connection=connection,
        run_id=run_id,
        batch_id=batch_id,
        input_records=total_records,
        trigger_type=trigger_type,
        triggered_by=triggered_by
    )

    for currency, amount in currency_totals.items():
        register_financial_run_metrics(
            connection=connection,
            run_id=run_id,
            currency=currency,
            input_total_amount=amount,
            input_total_fee=None
        )

def ingest_mercadopago(
    merchant_id: int,
    source_id: int,
    begin_date: datetime,
    end_date: datetime,
    trigger_type: str,
    triggered_by: str
):

    stage = "INITIALIZATION"
    attempt_registered = False
    attempt_id = uuid4().hex

    try:
        stage = "INPUT_VALIDATION"
        trigger_type = trigger_type.upper()
        if trigger_type not in {"SCHEDULED", "MANUAL", "EVENT"}:
            raise ValueError(f"Invalid trigger_type: {trigger_type}")
        started_at = datetime.now(timezone.utc)
        with get_connection() as connection:
            register_ingestion_attempt(
                connection=connection,
                attempt_id=attempt_id,
                merchant_id=str(merchant_id),
                source_identifier=str(source_id),
                window_start=begin_date,
                window_end=end_date,
                started_at=started_at,
                trigger_type=trigger_type,
                triggered_by=triggered_by
            )
        attempt_registered = True

        stage = "EXTRACTION"
        track_ingestion_stage(attempt_id=attempt_id, stage=stage)
        token = get_mercadopago_config()
        data = fetch_all_orders(
            access_token=token["access_token"],
            begin_date=begin_date,
            end_date=end_date,
            page_size=20
        )
        total_records = len(data)
        extracted_at = datetime.now(timezone.utc)
        batch_id = f"batch_{extracted_at.strftime('%Y_%m_%d')}_{uuid4().hex}"

        stage = "RAW_PREPARATION"
        track_ingestion_stage(attempt_id=attempt_id, stage=stage)
        data  = sanitize_data(data=data)
        serialized_data = serialize_data(data=data)
        checksum = calculate_checksum(data=serialized_data)

        stage = "DUPLICATE_CHECK"
        track_ingestion_stage(attempt_id=attempt_id, stage=stage)
        with get_connection() as connection:
            existing_batch_id = find_existing_batch(
                connection=connection,
                source_identifier=str(source_id),
                window_start=begin_date,
                window_end=end_date,
                input_checksum=checksum
            )
        if existing_batch_id is not None:
            finished_at = datetime.now(timezone.utc)
            with get_connection() as connection:
                finish_ingestion_attempt(
                    connection=connection,
                    attempt_id=attempt_id,
                    status="DUPLICATE",
                    stage=stage,
                    finished_at=finished_at,
                    batch_id=existing_batch_id
                )
            metadata_file = {
                "attempt_id": attempt_id,
                "batch_id": existing_batch_id,
                "run_id": None,
                "total_records": total_records,
                "checksum": checksum,
                "raw_path": None,
                "status": "duplicate"
            }
            logger.info(
                "Duplicated ingestion detected - attempt_id: %s, "
                "batch_id: %s already exists",
                attempt_id,
                existing_batch_id
            )
            return metadata_file

        stage = "CREATE_MANIFEST"
        track_ingestion_stage(attempt_id=attempt_id, stage=stage)
        run_id = uuid4().hex
        manifest = {
            "attempt_id": attempt_id,
            "batch_id": batch_id,
            "run_id": run_id,
            "merchant_id": merchant_id,
            "source_id": source_id,
            "extracted_at": extracted_at.isoformat(),
            "window_start": begin_date.isoformat(),
            "window_end": end_date.isoformat(),
            "checksum": checksum,
            "total_records": total_records,
            "trigger_type": trigger_type,
            "triggered_by": triggered_by
        }

        stage = "MANIFEST_STORAGE"
        track_ingestion_stage(attempt_id=attempt_id, stage=stage)
        path = build_raw_path(merchant_id, source_id, batch_id, extracted_at)
        write_manifest(raw_path=path, manifest=manifest)

        stage = "RAW_STORAGE"
        track_ingestion_stage(attempt_id=attempt_id, stage=stage)
        write_raw_file(path=path, data=serialized_data)

        stage = "DATA_VALIDATION"
        track_ingestion_stage(attempt_id=attempt_id, stage=stage)
        validate_orders(data)

        stage = "FINANCIAL_METRICS"
        track_ingestion_stage(attempt_id=attempt_id, stage=stage)
        currency_totals= {}
        for order in data:
            total_amount = Decimal(order["total_amount"])
            currency = order["currency"]
            currency_totals[currency] = currency_totals.get(currency, Decimal(0)) + total_amount

        stage = "METADATA_REGISTRATION"
        track_ingestion_stage(attempt_id=attempt_id, stage=stage)
        max_attempts = 3
        for attempt in range(1, max_attempts + 1):
            try:
                with get_connection() as connection:
                    register_ingestion_metadata(
                        connection=connection,
                        batch_id=batch_id,
                        run_id=run_id,
                        source_id=source_id,
                        checksum=checksum,
                        extracted_at=extracted_at,
                        total_records=total_records,
                        begin_date=begin_date,
                        end_date=end_date,
                        currency_totals=currency_totals,
                        trigger_type=trigger_type,
                        triggered_by=triggered_by
                    )
                    finished_at = datetime.now(timezone.utc)
                    finish_ingestion_attempt(
                        connection=connection,
                        attempt_id=attempt_id,
                        status="SUCCESS",
                        stage="COMPLETED",
                        finished_at=finished_at,
                        batch_id=batch_id,
                        run_id=run_id
                    )
                break
            except (SerializationFailure, DeadlockDetected) as err:
                logger.warning (
                    "Metadata registration failed. attempt_id=%s, "
                    "error type=%s, attempt=%s/%s",
                    attempt_id,
                    type(err).__name__,
                    attempt,
                    max_attempts
                )
                if attempt >= max_attempts:
                    raise
                time.sleep(2**attempt)

        stage = "FINALIZATION"
        ingest_file = {
            "attempt_id": attempt_id,
            "batch_id": batch_id,
            "run_id": run_id,
            "total_records": total_records,
            "checksum": checksum,
            "raw_path": str(path),
            "status": "success"
        }
        logger.info(
            "Ingestion successful: attempt_id=%s, "
            "batch_id=%s, run_id=%s, total_records=%s",
            attempt_id,
            batch_id,
            run_id,
            total_records
        )

        return ingest_file

    except Exception as exc:
        error_type = type(exc).__name__
        logger.error(
            "Ingestion failed: attempt_id=%s, merchant_id=%s, "
            "source_id=%s, stage=%s, error_type=%s",
            attempt_id,
            merchant_id,
            source_id,
            stage,
            error_type
        )
        if attempt_registered:
            finished_at = datetime.now(timezone.utc)
            try:
                with get_connection() as connection:
                    finish_ingestion_attempt(
                        connection=connection,
                        attempt_id=attempt_id,
                        status="FAILED",
                        stage=stage,
                        finished_at=finished_at,
                        error_type=error_type
                    )
            except Exception as metadata_exc:
                logger.error(
                    "Failed to finalize ingestion attempt: "
                    "attempt_id=%s, error_type=%s, "
                    "registration_error=%s",
                    attempt_id, error_type, type(metadata_exc).__name__
                )
        raise

def recover_orphan_batch(raw_path: Path) -> dict:
    manifest_path = raw_path.with_suffix(".manifest")
    content = manifest_path.read_text(encoding="utf-8")
    manifest = json.loads(content)

    content_bytes = raw_path.read_bytes()
    checksum = calculate_checksum(data=content_bytes)

    if manifest["checksum"] != checksum:
        raise ValueError("Orphan batch checksum does not match")

    if manifest["batch_id"] != raw_path.stem:
        raise ValueError("Orphan batch batch_id does not match")

    data = json.loads(content_bytes)
    validate_orders(data=data)

    total_records = len(data)

    if manifest["total_records"] != total_records:
        raise ValueError("Number of orders of orphan batch does not match")

    extracted_at = datetime.fromisoformat(manifest["extracted_at"])
    begin_date = datetime.fromisoformat(manifest["window_start"])
    end_date = datetime.fromisoformat(manifest["window_end"])

    for date in [extracted_at, begin_date, end_date]:
        if date.tzinfo is None or date.utcoffset() is None:
            raise ValueError("Datetime must contain timezone information")

    if begin_date >= end_date:
        raise ValueError("invalid dates")

    if f"source_id={manifest['source_id']}" != raw_path.parent.parent.name:
        raise ValueError("Orphan batch source_id does not match")

    if f"merchant_id={manifest['merchant_id']}" != raw_path.parent.parent.parent.name:
        raise ValueError("Orphan batch merchant_id does not match")

    currency_totals = {}

    for order in data:
        total_amount = Decimal(order["total_amount"])
        currency = order["currency"]
        currency_totals[currency] = currency_totals.get(currency, Decimal(0)) + total_amount

    with get_connection() as connection:
        existing_batch_id = find_existing_batch(
            connection=connection,
            source_identifier=str(manifest["source_id"]),
            window_start=begin_date,
            window_end=end_date,
            input_checksum=checksum
        )

        if existing_batch_id is not None:
            status = (
                "already_registered"
                if existing_batch_id == manifest["batch_id"]
                else "duplicate"
            )
            logger.info(
                "Recovery skipped: "
                "batch_id=%s, existing_batch_id=%s, "
                "status=%s",
                manifest["batch_id"],
                existing_batch_id,
                status
            )
            return {
                "attempt_id": manifest["attempt_id"],
                "batch_id": existing_batch_id,
                "run_id": None,
                "total_records": total_records,
                "checksum": checksum,
                "raw_path": str(raw_path),
                "status": status
            }

        register_ingestion_metadata(
            connection=connection,
            batch_id=manifest["batch_id"],
            run_id=manifest["run_id"],
            source_id=manifest["source_id"],
            checksum=checksum,
            extracted_at=extracted_at,
            total_records=total_records,
            begin_date=begin_date,
            end_date=end_date,
            currency_totals=currency_totals,
            trigger_type=manifest["trigger_type"],
            triggered_by=manifest["triggered_by"]
        )
    logger.info(
        "Orphan batch recovered: "
        "batch_id=%s, run_id=%s",
        manifest["batch_id"],
        manifest["run_id"]
    )
    return {
        "attempt_id": manifest["attempt_id"],
        "batch_id": manifest["batch_id"],
        "run_id": manifest["run_id"],
        "total_records": total_records,
        "checksum": checksum,
        "raw_path": str(raw_path),
        "status": "recovered"
    }

def track_ingestion_stage(attempt_id: str, stage: str) -> None:
    with get_connection() as connection:
        update_ingestion_stage(
            connection=connection,
            attempt_id=attempt_id,
            stage=stage
        )

if __name__ == "__main__":

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s"
    )

    result = ingest_mercadopago(
        merchant_id=1,
        source_id=101,
        begin_date=datetime(2026, 12, 10, tzinfo=timezone.utc),
        end_date=datetime(2026, 12, 11, tzinfo=timezone.utc),
        trigger_type="manual",
        triggered_by="operator"
    )

    print(result)
import logging
from datetime import datetime, timezone
from uuid import uuid4
from decimal import Decimal

from src.mercadopago_adapter import (
    get_mercadopago_config,
    fetch_all_orders
)

from src.raw_storage import (
    sanitize_data,
    serialize_data,
    calculate_checksum
)
from src.raw_storage import build_raw_path, write_raw_file
from src.database import get_connection
from src.metadata_manager import register_batch, register_run, find_existing_batch
from src.financial_metadata_manager import register_financial_batch_metrics, register_financial_run_metrics
from src.data_validator import validate_orders

logger = logging.getLogger(__name__)

def ingest_mercadopago(
    merchant_id: int,
    source_id: int,
    begin_date: datetime,
    end_date: datetime,
    trigger_type: str,
    triggered_by: str
):
    attempt_id = uuid4().hex

    stage = "INITIALIZATION"

    try:
        stage = "INPUT_VALIDATION"
        trigger_type = trigger_type.upper()

        if trigger_type not in {"SCHEDULED", "MANUAL", "EVENT"}:
            raise ValueError(f"Invalid trigger_type: {trigger_type}")

        stage = "EXTRACTION"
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
        data  = sanitize_data(data=data)
        serialized_data = serialize_data(data=data)
        checksum = calculate_checksum(data=serialized_data)

        stage = "DUPLICATE_CHECK"
        with get_connection() as connection:
            existing_batch_id = find_existing_batch(
                connection=connection,
                source_identifier=str(source_id),
                window_start=begin_date,
                window_end=end_date,
                input_checksum=checksum
            )
        if existing_batch_id is not None:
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

        stage = "RAW_STORAGE"
        path = build_raw_path(merchant_id, source_id, batch_id, extracted_at)
        write_raw_file(path=path, data=serialized_data)

        stage = "DATA_VALIDATION"
        validate_orders(data)

        stage = "FINANCIAL_METRICS"
        currency_totals= {}
        for order in data:
            total_amount = Decimal(order["total_amount"])
            currency = order["currency"]
            currency_totals[currency] = currency_totals.get(currency, Decimal(0)) + total_amount

        stage = "METADATA_REGISTRATION"
        run_id = uuid4().hex
        with get_connection() as connection:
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
        logger.error(
            "Ingestion failed: attempt_id=%s, merchant_id=%s, "
            "source_id=%s, stage=%s, error_type=%s",
            attempt_id,
            merchant_id,
            source_id,
            stage,
            type(exc).__name__
        )
        raise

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
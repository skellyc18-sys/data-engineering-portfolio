from datetime import datetime, date, time, timedelta, timezone

from src.database import get_connection
from src.ingestion import ingest_mercadopago
from src.metadata_manager import (
    update_watermark,
    find_run_for_batch
)


def run_daily_ingestion(
    merchant_id: int,
    source_id: int,
    window_end_date: date | None = None,
    triggered_by: str = "scheduler"
) -> dict:

    current_date = datetime.now(timezone.utc).date()

    if window_end_date is None:
        window_end_date = current_date

    if window_end_date > current_date:
        raise ValueError("Extraction window cannot be in the future")

    end_date = datetime.combine(
        window_end_date,
        time.min,
        tzinfo=timezone.utc
    )

    begin_date = end_date - timedelta(days=1)

    result = ingest_mercadopago(
        merchant_id=merchant_id,
        source_id=source_id,
        begin_date=begin_date,
        end_date=end_date,
        trigger_type="SCHEDULED",
        triggered_by=triggered_by
    )

    with get_connection() as connection:

        if result["status"] == "success":
            run_id = result["run_id"]

        elif result["status"] == "duplicate":
            run_id = find_run_for_batch(
                connection=connection,
                batch_id=result["batch_id"]
            )

        else:
            raise ValueError("Unexpected ingestion status")

        if run_id is None:
            raise RuntimeError("No registered run found for batch")

        update_watermark(
            connection=connection,
            source_id=str(source_id),
            watermark_date=window_end_date,
            last_run_id=run_id
        )

    return result
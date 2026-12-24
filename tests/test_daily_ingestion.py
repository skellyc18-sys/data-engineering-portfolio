import unittest
from datetime import datetime, date, timezone
from unittest.mock import patch, MagicMock

from src.daily_ingestion import run_daily_ingestion


class TestDailyIngestion(unittest.TestCase):

    def setUp(self):
        self.connection = MagicMock()

        self.params = {
            "merchant_id": 1,
            "source_id": 101,
            "window_end_date": date(2026, 12, 12)
        }

        self.result = {
            "attempt_id": "attempt_001",
            "batch_id": "batch_001",
            "run_id": "run_001",
            "total_records": 1,
            "checksum": "a" * 64,
            "raw_path": "data/raw/batch_001.json",
            "status": "success"
        }

        self.mock_datetime = self.start_mock(
            "datetime",
            wraps=datetime
        )

        self.mock_datetime.now.return_value = datetime(
            2026, 12, 22, 3, 0, tzinfo=timezone.utc
        )

        self.mock_ingest = self.start_mock(
            "ingest_mercadopago",
            return_value=self.result
        )

        self.mock_connection = self.start_mock("get_connection")

        self.mock_connection.return_value.__enter__.return_value = (
            self.connection
        )

        self.mock_connection.return_value.__exit__.return_value = False

        self.mock_watermark = self.start_mock("update_watermark")

        self.mock_find_run = self.start_mock(
            "find_run_for_batch",
            return_value=None
        )

    def start_mock(self, name, **kwargs):
        patcher = patch(f"src.daily_ingestion.{name}", **kwargs)
        self.addCleanup(patcher.stop)
        return patcher.start()

    def test_01_explicit_extraction_window(self):
        result = run_daily_ingestion(**self.params)

        self.mock_ingest.assert_called_once_with(
            merchant_id=1,
            source_id=101,
            begin_date=datetime(
                2026, 12, 11, tzinfo=timezone.utc
            ),
            end_date=datetime(
                2026, 12, 12, tzinfo=timezone.utc
            ),
            trigger_type="SCHEDULED",
            triggered_by="scheduler"
        )

        self.mock_watermark.assert_called_once_with(
            connection=self.connection,
            source_id="101",
            watermark_date=date(2026, 12, 12),
            last_run_id="run_001"
        )

        self.mock_find_run.assert_not_called()
        self.assertEqual(result, self.result)

    def test_02_default_extraction_window(self):
        del self.params["window_end_date"]

        run_daily_ingestion(**self.params)

        self.mock_ingest.assert_called_once()
        ingest_args = self.mock_ingest.call_args.kwargs

        self.assertEqual(
            ingest_args["begin_date"],
            datetime(2026, 12, 21, tzinfo=timezone.utc)
        )

        self.assertEqual(
            ingest_args["end_date"],
            datetime(2026, 12, 22, tzinfo=timezone.utc)
        )

        self.mock_watermark.assert_called_once()

        self.assertEqual(
            self.mock_watermark.call_args.kwargs["watermark_date"],
            date(2026, 12, 22)
        )

    def test_03_empty_extraction(self):
        self.result["total_records"] = 0

        result = run_daily_ingestion(**self.params)

        self.assertEqual(result["status"], "success")
        self.assertEqual(result["total_records"], 0)

        self.mock_watermark.assert_called_once()

    def test_04_duplicate_ingestion(self):
        self.result["status"] = "duplicate"
        self.result["run_id"] = None
        self.result["raw_path"] = None

        self.mock_find_run.return_value = "existing_run_001"

        result = run_daily_ingestion(**self.params)

        self.mock_find_run.assert_called_once_with(
            connection=self.connection,
            batch_id="batch_001"
        )

        self.mock_watermark.assert_called_once_with(
            connection=self.connection,
            source_id="101",
            watermark_date=date(2026, 12, 12),
            last_run_id="existing_run_001"
        )

        self.assertEqual(result["status"], "duplicate")
        self.assertIsNone(result["run_id"])

    def test_05_ingestion_failure(self):
        self.mock_ingest.side_effect = RuntimeError(
            "Extraction failed"
        )

        with self.assertRaises(RuntimeError):
            run_daily_ingestion(**self.params)

        self.mock_connection.assert_not_called()
        self.mock_watermark.assert_not_called()
        self.mock_find_run.assert_not_called()

    def test_06_missing_run_id(self):
        self.result["status"] = "duplicate"
        self.result["run_id"] = None

        with self.assertRaises(RuntimeError):
            run_daily_ingestion(**self.params)

        self.mock_find_run.assert_called_once()
        self.mock_watermark.assert_not_called()

    def test_07_future_extraction_window(self):
        self.params["window_end_date"] = date(2026, 12, 23)

        with self.assertRaises(ValueError):
            run_daily_ingestion(**self.params)

        self.mock_ingest.assert_not_called()
        self.mock_connection.assert_not_called()
        self.mock_watermark.assert_not_called()

    def test_08_unexpected_ingestion_status(self):
        self.result["status"] = "unknown"

        with self.assertRaises(ValueError):
            run_daily_ingestion(**self.params)

        self.mock_watermark.assert_not_called()

    def test_09_watermark_failure_and_recovery(self):
        duplicate_result = {
            **self.result,
            "attempt_id": "attempt_002",
            "status": "duplicate",
            "run_id": None,
            "raw_path": None
        }

        self.mock_ingest.side_effect = [
            self.result,
            duplicate_result
        ]

        self.mock_watermark.side_effect = [
            RuntimeError("Watermark update failed"),
            None
        ]

        self.mock_find_run.return_value = "run_001"

        with self.assertRaises(RuntimeError):
            run_daily_ingestion(**self.params)

        result = run_daily_ingestion(**self.params)

        self.assertEqual(result["status"], "duplicate")
        self.assertEqual(self.mock_ingest.call_count, 2)
        self.assertEqual(self.mock_watermark.call_count, 2)

        self.mock_find_run.assert_called_once()

        self.assertEqual(
            self.mock_watermark.call_args.kwargs["last_run_id"],
            "run_001"
        )


if __name__ == "__main__":
    unittest.main()
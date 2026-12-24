import unittest
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch, MagicMock, call
from psycopg.errors import (
    SerializationFailure,
    DeadlockDetected,
    CheckViolation
)
import json

from src.ingestion import ingest_mercadopago
from src.raw_storage import (
    build_raw_path,
    calculate_checksum,
    write_raw_file
)

class TestIngestion(unittest.TestCase):

    def setUp(self):
        temp_dir = TemporaryDirectory()
        self.addCleanup(temp_dir.cleanup)
        self.base_path = Path(temp_dir.name)

        self.params = {
            "merchant_id": 1,
            "source_id": 101,
            "begin_date": datetime(
                2026, 12, 10, tzinfo=timezone.utc
            ),
            "end_date": datetime(
                2026, 12, 11, tzinfo=timezone.utc
            ),
            "trigger_type": "MANUAL",
            "triggered_by": "test"
        }

        self.orders = [
            {
                "id": "ORD001",
                "total_amount": "1000.00",
                "currency": "MXN",
                "token": "sensitive_test_token"
            }
        ]

        self.connection = MagicMock()

        self.start_mock(
            "get_mercadopago_config",
            return_value={"access_token": "test_token"}
        )

        self.mock_fetch = self.start_mock(
            "fetch_all_orders",
            return_value=self.orders
        )

        self.start_mock(
            "build_raw_path",
            side_effect=self.build_test_path
        )

        self.mock_connection = self.start_mock(
            "get_connection"
        )

        self.mock_connection.return_value.__enter__.return_value = (
            self.connection
        )

        self.mock_connection.return_value.__exit__.return_value = False

        self.mock_find_batch = self.start_mock(
            "find_existing_batch",
            return_value=None
        )

        self.mock_register_attempt = self.start_mock("register_ingestion_attempt")

        self.mock_update_stage = self.start_mock("update_ingestion_stage")

        self.mock_finish_attempt = self.start_mock("finish_ingestion_attempt")

        self.mock_sleep = self.start_mock("time.sleep")

        self.mock_write = self.start_mock(
            "write_raw_file",
            wraps=write_raw_file
        )

        self.mock_batch = self.start_mock("register_batch")
        self.mock_run = self.start_mock("register_run")

        self.mock_batch_metrics = self.start_mock(
            "register_financial_batch_metrics"
        )

        self.mock_run_metrics = self.start_mock(
            "register_financial_run_metrics"
        )

    def start_mock(self, name, **kwargs):
        patcher = patch(f"src.ingestion.{name}", **kwargs)
        self.addCleanup(patcher.stop)
        return patcher.start()

    def build_test_path(
        self, merchant_id, source_id, batch_id, extracted_at
    ):
        return build_raw_path(
            merchant_id=merchant_id,
            source_id=source_id,
            batch_id=batch_id,
            extracted_at=extracted_at,
            base_path=self.base_path
        )

    def assert_attempt_finished(self, status, stage, error_type=None):
        self.mock_register_attempt.assert_called_once()
        self.mock_finish_attempt.assert_called_once()

        finish_args = self.mock_finish_attempt.call_args.kwargs

        self.assertEqual(finish_args["status"], status)
        self.assertEqual(finish_args["stage"], stage)
        self.assertEqual(finish_args.get("error_type"), error_type)

        if status == "FAILED":
            self.assertIsNone(finish_args.get("batch_id"))
            self.assertIsNone(finish_args.get("run_id"))

    def assert_metadata_attempts(self, expected_attempts):
        self.mock_fetch.assert_called_once()
        self.mock_write.assert_called_once()
        self.mock_find_batch.assert_called_once()

        self.mock_register_attempt.assert_called_once()

        expected_stages = [
            "EXTRACTION",
            "RAW_PREPARATION",
            "DUPLICATE_CHECK",
            "CREATE_MANIFEST",
            "MANIFEST_STORAGE",
            "RAW_STORAGE",
            "DATA_VALIDATION",
            "FINANCIAL_METRICS",
            "METADATA_REGISTRATION"
        ]

        actual_stages = [
            c.kwargs["stage"]
            for c in self.mock_update_stage.call_args_list
        ]

        self.assertEqual(actual_stages, expected_stages)

        self.assertEqual(
            self.mock_batch.call_count,
            expected_attempts
        )

        self.assertEqual(
            self.mock_run.call_count,
            expected_attempts
        )

        batch_ids = {
            c.kwargs["batch_id"]
            for c in self.mock_batch.call_args_list
        }

        run_ids = {
            c.kwargs["run_id"]
            for c in self.mock_run.call_args_list
        }

        self.assertEqual(len(batch_ids), 1)
        self.assertEqual(len(run_ids), 1)

        self.assertEqual(
            len(list(self.base_path.rglob("*.json"))),
            1
        )

    def test_01_successful_ingestion(self):
        result = ingest_mercadopago(**self.params)

        self.assertEqual(result["status"], "success")
        self.assertEqual(result["total_records"], 1)

        path = Path(result["raw_path"])

        self.assertTrue(path.exists())
        self.assertNotIn(b"sensitive_test_token", path.read_bytes())

        self.assertEqual(
            calculate_checksum(path.read_bytes()),
            result["checksum"]
        )

        self.mock_batch.assert_called_once_with(
            connection=self.connection,
            batch_id=result["batch_id"],
            source_identifier="101",
            input_checksum=result["checksum"],
            source_arrived_at=self.mock_batch.call_args.kwargs[
                "source_arrived_at"
            ],
            total_records=1,
            window_start=self.params["begin_date"],
            window_end=self.params["end_date"]
        )

        self.mock_run.assert_called_once_with(
            connection=self.connection,
            run_id=result["run_id"],
            batch_id=result["batch_id"],
            input_records=1,
            trigger_type="MANUAL",
            triggered_by="test"
        )

        self.mock_batch_metrics.assert_called_once_with(
            connection=self.connection,
            batch_id=result["batch_id"],
            currency="MXN",
            input_total_amount=Decimal("1000.00"),
            input_total_fee=None
        )

        self.mock_run_metrics.assert_called_once_with(
            connection=self.connection,
            run_id=result["run_id"],
            currency="MXN",
            input_total_amount=Decimal("1000.00"),
            input_total_fee=None
        )

    def test_02_empty_extraction(self):
        self.mock_fetch.return_value = []

        result = ingest_mercadopago(**self.params)

        self.assertEqual(result["status"], "success")
        self.assertEqual(result["total_records"], 0)

        path = Path(result["raw_path"])
        self.assertEqual(path.read_bytes(), b"[]")

        self.mock_batch.assert_called_once()
        self.mock_run.assert_called_once()

        self.mock_batch_metrics.assert_not_called()
        self.mock_run_metrics.assert_not_called()

    def test_03_multiple_currencies(self):
        self.mock_fetch.return_value = [
            {
                "id": "ORD001",
                "total_amount": "1000.00",
                "currency": "MXN"
            },
            {
                "id": "ORD002",
                "total_amount": "500.00",
                "currency": "MXN"
            },
            {
                "id": "ORD003",
                "total_amount": "200.00",
                "currency": "USD"
            }
        ]

        result = ingest_mercadopago(**self.params)

        self.assertEqual(result["total_records"], 3)

        expected = {
            "MXN": Decimal("1500.00"),
            "USD": Decimal("200.00")
        }

        for mock_metrics in [
            self.mock_batch_metrics,
            self.mock_run_metrics
        ]:
            self.assertEqual(mock_metrics.call_count, 2)

            actual = {
                call.kwargs["currency"]:
                call.kwargs["input_total_amount"]
                for call in mock_metrics.call_args_list
            }

            self.assertEqual(actual, expected)

        self.mock_run.assert_called_once()

    def test_04_invalid_trigger_type(self):
        self.params["trigger_type"] = "INVALID"

        with self.assertRaises(ValueError):
            ingest_mercadopago(**self.params)

        self.mock_fetch.assert_not_called()
        self.mock_connection.assert_not_called()

        self.assertEqual(
            list(self.base_path.rglob("*.json")), []
        )

    def test_05_extraction_failure(self):
        self.mock_fetch.side_effect = RuntimeError(
            "API extraction failed"
        )

        with self.assertRaises(RuntimeError):
            ingest_mercadopago(**self.params)

        self.mock_register_attempt.assert_called_once()

        self.mock_update_stage.assert_called_once()
        self.assertEqual(
            self.mock_update_stage.call_args.kwargs["stage"],
            "EXTRACTION"
        )

        self.mock_finish_attempt.assert_called_once()
        outputs = self.mock_finish_attempt.call_args.kwargs

        self.assertEqual(outputs["status"],"FAILED")
        self.assertEqual(outputs["error_type"],"RuntimeError")

        self.mock_find_batch.assert_not_called()

        self.assertEqual(
            list(self.base_path.rglob("*.json")), []
        )

    def test_06_raw_storage_failure(self):
        with patch(
            "src.ingestion.write_raw_file",
            side_effect=OSError("Raw storage failed")
        ):
            with self.assertRaises(OSError):
                ingest_mercadopago(**self.params)

        self.assert_attempt_finished(
            status="FAILED",
            stage="RAW_STORAGE",
            error_type="OSError"
        )

        self.mock_find_batch.assert_called_once()

        self.mock_batch.assert_not_called()
        self.mock_run.assert_not_called()
        self.mock_batch_metrics.assert_not_called()
        self.mock_run_metrics.assert_not_called()

        self.assertEqual(
            list(self.base_path.rglob("*.json")), []
        )

    def test_07_metadata_failure(self):
        self.mock_run.side_effect = RuntimeError(
            "Metadata registration failed"
        )

        with self.assertRaises(RuntimeError):
            ingest_mercadopago(**self.params)

        raw_files = list(
            self.base_path.rglob("*.json")
        )

        self.assertEqual(len(raw_files), 1)
        self.assertTrue(
            raw_files[0].with_suffix(".manifest").exists()
        )

        self.mock_batch.assert_called_once()
        self.mock_run.assert_called_once()
        self.mock_run_metrics.assert_not_called()

        self.assert_attempt_finished(
            status="FAILED",
            stage="METADATA_REGISTRATION",
            error_type="RuntimeError"
        )

        exit_calls = (
            self.mock_connection.return_value
            .__exit__.call_args_list
        )

        self.assertIs(exit_calls[-2].args[0], RuntimeError)
        self.assertIsNone(exit_calls[-1].args[0])

    def test_08_data_validation_failure(self):
        self.mock_fetch.return_value = [
            {
                "id": "ORD001",
                "currency": "INVALID",
                "total_amount": "1000.00"
            }
        ]

        with self.assertRaises(ValueError):
            ingest_mercadopago(**self.params)

        self.assert_attempt_finished(
            status="FAILED",
            stage="DATA_VALIDATION",
            error_type="ValueError"
        )
        self.mock_find_batch.assert_called_once()

        self.mock_batch.assert_not_called()
        self.mock_run.assert_not_called()
        self.mock_batch_metrics.assert_not_called()
        self.mock_run_metrics.assert_not_called()

        raw_files = list(self.base_path.rglob("*.json"))
        self.assertEqual(len(raw_files), 1)

    def test_09_secure_logging(self):
        secret = "sensitive_test_credential"

        self.mock_fetch.side_effect = RuntimeError(secret)

        with self.assertLogs("src.ingestion", level="ERROR") as logs:
            with self.assertRaises(RuntimeError):
                ingest_mercadopago(**self.params)

        log_output = "\n".join(logs.output)

        self.assertIn("stage=EXTRACTION", log_output)
        self.assertIn("error_type=RuntimeError", log_output)
        self.assertIn("attempt_id=", log_output)
        self.assertIn("merchant_id=1", log_output)
        self.assertIn("source_id=101", log_output)
        self.assertNotIn(secret, log_output)

    def test_10_duplicate_ingestion(self):
        existing_batch_id = "batch_existing_001"

        self.mock_find_batch.return_value = existing_batch_id

        with patch("src.ingestion.write_raw_file") as mock_write:
            result = ingest_mercadopago(**self.params)

            mock_write.assert_not_called()

        self.assertEqual(result["status"], "duplicate")
        self.assertEqual(result["batch_id"], existing_batch_id)
        self.assertEqual(result["total_records"], 1)

        self.assertIsNone(result["run_id"])
        self.assertIsNone(result["raw_path"])

        self.mock_find_batch.assert_called_once_with(
            connection=self.connection,
            source_identifier="101",
            window_start=self.params["begin_date"],
            window_end=self.params["end_date"],
            input_checksum=result["checksum"]
        )

        self.assert_attempt_finished(
            status="DUPLICATE",
            stage="DUPLICATE_CHECK"
        )

        finish_args = self.mock_finish_attempt.call_args.kwargs

        self.assertEqual(finish_args["batch_id"], existing_batch_id)
        self.assertIsNone(finish_args.get("run_id"))

        self.mock_batch.assert_not_called()
        self.mock_run.assert_not_called()
        self.mock_batch_metrics.assert_not_called()
        self.mock_run_metrics.assert_not_called()

        self.assertEqual(
            list(self.base_path.rglob("*.json")), []
        )

    def test_11_serialization_failure_recovery(self):
        self.mock_run.side_effect = [
            SerializationFailure("Transaction conflict"),
            None
        ]

        result = ingest_mercadopago(**self.params)

        self.assertEqual(result["status"], "success")
        self.assert_metadata_attempts(2)

        self.mock_sleep.assert_called_once_with(2)
        self.mock_run_metrics.assert_called_once()

        self.assert_attempt_finished(
            status="SUCCESS",
            stage="COMPLETED"
        )

    def test_12_deadlock_recovery(self):
        self.mock_run.side_effect = [
            DeadlockDetected("Deadlock detected"),
            DeadlockDetected("Deadlock detected"),
            None
        ]

        result = ingest_mercadopago(**self.params)

        self.assertEqual(result["status"], "success")
        self.assert_metadata_attempts(3)

        self.assertEqual(
            self.mock_sleep.call_args_list,
            [call(2), call(4)]
        )

        self.mock_run_metrics.assert_called_once()

        self.assert_attempt_finished(
            status="SUCCESS",
            stage="COMPLETED"
        )

    def test_13_metadata_retry_exhaustion(self):
        self.mock_run.side_effect = DeadlockDetected(
            "Repeated deadlock"
        )

        with self.assertRaises(DeadlockDetected):
            ingest_mercadopago(**self.params)

        self.assert_metadata_attempts(3)

        self.assertEqual(
            self.mock_sleep.call_args_list,
            [call(2), call(4)]
        )

        self.mock_run_metrics.assert_not_called()

        self.assert_attempt_finished(
            status="FAILED",
            stage="METADATA_REGISTRATION",
            error_type="DeadlockDetected"
        )

    def test_14_permanent_database_error(self):
        self.mock_run.side_effect = CheckViolation(
            "Invalid metadata"
        )

        with self.assertRaises(CheckViolation):
            ingest_mercadopago(**self.params)

        self.assert_metadata_attempts(1)

        self.mock_sleep.assert_not_called()
        self.mock_run_metrics.assert_not_called()

        self.assert_attempt_finished(
            status="FAILED",
            stage="METADATA_REGISTRATION",
            error_type="CheckViolation"
        )

    def test_15_manifest_creation(self):
        result = ingest_mercadopago(**self.params)

        raw_path = Path(result["raw_path"])
        manifest_path = raw_path.with_suffix(".manifest")

        self.assertTrue(manifest_path.exists())

        manifest = json.loads(
            manifest_path.read_text(encoding="utf-8")
        )

        self.assertEqual(manifest["batch_id"], result["batch_id"])
        self.assertEqual(manifest["run_id"], result["run_id"])
        self.assertEqual(manifest["attempt_id"], result["attempt_id"])
        self.assertEqual(manifest["checksum"], result["checksum"])
        self.assertEqual(manifest["total_records"], 1)
        self.assertEqual(manifest["merchant_id"], 1)
        self.assertEqual(manifest["source_id"], 101)

        self.assertEqual(
            manifest["window_start"],
            self.params["begin_date"].isoformat()
        )

        self.assertEqual(
            manifest["window_end"],
            self.params["end_date"].isoformat()
        )

    def test_16_manifest_storage_failure(self):
        with patch(
            "src.ingestion.write_manifest",
            side_effect=OSError("Manifest storage failed")
        ):
            with self.assertRaises(OSError):
                ingest_mercadopago(**self.params)

        self.mock_write.assert_not_called()
        self.mock_batch.assert_not_called()
        self.mock_run.assert_not_called()

        self.assertEqual(
            list(self.base_path.rglob("*.json")), []
        )

if __name__ == "__main__":
    unittest.main()
import unittest
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch, MagicMock

from src.ingestion import recover_orphan_batch
from src.raw_storage import (
    build_raw_path,
    serialize_data,
    calculate_checksum,
    write_raw_file,
    write_manifest
)


class TestOrphanRecovery(unittest.TestCase):

    def setUp(self):
        temp_dir = TemporaryDirectory()
        self.addCleanup(temp_dir.cleanup)

        self.base_path = Path(temp_dir.name)

        self.extracted_at = datetime(
            2026, 12, 20, tzinfo=timezone.utc
        )

        self.begin_date = datetime(
            2026, 12, 10, tzinfo=timezone.utc
        )

        self.end_date = datetime(
            2026, 12, 11, tzinfo=timezone.utc
        )

        self.batch_id = "batch_test_recovery_001"
        self.run_id = "run_test_recovery_001"
        self.attempt_id = "attempt_test_recovery_001"

        self.orders = [
            {
                "id": "ORD001",
                "currency": "MXN",
                "total_amount": "1000.00"
            }
        ]

        self.raw_path = build_raw_path(
            merchant_id=1,
            source_id=101,
            batch_id=self.batch_id,
            extracted_at=self.extracted_at,
            base_path=self.base_path
        )

        self.manifest_path = self.raw_path.with_suffix(".manifest")

        serialized = serialize_data(self.orders)

        self.manifest = {
            "attempt_id": self.attempt_id,
            "batch_id": self.batch_id,
            "run_id": self.run_id,
            "merchant_id": 1,
            "source_id": 101,
            "extracted_at": self.extracted_at.isoformat(),
            "window_start": self.begin_date.isoformat(),
            "window_end": self.end_date.isoformat(),
            "checksum": calculate_checksum(serialized),
            "total_records": len(self.orders),
            "trigger_type": "MANUAL",
            "triggered_by": "test"
        }

        write_manifest(self.raw_path, self.manifest)
        write_raw_file(self.raw_path, serialized)

        self.connection = MagicMock()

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

        self.mock_register = self.start_mock(
            "register_ingestion_metadata"
        )

        self.mock_fetch = self.start_mock("fetch_all_orders")
        self.mock_write = self.start_mock("write_raw_file")
        self.mock_manifest_write = self.start_mock("write_manifest")

    def start_mock(self, name, **kwargs):
        patcher = patch(f"src.ingestion.{name}", **kwargs)
        self.addCleanup(patcher.stop)
        return patcher.start()

    def update_manifest(self, **changes):
        self.manifest.update(changes)

        self.manifest_path.write_bytes(
            serialize_data(self.manifest)
        )

    def assert_no_registration(self):
        self.mock_connection.assert_not_called()
        self.mock_register.assert_not_called()

    def test_01_successful_recovery(self):
        result = recover_orphan_batch(self.raw_path)

        self.assertEqual(result["status"], "recovered")
        self.assertEqual(result["batch_id"], self.batch_id)
        self.assertEqual(result["run_id"], self.run_id)
        self.assertEqual(result["attempt_id"], self.attempt_id)
        self.assertEqual(result["total_records"], 1)
        self.assertEqual(result["raw_path"], str(self.raw_path))

        self.mock_find_batch.assert_called_once_with(
            connection=self.connection,
            source_identifier="101",
            window_start=self.begin_date,
            window_end=self.end_date,
            input_checksum=self.manifest["checksum"]
        )

        self.mock_register.assert_called_once_with(
            connection=self.connection,
            batch_id=self.batch_id,
            run_id=self.run_id,
            source_id=101,
            checksum=self.manifest["checksum"],
            extracted_at=self.extracted_at,
            total_records=1,
            begin_date=self.begin_date,
            end_date=self.end_date,
            currency_totals={"MXN": Decimal("1000.00")},
            trigger_type="MANUAL",
            triggered_by="test"
        )

        self.mock_fetch.assert_not_called()
        self.mock_write.assert_not_called()
        self.mock_manifest_write.assert_not_called()

    def test_02_already_registered(self):
        self.mock_find_batch.return_value = self.batch_id

        result = recover_orphan_batch(self.raw_path)

        self.assertEqual(result["status"], "already_registered")
        self.assertEqual(result["batch_id"], self.batch_id)
        self.assertIsNone(result["run_id"])

        self.mock_register.assert_not_called()
        self.mock_write.assert_not_called()

    def test_03_duplicate_batch(self):
        self.mock_find_batch.return_value = "batch_existing_001"

        result = recover_orphan_batch(self.raw_path)

        self.assertEqual(result["status"], "duplicate")
        self.assertEqual(result["batch_id"], "batch_existing_001")
        self.assertIsNone(result["run_id"])

        self.mock_register.assert_not_called()
        self.mock_write.assert_not_called()

    def test_04_missing_manifest(self):
        self.manifest_path.unlink()

        with self.assertRaises(FileNotFoundError):
            recover_orphan_batch(self.raw_path)

        self.assert_no_registration()

    def test_05_missing_raw_file(self):
        self.raw_path.unlink()

        with self.assertRaises(FileNotFoundError):
            recover_orphan_batch(self.raw_path)

        self.assert_no_registration()

    def test_06_checksum_mismatch(self):
        self.raw_path.write_bytes(b"[]")

        with self.assertRaisesRegex(ValueError, "checksum"):
            recover_orphan_batch(self.raw_path)

        self.assert_no_registration()

    def test_07_batch_id_mismatch(self):
        self.update_manifest(batch_id="incorrect_batch")

        with self.assertRaisesRegex(ValueError, "batch_id"):
            recover_orphan_batch(self.raw_path)

        self.assert_no_registration()

    def test_08_invalid_extraction_window(self):
        self.update_manifest(
            window_end=self.begin_date.isoformat()
        )

        with self.assertRaises(ValueError):
            recover_orphan_batch(self.raw_path)

        self.assert_no_registration()

    def test_09_naive_datetime(self):
        self.update_manifest(
            extracted_at="2026-12-20T00:00:00"
        )

        with self.assertRaisesRegex(ValueError, "timezone"):
            recover_orphan_batch(self.raw_path)

        self.assert_no_registration()

    def test_10_invalid_orders(self):
        invalid_orders = [
            {
                "id": "ORD001",
                "currency": "INVALID",
                "total_amount": "1000.00"
            }
        ]

        serialized = serialize_data(invalid_orders)

        self.raw_path.write_bytes(serialized)

        self.update_manifest(
            checksum=calculate_checksum(serialized)
        )

        with self.assertRaises(ValueError):
            recover_orphan_batch(self.raw_path)

        self.assert_no_registration()

    def test_11_record_count_mismatch(self):
        self.update_manifest(total_records=100)

        with self.assertRaises(ValueError):
            recover_orphan_batch(self.raw_path)

        self.assert_no_registration()

    def test_12_invalid_partition_identifiers(self):
        for field in ["merchant_id", "source_id"]:
            with self.subTest(field=field):
                original_value = self.manifest[field]

                self.update_manifest(**{field: 999})

                with self.assertRaisesRegex(ValueError, field):
                    recover_orphan_batch(self.raw_path)

                self.update_manifest(**{field: original_value})

        self.assert_no_registration()

    def test_13_recovery_metadata_failure(self):
        self.mock_register.side_effect = RuntimeError(
            "Metadata registration failed"
        )

        with self.assertRaises(RuntimeError):
            recover_orphan_batch(self.raw_path)

        self.assertTrue(self.raw_path.exists())
        self.assertTrue(self.manifest_path.exists())

        self.mock_fetch.assert_not_called()
        self.mock_write.assert_not_called()
        self.mock_manifest_write.assert_not_called()


if __name__ == "__main__":
    unittest.main()
import unittest
from datetime import datetime, timezone, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from copy import deepcopy

from src.raw_storage import (
    build_raw_path,
    sanitize_data,
    serialize_data,
    calculate_checksum,
    write_raw_file
)

class TestRawStorage(unittest.TestCase):

    def setUp(self):
        temp_dir = TemporaryDirectory()
        self.addCleanup(temp_dir.cleanup)
        self.base_path = Path(temp_dir.name)

    def test_01_build_raw_path(self):
        test_path = build_raw_path(
            merchant_id=1,
            source_id=101,
            batch_id="batch_test_001",
            extracted_at=datetime(2026, 12, 12, tzinfo=timezone.utc),
            base_path=self.base_path
        )
        expected_path = (
            self.base_path
            /"merchant_id=1"
            /"source_id=101"
            /"year=2026"
            /"batch_test_001.json"
        )
        self.assertEqual(test_path, expected_path)

    def test_02_utc_conversion(self):
        test_path = build_raw_path(
            merchant_id=1,
            source_id=101,
            batch_id="batch_test_001",
            extracted_at = datetime(
                        2026, 12, 31, 23, 30,
                        tzinfo=timezone(timedelta(hours=-6))
            ),
            base_path=self.base_path
        )
        expected_path = (
            self.base_path
            /"merchant_id=1"
            /"source_id=101"
            /"year=2027"
            /"batch_test_001.json"
        )
        self.assertEqual(test_path, expected_path)

    def test_03_naive_datetime(self):
        with self.assertRaises(ValueError):
            build_raw_path(
                merchant_id=1,
                source_id=101,
                batch_id="batch_test_001",
                extracted_at = datetime(2026, 12, 12),
                base_path=self.base_path
            )

    def test_04_sanitize_data(self):
        data = {
            "id": "ORD001",
            "TOKEN": "secret",
            "payments": [
                {
                    "id": "PAY001",
                    "cvv": "123",
                    "amount": "1000.00"
                }
            ]
        }
        clean_data_test = sanitize_data(data=data)
        expected_data = {
                    "id": "ORD001",
                    "payments": [
                        {
                            "id": "PAY001",
                            "amount": "1000.00"
                        }
                    ]
                }
        self.assertEqual(clean_data_test, expected_data)

    def test_05_original_data_unchanged(self):
        data = {
            "id": "ORD001",
            "TOKEN": "secret",
            "payments": [
                {
                    "id": "PAY001",
                    "cvv": "123",
                    "amount": "1000.00"
                }
            ]
        }
        original_data = deepcopy(data)
        sanitize_data(data=data)
        self.assertEqual(data, original_data)

    def test_06_serialize_data(self):
        data_1 = {"id": "ORD001", "amount": "1000.00"}
        data_2 = {"amount": "1000.00", "id": "ORD001"}
        expected = b'{"amount":"1000.00","id":"ORD001"}'
        self.assertEqual(serialize_data(data=data_1), expected)
        self.assertEqual(serialize_data(data=data_2), expected)

    def test_07_calculate_checksum(self):
        data = b'{"amount":"1000.00","id":"ORD001"}'
        expected_checksum = "f683e01f91ab6b4dcfae2bdcaa78fd7ad8326c778c89805316597745e5428392"
        self.assertEqual(calculate_checksum(data=data), expected_checksum)

    def test_08_write_raw_file(self):
        path = self.base_path / "raw" / "test.json"
        data = b'{"id":"ORD001"}'
        write_raw_file(path=path, data=data)
        self.assertTrue(path.exists())
        self.assertEqual(path.read_bytes(), data)

    def test_09_prevent_overwrite(self):
        path = self.base_path / "raw" / "test.json"
        data_1 = b'{"id":"ORD001"}'
        data_2 = b'{"id":"ORD002"}'
        write_raw_file(path=path, data=data_1)
        with self.assertRaises(FileExistsError):
            write_raw_file(path=path, data=data_2)
        self.assertEqual(data_1, path.read_bytes())

    def test_10_failed_write_cleanup(self):
        path = self.base_path / "raw" / "test.json"
        data = b'{"id":"ORD001"}'
        with patch("src.raw_storage.os.replace", side_effect=OSError):
            with self.assertRaises(OSError):
                write_raw_file(path=path, data=data)
            self.assertFalse(path.exists())
            self.assertEqual(list(path.parent.glob("*.tmp")), [])

    def test_11_extended_sensitive_fields(self):
        data = {
            "id": "ORD001",
            "payer": {
                "email": "test@example.com",
                "phone": "1234567890",
                "identification": {"number": "123456"}
            },
            "payments": [
                {
                    "id": "PAY001",
                    "amount": "1000.00",
                    "CVV": "123",
                    "cardholder": {"name": "Test User"}
                }
            ],
            "access_token": "secret",
            "client_secret": "secret"
        }

        expected = {
            "id": "ORD001",
            "payer": {},
            "payments": [
                {
                    "id": "PAY001",
                    "amount": "1000.00"
                }
            ]
        }

        self.assertEqual(sanitize_data(data), expected)
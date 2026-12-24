import unittest
from datetime import datetime, timezone, timedelta
from uuid import uuid4

from psycopg.rows import dict_row

from src.database import get_connection
from src.metadata_manager import (
    register_batch,
    register_run,
    register_ingestion_attempt,
    update_ingestion_stage,
    finish_ingestion_attempt,
    find_run_for_batch
)


class TestIngestionAttempts(unittest.TestCase):

    def setUp(self):
        self.connection = get_connection()

        self.addCleanup(self.connection.close)
        self.addCleanup(self.connection.rollback)

        self.attempt_id = uuid4().hex
        self.batch_id = f"batch_{uuid4().hex}"
        self.run_id = uuid4().hex

        self.merchant_id = "1"
        self.source_identifier = f"source_{uuid4().hex}"

        self.window_start = datetime(
            2026, 12, 10, tzinfo=timezone.utc
        )
        self.window_end = self.window_start + timedelta(days=1)

        self.started_at = datetime.now(timezone.utc)
        self.finished_at = self.started_at + timedelta(seconds=10)

    def create_attempt(self):
        register_ingestion_attempt(
            connection=self.connection,
            attempt_id=self.attempt_id,
            merchant_id=self.merchant_id,
            source_identifier=self.source_identifier,
            window_start=self.window_start,
            window_end=self.window_end,
            started_at=self.started_at,
            trigger_type="MANUAL",
            triggered_by="test"
        )

    def create_batch_and_run(self):
        register_batch(
            connection=self.connection,
            batch_id=self.batch_id,
            source_identifier=self.source_identifier,
            input_checksum="a" * 64,
            source_arrived_at=self.started_at,
            total_records=1,
            window_start=self.window_start,
            window_end=self.window_end
        )

        register_run(
            connection=self.connection,
            run_id=self.run_id,
            batch_id=self.batch_id,
            input_records=1,
            trigger_type="MANUAL",
            triggered_by="test"
        )

    def get_attempt(self):
        with self.connection.cursor(row_factory=dict_row) as cursor:
            cursor.execute("""
                SELECT *
                FROM ingestion_attempts
                WHERE attempt_id = %s
            """, (self.attempt_id,))

            return cursor.fetchone()

    def test_01_register_ingestion_attempt(self):
        self.create_attempt()

        result = self.get_attempt()

        self.assertIsNotNone(result)
        self.assertEqual(result["attempt_id"], self.attempt_id)
        self.assertEqual(result["merchant_id"], self.merchant_id)
        self.assertEqual(
            result["source_identifier"],
            self.source_identifier
        )

        self.assertEqual(result["window_start"], self.window_start)
        self.assertEqual(result["window_end"], self.window_end)
        self.assertEqual(result["started_at"], self.started_at)

        self.assertEqual(result["status"], "RUNNING")
        self.assertEqual(result["stage"], "INITIALIZATION")
        self.assertEqual(result["trigger_type"], "MANUAL")
        self.assertEqual(result["triggered_by"], "test")

        self.assertIsNone(result["finished_at"])
        self.assertIsNone(result["batch_id"])
        self.assertIsNone(result["run_id"])
        self.assertIsNone(result["error_type"])

    def test_02_update_ingestion_stage(self):
        self.create_attempt()

        update_ingestion_stage(
            connection=self.connection,
            attempt_id=self.attempt_id,
            stage="EXTRACTION"
        )

        result = self.get_attempt()

        self.assertEqual(result["stage"], "EXTRACTION")
        self.assertEqual(result["status"], "RUNNING")
        self.assertIsNone(result["finished_at"])

    def test_03_successful_attempt(self):
        self.create_attempt()
        self.create_batch_and_run()

        finish_ingestion_attempt(
            connection=self.connection,
            attempt_id=self.attempt_id,
            status="SUCCESS",
            stage="COMPLETED",
            finished_at=self.finished_at,
            batch_id=self.batch_id,
            run_id=self.run_id
        )

        result = self.get_attempt()

        self.assertEqual(result["status"], "SUCCESS")
        self.assertEqual(result["stage"], "COMPLETED")
        self.assertEqual(result["finished_at"], self.finished_at)
        self.assertEqual(result["batch_id"], self.batch_id)
        self.assertEqual(result["run_id"], self.run_id)
        self.assertIsNone(result["error_type"])

    def test_04_failed_attempt(self):
        self.create_attempt()

        finish_ingestion_attempt(
            connection=self.connection,
            attempt_id=self.attempt_id,
            status="FAILED",
            stage="EXTRACTION",
            finished_at=self.finished_at,
            error_type="RuntimeError"
        )

        result = self.get_attempt()

        self.assertEqual(result["status"], "FAILED")
        self.assertEqual(result["stage"], "EXTRACTION")
        self.assertEqual(result["finished_at"], self.finished_at)
        self.assertEqual(result["error_type"], "RuntimeError")

        self.assertIsNone(result["batch_id"])
        self.assertIsNone(result["run_id"])

    def test_05_duplicate_attempt(self):
        self.create_attempt()
        self.create_batch_and_run()

        finish_ingestion_attempt(
            connection=self.connection,
            attempt_id=self.attempt_id,
            status="DUPLICATE",
            stage="DUPLICATE_CHECK",
            finished_at=self.finished_at,
            batch_id=self.batch_id
        )

        result = self.get_attempt()

        self.assertEqual(result["status"], "DUPLICATE")
        self.assertEqual(result["stage"], "DUPLICATE_CHECK")
        self.assertEqual(result["finished_at"], self.finished_at)
        self.assertEqual(result["batch_id"], self.batch_id)

        self.assertIsNone(result["run_id"])
        self.assertIsNone(result["error_type"])

    def test_06_invalid_final_status(self):
        self.create_attempt()

        with self.assertRaises(ValueError):
            finish_ingestion_attempt(
                connection=self.connection,
                attempt_id=self.attempt_id,
                status="RUNNING",
                stage="EXTRACTION",
                finished_at=self.finished_at
            )

        result = self.get_attempt()

        self.assertEqual(result["status"], "RUNNING")
        self.assertEqual(result["stage"], "INITIALIZATION")
        self.assertIsNone(result["finished_at"])

    def test_07_prevent_finalized_attempt_modification(self):
        self.create_attempt()

        finish_ingestion_attempt(
            connection=self.connection,
            attempt_id=self.attempt_id,
            status="FAILED",
            stage="EXTRACTION",
            finished_at=self.finished_at,
            error_type="RuntimeError"
        )

        original = self.get_attempt()

        update_ingestion_stage(
            connection=self.connection,
            attempt_id=self.attempt_id,
            stage="RAW_STORAGE"
        )

        finish_ingestion_attempt(
            connection=self.connection,
            attempt_id=self.attempt_id,
            status="SUCCESS",
            stage="COMPLETED",
            finished_at=self.finished_at
        )

        result = self.get_attempt()

        self.assertEqual(result, original)

    def test_08_find_run_for_batch(self):
        result = find_run_for_batch(
            connection=self.connection,
            batch_id=self.batch_id
        )

        self.assertIsNone(result)

        self.create_batch_and_run()

        result = find_run_for_batch(
            connection=self.connection,
            batch_id=self.batch_id
        )

        self.assertEqual(result, self.run_id)

if __name__ == "__main__":
    unittest.main()
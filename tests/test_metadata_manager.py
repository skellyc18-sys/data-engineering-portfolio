
import unittest
import psycopg

from datetime import datetime, timezone, date
from decimal import Decimal
from uuid import uuid4

from src.database import get_connection
from src.metadata_manager import (
    register_batch,
    register_run,
    update_run,
    register_error,
    get_checkpoint,
    update_checkpoint,
    get_watermark,
    update_watermark
)


class TestMetadataManager(unittest.TestCase):

    def setUp(self):
        self.connection = get_connection()
        self.addCleanup(self.connection.close)
        self.addCleanup(self.connection.rollback)

        suffix = uuid4().hex

        self.batch_id = f"batch_test_{suffix}"
        self.run_id = f"run_test_{suffix}"
        self.error_id = f"error_test_{suffix}"
        self.source_id = f"source_test_{suffix}"

    def create_batch(self):
        register_batch(
            self.connection,
            self.batch_id,
            "test.csv",
            "a" * 64,
            datetime.now(timezone.utc),
            1000,
            Decimal("150000.00"),
            Decimal("4500.00")
        )

    def create_run(self, trigger_type="MANUAL"):
        register_run(
            self.connection,
            self.run_id,
            self.batch_id,
            1000,
            Decimal("150000.00"),
            Decimal("4500.00"),
            trigger_type,
            "test_user"
        )

    def test_01_register_batch(self):
        self.create_batch()

        with self.connection.cursor() as cursor:
            cursor.execute("""
                SELECT
                    total_records,
                    processed_records,
                    failed_records,
                    batch_status
                FROM pipeline_batches
                WHERE batch_id = %s;
            """, (self.batch_id,))

            self.assertEqual(
                cursor.fetchone(),
                (1000, 0, 0, "PENDING")
            )

    def test_02_register_run(self):
        self.create_batch()
        self.create_run()

        with self.connection.cursor() as cursor:
            cursor.execute("""
                SELECT
                    batch_id,
                    status,
                    input_records,
                    retry_count
                FROM pipeline_runs
                WHERE run_id = %s;
            """, (self.run_id,))

            self.assertEqual(
                cursor.fetchone(),
                (self.batch_id, "PENDING", 1000, 0)
            )

    def test_03_atomicity(self):
        with self.assertRaises(psycopg.errors.CheckViolation):
            with self.connection.transaction():
                self.create_batch()
                self.create_run("INVALID")

        with get_connection() as verification_connection:
            with verification_connection.cursor() as cursor:
                cursor.execute("""
                    SELECT COUNT(*)
                    FROM pipeline_batches
                    WHERE batch_id = %s;
                """, (self.batch_id,))

                self.assertEqual(cursor.fetchone()[0], 0)

                cursor.execute("""
                    SELECT COUNT(*)
                    FROM pipeline_runs
                    WHERE run_id = %s;
                """, (self.run_id,))

                self.assertEqual(cursor.fetchone()[0], 0)

    def test_04_update_run(self):
        self.create_batch()
        self.create_run()

        update_run(
            self.connection,
            self.run_id,
            "RUNNING",
            599,
            1,
            Decimal("89850.00"),
            Decimal("2695.50")
        )

        with self.connection.cursor() as cursor:
            cursor.execute("""
                SELECT
                    status,
                    processed_records,
                    failed_records,
                    output_total_amount,
                    output_total_fee,
                    last_heartbeat_at IS NOT NULL,
                    last_progress_at IS NOT NULL
                FROM pipeline_runs
                WHERE run_id = %s;
            """, (self.run_id,))

            self.assertEqual(
                cursor.fetchone(),
                (
                    "RUNNING",
                    599,
                    1,
                    Decimal("89850.00"),
                    Decimal("2695.50"),
                    True,
                    True
                )
            )

    def test_05_register_error(self):
        self.create_batch()
        self.create_run()

        register_error(
            self.connection,
            self.error_id,
            self.run_id,
            "txn_600",
            "INVALID_AMOUNT",
            "Invalid transaction amount",
            "VALIDATE"
        )

        with self.connection.cursor() as cursor:
            cursor.execute("""
                SELECT
                    error_type,
                    transaction_id,
                    pipeline_stage
                FROM pipeline_errors
                WHERE error_id = %s;
            """, (self.error_id,))

            self.assertEqual(
                cursor.fetchone(),
                ("INVALID_AMOUNT", "txn_600", "VALIDATE")
            )

    def test_06_checkpoint_management(self):
        self.create_batch()
        self.create_run()

        self.assertEqual(
            get_checkpoint(self.connection, self.batch_id), 0
        )

        for position, expected in [
            (600, 600),
            (1000, 1000),
            (800, 1000),
            (1000, 1000)
        ]:
            with self.subTest(position=position):
                update_checkpoint(
                    self.connection,
                    self.batch_id,
                    position,
                    self.run_id
                )

                self.assertEqual(
                    get_checkpoint(self.connection, self.batch_id),
                    expected
                )

    def test_07_watermark_management(self):
        self.create_batch()
        self.create_run()

        self.assertIsNone(
            get_watermark(self.connection, self.source_id)
        )

        for incoming, expected in [
            (date(2026, 12, 6), date(2026, 12, 6)),
            (date(2026, 12, 7), date(2026, 12, 7)),
            (date(2026, 12, 5), date(2026, 12, 7)),
            (date(2026, 12, 7), date(2026, 12, 7))
        ]:
            with self.subTest(watermark=incoming):
                update_watermark(
                    self.connection,
                    self.source_id,
                    incoming,
                    self.run_id
                )

                self.assertEqual(
                    get_watermark(self.connection, self.source_id),
                    expected
                )


if __name__ == "__main__":
    unittest.main()

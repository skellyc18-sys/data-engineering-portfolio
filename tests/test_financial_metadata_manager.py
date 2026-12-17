import unittest
import psycopg

from datetime import datetime, timezone
from decimal import Decimal
from uuid import uuid4

from src.database import get_connection
from src.metadata_manager import (
    register_batch,
    register_run
)
from src.financial_metadata_manager import (
    register_financial_batch_metrics,
    register_financial_run_metrics,
    update_financial_batch_metrics,
    update_financial_run_metrics
)


class TestFinancialMetadataManager(unittest.TestCase):

    def setUp(self):
        self.connection = get_connection()
        self.addCleanup(self.connection.close)
        self.addCleanup(self.connection.rollback)

        suffix = uuid4().hex

        self.batch_id = f"batch_test_{suffix}"
        self.run_id = f"run_test_{suffix}"

    def create_batch(self):
        register_batch(
            self.connection,
            self.batch_id,
            "test.csv",
            "a" * 64,
            datetime.now(timezone.utc),
            1000,
            datetime(2026, 12, 10, tzinfo=timezone.utc),
            datetime(2026, 12, 11, tzinfo=timezone.utc)
        )

    def create_run(self, trigger_type="MANUAL"):
        register_run(
            self.connection,
            self.run_id,
            self.batch_id,
            1000,
            trigger_type,
            "test_user"
        )

    def test_01_register_financial_batch_metrics(self):
        self.create_batch()
        register_financial_batch_metrics(
            self.connection,
            self.batch_id,
            "MXN",
            Decimal("150000.00"),
            Decimal("4500.00")
        )

        with self.connection.cursor() as cursor:
            cursor.execute("""
                SELECT
                    input_total_amount,
                    output_total_amount,
                    input_total_fee,
                    output_total_fee
                FROM financial_batch_metrics
                WHERE batch_id = %s
                    AND currency = %s;
            """, (self.batch_id, "MXN"))

            self.assertEqual(
                cursor.fetchone(),
                (
                    Decimal("150000.00"),
                    None,
                    Decimal("4500.00"),
                    None
                )
            )

    def test_02_register_financial_run_metrics(self):
        self.create_batch()
        self.create_run()

        register_financial_run_metrics(
            self.connection,
            self.run_id,
            "MXN",
            Decimal("150000.00"),
            Decimal("4500.00")
        )

        with self.connection.cursor() as cursor:
            cursor.execute("""
                SELECT
                    input_total_amount,
                    output_total_amount,
                    input_total_fee,
                    output_total_fee
                FROM financial_run_metrics
                WHERE run_id = %s
                    AND currency = %s;
            """, (self.run_id, "MXN"))

            self.assertEqual(
                cursor.fetchone(),
                (
                    Decimal("150000.00"),
                    None,
                    Decimal("4500.00"),
                    None
                )
            )

    def test_03_update_financial_batch_metrics(self):
        self.create_batch()

        register_financial_batch_metrics(
            self.connection,
            self.batch_id,
            "MXN",
            Decimal("150000.00"),
            Decimal("4500.00")
        )

        update_financial_batch_metrics(
            self.connection,
            self.batch_id,
            "MXN",
            Decimal("149850.00"),
            Decimal("4495.50")
        )

        with self.connection.cursor() as cursor:
            cursor.execute("""
                SELECT
                    input_total_amount,
                    output_total_amount,
                    input_total_fee,
                    output_total_fee
                FROM financial_batch_metrics
                WHERE batch_id = %s
                    AND currency = %s;
            """, (self.batch_id, "MXN"))

            self.assertEqual(
                cursor.fetchone(),
                (
                    Decimal("150000.00"),
                    Decimal("149850.00"),
                    Decimal("4500.00"),
                    Decimal("4495.50")
                )
            )

    def test_04_update_financial_run_metrics(self):
        self.create_batch()
        self.create_run()

        register_financial_run_metrics(
            self.connection,
            self.run_id,
            "MXN",
            Decimal("150000.00"),
            Decimal("4500.00")
        )

        update_financial_run_metrics(
            self.connection,
            self.run_id,
            "MXN",
            Decimal("89850.00"),
            Decimal("2695.50")
        )

        with self.connection.cursor() as cursor:
            cursor.execute("""
                SELECT
                    input_total_amount,
                    output_total_amount,
                    input_total_fee,
                    output_total_fee
                FROM financial_run_metrics
                WHERE run_id = %s
                    AND currency = %s;
            """, (self.run_id, "MXN"))

            self.assertEqual(
                cursor.fetchone(),
                (
                    Decimal("150000.00"),
                    Decimal("89850.00"),
                    Decimal("4500.00"),
                    Decimal("2695.50")
                )
            )

    def test_05_update_missing_batch_metrics(self):
        self.create_batch()

        with self.assertRaises(ValueError):
            update_financial_batch_metrics(
                self.connection,
                self.batch_id,
                "MXN",
                Decimal("149850.00"),
                Decimal("4495.50")
            )

    def test_06_update_missing_run_metrics(self):
        self.create_batch()
        self.create_run()

        with self.assertRaises(ValueError):
            update_financial_run_metrics(
                self.connection,
                self.run_id,
                "MXN",
                Decimal("89850.00"),
                Decimal("2695.50")
            )

    def test_07_multiple_currencies(self):
        self.create_batch()
        self.create_run()

        for currency, amount, fee in [
            ("MXN", Decimal("150000.00"), Decimal("4500.00")),
            ("USD", Decimal("2500.00"), Decimal("75.00"))
        ]:
            register_financial_batch_metrics(
                self.connection,
                self.batch_id,
                currency,
                amount,
                fee
            )

            register_financial_run_metrics(
                self.connection,
                self.run_id,
                currency,
                amount,
                fee
            )

        update_financial_batch_metrics(
            self.connection,
            self.batch_id,
            "MXN",
            Decimal("149850.00"),
            Decimal("4495.50")
        )

        update_financial_run_metrics(
            self.connection,
            self.run_id,
            "MXN",
            Decimal("149850.00"),
            Decimal("4495.50")
        )

        expected = [
            (
                "MXN",
                Decimal("150000.00"),
                Decimal("149850.00"),
                Decimal("4500.00"),
                Decimal("4495.50")
            ),
            (
                "USD",
                Decimal("2500.00"),
                None,
                Decimal("75.00"),
                None
            )
        ]

        with self.connection.cursor() as cursor:
            cursor.execute("""
                SELECT
                    currency,
                    input_total_amount,
                    output_total_amount,
                    input_total_fee,
                    output_total_fee
                FROM financial_batch_metrics
                WHERE batch_id = %s
                ORDER BY currency;
            """, (self.batch_id,))

            self.assertEqual(cursor.fetchall(), expected)

            cursor.execute("""
                SELECT
                    currency,
                    input_total_amount,
                    output_total_amount,
                    input_total_fee,
                    output_total_fee
                FROM financial_run_metrics
                WHERE run_id = %s
                ORDER BY currency;
            """, (self.run_id,))

            self.assertEqual(cursor.fetchall(), expected)

    def test_08_duplicate_financial_metrics(self):
        self.create_batch()
        self.create_run()

        for register, identifier in [
            (register_financial_batch_metrics, self.batch_id),
            (register_financial_run_metrics, self.run_id)
        ]:
            with self.subTest(function=register.__name__):

                register(
                    self.connection,
                    identifier,
                    "MXN",
                    Decimal("150000.00"),
                    Decimal("4500.00")
                )

                with self.assertRaises(psycopg.errors.UniqueViolation):
                    with self.connection.transaction():
                        register(
                            self.connection,
                            identifier,
                            "MXN",
                            Decimal("150000.00"),
                            Decimal("4500.00")
                        )

    def test_09_financial_referential_integrity(self):
        for register, identifier in [
            (register_financial_batch_metrics, self.batch_id),
            (register_financial_run_metrics, self.run_id)
        ]:
            with self.subTest(function=register.__name__):

                with self.assertRaises(
                    psycopg.errors.ForeignKeyViolation
                ):
                    with self.connection.transaction():
                        register(
                            self.connection,
                            identifier,
                            "MXN",
                            Decimal("150000.00"),
                            Decimal("4500.00")
                        )

    def test_10_nullable_financial_metrics(self):
        self.create_batch()
        self.create_run()

        register_financial_batch_metrics(
            self.connection,
            self.batch_id,
            "MXN",
            Decimal("150000.00"),
            None
        )

        register_financial_run_metrics(
            self.connection,
            self.run_id,
            "MXN",
            Decimal("150000.00"),
            None
        )

        update_financial_batch_metrics(
            self.connection,
            self.batch_id,
            "MXN",
            Decimal("0.00"),
            None
        )

        update_financial_run_metrics(
            self.connection,
            self.run_id,
            "MXN",
            Decimal("0.00"),
            None
        )

        expected = (
            Decimal("150000.00"),
            Decimal("0.00"),
            None,
            None
        )

        with self.connection.cursor() as cursor:
            cursor.execute("""
                SELECT
                    input_total_amount,
                    output_total_amount,
                    input_total_fee,
                    output_total_fee
                FROM financial_batch_metrics
                WHERE batch_id = %s
                    AND currency = %s;
            """, (self.batch_id, "MXN"))

            self.assertEqual(cursor.fetchone(), expected)

            cursor.execute("""
                SELECT
                    input_total_amount,
                    output_total_amount,
                    input_total_fee,
                    output_total_fee
                FROM financial_run_metrics
                WHERE run_id = %s
                    AND currency = %s;
            """, (self.run_id, "MXN"))

            self.assertEqual(cursor.fetchone(), expected)

    if __name__ == "__main__":
        unittest.main()
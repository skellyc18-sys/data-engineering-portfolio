import unittest

from pyspark.sql import SparkSession

from src.mercadopago_schema import MERCADOPAGO_ORDER_SCHEMA
from src.mercadopago_transformations import (
    add_batch_metadata,
    transform_orders,
    transform_payments
)


class TestMercadoPagoTransformations(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .appName("Mercado Pago Transformation Tests")
            .master("local[2]")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def setUp(self):
        self.metadata = {
            "merchant_id": "1",
            "source_id": "101",
            "batch_id": "batch_test_001"
        }

        self.orders = [
            {
                "id": "ORD001",
                "external_reference": "REF001",
                "currency": "MXN",
                "total_amount": "1000.00",
                "total_paid_amount": "1000.00",
                "created_date": "2026-12-10T10:00:00Z",
                "last_updated_date": "2026-12-10T11:00:00Z",
                "status": "processed",
                "status_detail": "accredited",
                "transactions": {
                    "payments": [
                        {
                            "id": "PAY001",
                            "amount": "600.00",
                            "paid_amount": "600.00",
                            "reference_id": "REFPAY001",
                            "status": "processed",
                            "status_detail": "accredited",
                            "payment_method": {
                                "id": "master",
                                "type": "credit_card",
                                "installments": 1
                            }
                        },
                        {
                            "id": "PAY002",
                            "amount": "400.00"
                        }
                    ]
                }
            }
        ]

    def build_raw_df(self, orders):
        return self.spark.createDataFrame(
            orders,
            schema=MERCADOPAGO_ORDER_SCHEMA
        )

    def test_01_orders_transformation(self):
        raw_df = self.build_raw_df(self.orders)

        result = transform_orders(raw_df, **self.metadata)
        rows = result.collect()

        self.assertEqual(len(rows), 1)
        row = rows[0]

        self.assertEqual(row["source_order_id"], "ORD001")
        self.assertEqual(row["external_reference"], "REF001")
        self.assertEqual(row["currency"], "MXN")
        self.assertEqual(row["total_amount"], "1000.00")
        self.assertEqual(row["total_paid_amount"], "1000.00")
        self.assertEqual(
            row["created_at"], "2026-12-10T10:00:00Z"
        )
        self.assertEqual(
            row["updated_at"], "2026-12-10T11:00:00Z"
        )
        self.assertEqual(row["order_status"], "processed")
        self.assertEqual(row["order_status_detail"], "accredited")

    def test_02_multiple_payments(self):
        raw_df = self.build_raw_df(self.orders)

        result = transform_payments(raw_df, **self.metadata)
        rows = {
            row["source_payment_id"]: row
            for row in result.collect()
        }

        self.assertEqual(set(rows), {"PAY001", "PAY002"})

        first = rows["PAY001"]
        second = rows["PAY002"]

        self.assertEqual(first["source_order_id"], "ORD001")
        self.assertEqual(second["source_order_id"], "ORD001")
        self.assertEqual(first["currency"], "MXN")
        self.assertEqual(first["amount"], "600.00")
        self.assertEqual(second["amount"], "400.00")
        self.assertEqual(first["paid_amount"], "600.00")
        self.assertEqual(first["reference_id"], "REFPAY001")
        self.assertEqual(first["payment_status"], "processed")
        self.assertEqual(
            first["payment_status_detail"], "accredited"
        )
        self.assertEqual(first["payment_method_id"], "master")
        self.assertEqual(
            first["payment_method_type"], "credit_card"
        )
        self.assertEqual(first["installments"], 1)
        self.assertIsNone(second["payment_method_id"])

    def test_03_empty_payments(self):
        self.orders[0]["transactions"]["payments"] = []

        raw_df = self.build_raw_df(self.orders)

        orders_df = transform_orders(raw_df, **self.metadata)
        payments_df = transform_payments(raw_df, **self.metadata)

        self.assertEqual(orders_df.count(), 1)
        self.assertEqual(payments_df.count(), 0)

    def test_04_null_payments(self):
        self.orders[0]["transactions"]["payments"] = None

        raw_df = self.build_raw_df(self.orders)
        result = transform_payments(raw_df, **self.metadata)

        self.assertEqual(result.count(), 0)

    def test_05_empty_extraction(self):
        raw_df = self.build_raw_df([])

        orders_df = transform_orders(raw_df, **self.metadata)
        payments_df = transform_payments(raw_df, **self.metadata)

        self.assertEqual(orders_df.count(), 0)
        self.assertEqual(payments_df.count(), 0)

        self.assertEqual(len(orders_df.columns), 12)
        self.assertEqual(len(payments_df.columns), 14)

    def test_06_metadata_enrichment(self):
        raw_df = self.build_raw_df(self.orders)

        results = [
            add_batch_metadata(raw_df, **self.metadata),
            transform_orders(raw_df, **self.metadata),
            transform_payments(raw_df, **self.metadata)
        ]

        for result in results:
            rows = result.select(
                "merchant_id",
                "source_id",
                "batch_id"
            ).collect()

            self.assertTrue(rows)

            for row in rows:
                self.assertEqual(row.asDict(), self.metadata)

    def test_07_schema_consistency(self):
        raw_df = self.build_raw_df(self.orders)

        orders_df = transform_orders(raw_df, **self.metadata)
        payments_df = transform_payments(raw_df, **self.metadata)

        expected_orders = [
            ("source_order_id", "string"),
            ("external_reference", "string"),
            ("currency", "string"),
            ("total_amount", "string"),
            ("total_paid_amount", "string"),
            ("created_at", "string"),
            ("updated_at", "string"),
            ("order_status", "string"),
            ("order_status_detail", "string"),
            ("merchant_id", "string"),
            ("source_id", "string"),
            ("batch_id", "string")
        ]

        expected_payments = [
            ("source_order_id", "string"),
            ("source_payment_id", "string"),
            ("currency", "string"),
            ("amount", "string"),
            ("paid_amount", "string"),
            ("reference_id", "string"),
            ("payment_status", "string"),
            ("payment_status_detail", "string"),
            ("payment_method_id", "string"),
            ("payment_method_type", "string"),
            ("installments", "bigint"),
            ("merchant_id", "string"),
            ("source_id", "string"),
            ("batch_id", "string")
        ]

        self.assertEqual(orders_df.dtypes, expected_orders)
        self.assertEqual(payments_df.dtypes, expected_payments)

    def test_08_null_payment_element(self):
        self.orders[0]["transactions"]["payments"].append(None)

        raw_df = self.build_raw_df(self.orders)
        result = transform_payments(raw_df, **self.metadata)

        payment_ids = [
            row["source_payment_id"]
            for row in result.collect()
        ]

        self.assertCountEqual(
            payment_ids,
            ["PAY001", "PAY002"]
        )


if __name__ == "__main__":
    unittest.main()
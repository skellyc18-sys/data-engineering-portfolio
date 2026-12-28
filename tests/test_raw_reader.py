import unittest
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession
from pyspark.errors import AnalysisException
from py4j.protocol import Py4JJavaError

from src.raw_reader import read_mercadopago_orders
from src.mercadopago_schema import MERCADOPAGO_ORDER_SCHEMA


class TestRawReader(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .appName("Financial Data Pipeline Test")
            .master("local[2]")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def setUp(self):
        temp_dir = TemporaryDirectory()
        self.addCleanup(temp_dir.cleanup)
        self.base_path = Path(temp_dir.name)

    def test_01_successfull_read(self):
        orders = [
            {
                "id": "ORD001",
                "currency": "MXN",
                "total_amount": "1000.00",
                "transactions": {
                    "payments": [
                        {
                            "id": "PAY001",
                            "amount": "600.00"
                        },
                        {
                            "id": "PAY002",
                            "amount": "400.00"
                        }
                    ]
                }
            }
        ]
        path = self.base_path / "orders.json"
        serialized = json.dumps(orders)
        path.write_text(data=serialized, encoding="utf-8")
        df = read_mercadopago_orders(spark=self.spark, raw_path=path)
        rows = df.collect()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["id"], "ORD001")
        self.assertEqual(rows[0]["currency"], "MXN")
        self.assertEqual(rows[0]["total_amount"], "1000.00")
        self.assertEqual(len(rows[0]["transactions"]["payments"]), 2)

    def test_02_empty_extraction(self):
        path = self.base_path / "empty_orders.json"
        orders = json.dumps([])
        path.write_text(data=orders, encoding="utf-8")
        df = read_mercadopago_orders(spark=self.spark, raw_path=path)
        self.assertEqual(df.count(), 0)
        self.assertEqual(df.schema, MERCADOPAGO_ORDER_SCHEMA)

    def test_03_schema_consistency(self):
        orders = [
            {
                "id": "ORD002",
                "currency": "MXN",
                "total_amount": "500.00"
            }
        ]

        path = self.base_path / "orders.json"
        serialized = json.dumps(orders)
        path.write_text(data=serialized, encoding="utf-8")

        df = read_mercadopago_orders(
            spark=self.spark,
            raw_path=str(path)
        )
        rows = df.collect()

        self.assertEqual(df.schema, MERCADOPAGO_ORDER_SCHEMA)
        self.assertEqual(len(rows), 1)
        self.assertIsNone(rows[0]["transactions"])

    def test_04_missing_file(self):
        path = self.base_path / "missing_order.json"

        with self.assertRaises(AnalysisException):
            read_mercadopago_orders(
                spark=self.spark,
                raw_path=path
            )

    def test_05_malformed_json(self):
        path = self.base_path / "malformed.json"
        malformed = '[{"id": "ORD001", "total_amount": }]'
        path.write_text(data=malformed, encoding="utf-8")

        with self.assertRaises(Py4JJavaError):
            df = read_mercadopago_orders(
                spark=self.spark,
                raw_path=path
            )
            df.collect()

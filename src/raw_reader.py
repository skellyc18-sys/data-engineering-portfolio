from pathlib import Path

from pyspark.sql import SparkSession, DataFrame

from src.mercadopago_schema import MERCADOPAGO_ORDER_SCHEMA


def read_mercadopago_orders(
    spark: SparkSession,
    raw_path: str | Path
) -> DataFrame:
    return (
        spark.read
        .schema(MERCADOPAGO_ORDER_SCHEMA)
        .option("multiLine", "true")
        .option("mode", "FAILFAST")
        .json(str(raw_path))
    )

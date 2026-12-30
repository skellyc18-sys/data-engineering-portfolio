from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def transform_orders(
        raw_df: DataFrame,
        merchant_id: str,
        source_id: str,
        batch_id: str
) -> DataFrame:
    orders_df = raw_df.select(
        F.col("id").alias("source_order_id"),
        "external_reference",
        "currency",
        "total_amount",
        "total_paid_amount",
        F.col("created_date").alias("created_at"),
        F.col("last_updated_date").alias("updated_at"),
        F.col("status").alias("order_status"),
        F.col("status_detail").alias("order_status_detail")
    )
    return add_batch_metadata(orders_df, merchant_id, source_id, batch_id)


def transform_payments(
        raw_df: DataFrame,
        merchant_id: str,
        source_id: str,
        batch_id: str
) -> DataFrame:
    exploded_df = raw_df.select(
        F.col("id").alias("source_order_id"),
        "currency",
        F.explode("transactions.payments").alias("payment")
    )
    exploded_df = exploded_df.filter(
        F.col("payment").isNotNull()
    )
    payments_df = exploded_df.select(
        "source_order_id",
        F.col("payment.id").alias("source_payment_id"),
        "currency",
        "payment.amount",
        "payment.paid_amount",
        "payment.reference_id",
        F.col("payment.status").alias("payment_status"),
        F.col("payment.status_detail").alias("payment_status_detail"),
        F.col("payment.payment_method.id").alias("payment_method_id"),
        F.col("payment.payment_method.type").alias("payment_method_type"),
        "payment.payment_method.installments"
    )
    return add_batch_metadata(payments_df, merchant_id, source_id, batch_id)


def add_batch_metadata(
        input_df: DataFrame,
        merchant_id: str,
        source_id: str,
        batch_id: str
) -> DataFrame:
    return input_df.withColumns({
        "merchant_id": F.lit(merchant_id),
        "source_id": F.lit(source_id),
        "batch_id": F.lit(batch_id)
    })
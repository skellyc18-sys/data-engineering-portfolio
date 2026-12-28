from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    ArrayType
)

PAYMENT_METHOD_SCHEMA = StructType([
    StructField("id", StringType(), nullable=True),
    StructField("installments", LongType(), nullable=True),
    StructField("type", StringType(), nullable=True)
])
PAYMENT_SCHEMA = StructType([
    StructField("id", StringType(), nullable=True),
    StructField("amount", StringType(), nullable=True),
    StructField("paid_amount", StringType(), nullable=True),
    StructField("reference_id", StringType(), nullable=True),
    StructField("status", StringType(), nullable=True),
    StructField("status_detail", StringType(), nullable=True),
    StructField("payment_method", PAYMENT_METHOD_SCHEMA, nullable=True)
])
TRANSACTIONS_SCHEMA = StructType([
    StructField(
        "payments",
        ArrayType(PAYMENT_SCHEMA, containsNull=True),
        nullable=True
    )
])
MERCADOPAGO_ORDER_SCHEMA = StructType([
    StructField("id", StringType(), nullable=True),
    StructField("external_reference", StringType(), nullable=True),
    StructField("currency", StringType(), nullable=True),
    StructField("total_amount", StringType(), nullable=True),
    StructField("total_paid_amount", StringType(), nullable=True),
    StructField("created_date", StringType(), nullable=True),
    StructField("last_updated_date", StringType(), nullable=True),
    StructField("status", StringType(), nullable=True),
    StructField("status_detail", StringType(), nullable=True),
    StructField("type", StringType(), nullable=True),
    StructField("capture_mode", StringType(), nullable=True),
    StructField("processing_mode", StringType(), nullable=True),
    StructField("transactions", TRANSACTIONS_SCHEMA, nullable=True)
])
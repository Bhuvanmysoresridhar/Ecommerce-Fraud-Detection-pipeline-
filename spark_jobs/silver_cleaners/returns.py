from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from silver_cleaners.common import (
    add_quality_columns,
    cleaned_lower,
    cleaned_str,
    keep_audit_columns,
    money_to_double,
    normalized_id,
    parse_timestamp,
    standard_category,
    string_to_bool,
)


def clean_returns(df: DataFrame) -> DataFrame:
    audit = keep_audit_columns(df)
    cleaned = df.select(
        normalized_id("return_id").alias("return_id"),
        normalized_id("order_id").alias("order_id"),
        normalized_id("customer_id").alias("customer_id"),
        normalized_id("product_id").alias("product_id"),
        standard_category("product_category").alias("product_category"),
        money_to_double("declared_value_usd").alias("declared_value_usd"),
        parse_timestamp("return_ts").alias("return_ts"),
        cleaned_lower("return_reason").alias("return_reason"),
        string_to_bool("is_fraud_sim").alias("is_fraud_sim"),
        cleaned_str("return_ts_bad").alias("return_ts_bad"),
        *[F.col(col_name) for col_name in audit],
    )

    cleaned = cleaned.withColumn(
        "declared_value_usd",
        F.when(F.col("declared_value_usd") < 0, F.lit(None)).otherwise(F.col("declared_value_usd")),
    )

    return add_quality_columns(cleaned, ["return_id", "customer_id"]).dropDuplicates(["return_id"])

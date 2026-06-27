from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from silver_cleaners.common import (
    add_quality_columns,
    cleaned_lower,
    cleaned_str,
    keep_audit_columns,
    normalized_id,
    numeric_to_int,
    parse_timestamp,
    standard_warehouse_location,
)


def clean_warehouse_scans(df: DataFrame) -> DataFrame:
    audit = keep_audit_columns(df)
    cleaned = df.select(
        cleaned_str("scan_id").alias("scan_id"),
        normalized_id("return_id").alias("return_id"),
        cleaned_lower("scan_type").alias("scan_type"),
        numeric_to_int("weight_g").alias("weight_g"),
        normalized_id("barcode").alias("barcode"),
        parse_timestamp("scan_ts").alias("scan_ts"),
        standard_warehouse_location("location").alias("location"),
        *[F.col(col_name) for col_name in audit],
    )

    cleaned = cleaned.withColumn(
        "weight_g",
        F.when(F.col("weight_g") < 0, F.lit(None)).otherwise(F.col("weight_g")),
    )

    cleaned = cleaned.dropDuplicates()

    audit_aggregations = [
        F.first(col_name, ignorenulls=True).alias(col_name)
        for col_name in audit
    ]

    cleaned = cleaned.groupBy("return_id").agg(
        F.first(F.when(F.col("scan_type") == "outbound", F.col("scan_id")), ignorenulls=True).alias("outbound_scan_id"),
        F.first(F.when(F.col("scan_type") == "return", F.col("scan_id")), ignorenulls=True).alias("return_scan_id"),
        F.first(F.when(F.col("scan_type") == "outbound", F.col("weight_g")), ignorenulls=True).alias("outbound_weight_g"),
        F.first(F.when(F.col("scan_type") == "return", F.col("weight_g")), ignorenulls=True).alias("return_weight_g"),
        F.first(F.when(F.col("scan_type") == "outbound", F.col("barcode")), ignorenulls=True).alias("outbound_barcode"),
        F.first(F.when(F.col("scan_type") == "return", F.col("barcode")), ignorenulls=True).alias("return_barcode"),
        F.first(F.when(F.col("scan_type") == "outbound", F.col("scan_ts")), ignorenulls=True).alias("outbound_scan_ts"),
        F.first(F.when(F.col("scan_type") == "return", F.col("scan_ts")), ignorenulls=True).alias("return_scan_ts"),
        F.first(F.when(F.col("scan_type") == "outbound", F.col("location")), ignorenulls=True).alias("outbound_location"),
        F.first(F.when(F.col("scan_type") == "return", F.col("location")), ignorenulls=True).alias("return_location"),
        F.count("*").cast("int").alias("scan_event_count"),
        *audit_aggregations,
    )

    cleaned = (
        cleaned
        .withColumn("outbound_weight_g", F.col("outbound_weight_g").cast("int"))
        .withColumn("return_weight_g", F.col("return_weight_g").cast("int"))
        .withColumn(
            "has_both_weights",
            F.col("outbound_weight_g").isNotNull() & F.col("return_weight_g").isNotNull(),
        )
        .withColumn(
            "weight_difference_g",
            F.when(F.col("has_both_weights"), F.col("return_weight_g") - F.col("outbound_weight_g")).otherwise(F.lit(None)),
        )
        .withColumn(
            "weight_difference_abs_g",
            F.when(F.col("has_both_weights"), F.abs(F.col("weight_difference_g"))).otherwise(F.lit(None)),
        )
    )

    return add_quality_columns(cleaned, ["return_id"])

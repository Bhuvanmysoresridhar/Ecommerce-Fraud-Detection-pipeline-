from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from silver_cleaners.common import (
    add_quality_columns,
    cleaned_lower,
    cleaned_str,
    keep_audit_columns,
    location_city,
    location_state,
    normalize_tracking_number,
    normalized_id,
    parse_timestamp,
    standard_carrier,
)


def clean_courier_events(df: DataFrame) -> DataFrame:
    audit = keep_audit_columns(df)
    cleaned = df.select(
        cleaned_str("courier_event_id").alias("courier_event_id"),
        normalized_id("return_id").alias("return_id"),
        cleaned_lower("event_type").alias("event_type"),
        standard_carrier("carrier").alias("carrier"),
        normalize_tracking_number("tracking_number").alias("tracking_number"),
        parse_timestamp("event_ts").alias("event_ts"),
        location_city("location").alias("location_city"),
        location_state("location").alias("location_state"),
        *[F.col(col_name) for col_name in audit],
    )

    return add_quality_columns(cleaned, ["courier_event_id", "return_id"]).dropDuplicates(["courier_event_id"])

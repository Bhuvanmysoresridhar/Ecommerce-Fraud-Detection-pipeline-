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
    standard_channel,
)


def clean_support_chats(df: DataFrame) -> DataFrame:
    audit = keep_audit_columns(df)
    cleaned = df.select(
        cleaned_str("event_id").alias("event_id"),
        normalized_id("return_id").alias("return_id"),
        normalized_id("customer_id").alias("customer_id"),
        cleaned_str("message").alias("message"),
        cleaned_str("agent_reply").alias("agent_reply"),
        cleaned_lower("sentiment_hint").alias("sentiment_hint"),
        parse_timestamp("chat_ts").alias("chat_ts"),
        standard_channel("channel").alias("channel"),
        numeric_to_int("turn_count").alias("turn_count"),
        *[F.col(col_name) for col_name in audit],
    )

    return add_quality_columns(cleaned, ["event_id", "return_id"]).dropDuplicates(["event_id"])

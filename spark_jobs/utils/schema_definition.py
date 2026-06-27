"""
spark_jobs/utils/schema_definitions.py

All schemas defined in one place.
Every Spark job imports schemas from here.

Two types of schemas:
  KAFKA schemas  — used when reading raw JSON from Kafka topics
                   must match exactly what the producer sends
                   all fields StringType because CSV data is messy
                   Silver job does the type casting

  DELTA schemas  — used when reading Silver/Gold Delta tables
                   proper types after Silver cleaning
"""

from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType, DoubleType,
    BooleanType, TimestampType, ArrayType,
    LongType
)


# ─────────────────────────────────────────────
# KAFKA SCHEMAS
# All fields are StringType intentionally.
#
# Why StringType for everything?
# The CSV data is messy. Values like weight_g
# can be "450", "450g", "-382", or None.
# If we declare weight_g as IntegerType here,
# Spark will set "450g" to null silently.
# We keep everything as String and let the
# Silver job handle casting with proper logic.
# ─────────────────────────────────────────────

CUSTOMER_KAFKA_SCHEMA = StructType([
    StructField("customer_id",          StringType(), True),
    StructField("full_name",            StringType(), True),
    StructField("email",                StringType(), True),
    StructField("phone",                StringType(), True),
    StructField("age",                  StringType(), True),
    StructField("gender",               StringType(), True),
    StructField("account_tier",         StringType(), True),
    StructField("country",              StringType(), True),
    StructField("city",                 StringType(), True),
    StructField("state",                StringType(), True),
    StructField("zip_code",             StringType(), True),
    StructField("account_created_at",   StringType(), True),
    StructField("last_login_at",        StringType(), True),
    StructField("account_status",       StringType(), True),
    StructField("lifetime_spend_usd",   StringType(), True),
    StructField("prior_complaints",     StringType(), True),
    StructField("preferred_contact",    StringType(), True),
    StructField("is_verified",          StringType(), True),
])

ORDER_KAFKA_SCHEMA = StructType([
    StructField("order_id",             StringType(), True),
    StructField("customer_id",          StringType(), True),
    StructField("product_id",           StringType(), True),
    StructField("product_name",         StringType(), True),
    StructField("product_category",     StringType(), True),
    StructField("declared_value_usd",   StringType(), True),
    StructField("order_ts",             StringType(), True),
    StructField("shipping_address",     StringType(), True),
    StructField("payment_method",       StringType(), True),
])

RETURN_KAFKA_SCHEMA = StructType([
    StructField("return_id",            StringType(), True),
    StructField("order_id",             StringType(), True),
    StructField("customer_id",          StringType(), True),
    StructField("product_id",           StringType(), True),
    StructField("product_category",     StringType(), True),
    StructField("declared_value_usd",   StringType(), True),
    StructField("return_ts",            StringType(), True),
    StructField("return_reason",        StringType(), True),
    StructField("is_fraud_sim",         StringType(), True),
    StructField("return_ts_bad",        StringType(), True),
])

SCAN_KAFKA_SCHEMA = StructType([
    StructField("scan_id",              StringType(), True),
    StructField("return_id",            StringType(), True),
    StructField("scan_type",            StringType(), True),
    StructField("weight_g",             StringType(), True),
    StructField("barcode",              StringType(), True),
    StructField("scan_ts",              StringType(), True),
    StructField("location",             StringType(), True),
])

CHAT_KAFKA_SCHEMA = StructType([
    StructField("event_id",             StringType(), True),
    StructField("return_id",            StringType(), True),
    StructField("customer_id",          StringType(), True),
    StructField("message",              StringType(), True),
    StructField("agent_reply",          StringType(), True),
    StructField("sentiment_hint",       StringType(), True),
    StructField("chat_ts",              StringType(), True),
    StructField("channel",              StringType(), True),
    StructField("turn_count",           StringType(), True),
])

COURIER_KAFKA_SCHEMA = StructType([
    StructField("courier_event_id",     StringType(), True),
    StructField("return_id",            StringType(), True),
    StructField("event_type",           StringType(), True),
    StructField("carrier",              StringType(), True),
    StructField("tracking_number",      StringType(), True),
    StructField("event_ts",             StringType(), True),
    StructField("location",             StringType(), True),
])


# ─────────────────────────────────────────────
# Topic → Schema mapping
# Used by bronze_job.py to know which schema
# to apply when reading each topic
# ─────────────────────────────────────────────

TOPIC_SCHEMA_MAP = {
    "customers":        CUSTOMER_KAFKA_SCHEMA,
    "orders":           ORDER_KAFKA_SCHEMA,
    "returns":          RETURN_KAFKA_SCHEMA,
    "warehouse-scans":  SCAN_KAFKA_SCHEMA,
    "support-chats":    CHAT_KAFKA_SCHEMA,
    "courier-events":   COURIER_KAFKA_SCHEMA,
}

# ─────────────────────────────────────────────
# Topic → Bronze table name mapping
# Used by bronze_job.py to know where to write
# ─────────────────────────────────────────────

TOPIC_TABLE_MAP = {
    "customers":        "customers_raw",
    "orders":           "orders_raw",
    "returns":          "returns_raw",
    "warehouse-scans":  "warehouse_scans_raw",
    "support-chats":    "support_chats_raw",
    "courier-events":   "courier_events_raw",
}
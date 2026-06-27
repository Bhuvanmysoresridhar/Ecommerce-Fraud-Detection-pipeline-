"""
spark_jobs/csv_to_kafka_job.py

Reads all six messy CSV files using Spark
and writes every row as a JSON message to
the correct Kafka topic.

This replaces a plain Python producer entirely.
Everything runs inside Spark — distributed,
fault tolerant, schema enforced.

Flow:
  dataset/orders_raw.csv
          │
          ▼
  Spark reads CSV with schema
  converts each row → JSON string
          │
          ▼
  writes to Kafka topic: orders
          │
          ▼
  bronze_job.py reads from Kafka

Why spark.read not spark.readStream?
  CSV is a bounded finite source.
  It has a start and an end.
  spark.read reads it completely then stops.
  spark.readStream would watch the folder
  forever waiting for new files — not what
  we want here.

Submit:
  spark-submit \\
    --master spark://spark-master:7077 \\
    --packages \\
      org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,\\
      org.apache.hadoop:hadoop-aws:3.3.4 \\
    /opt/spark_jobs/csv_to_kafka_job.py
"""

import sys
import os

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import functions as F
from utils.SparkSession import get_spark_session
from utils.schema_definition import (
    CUSTOMER_KAFKA_SCHEMA,
    ORDER_KAFKA_SCHEMA,
    RETURN_KAFKA_SCHEMA,
    SCAN_KAFKA_SCHEMA,
    CHAT_KAFKA_SCHEMA,
    COURIER_KAFKA_SCHEMA,
)

# ─────────────────────────────────────────────
# Config
# ─────────────────────────────────────────────

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
DATASET_PATH    = os.getenv(
    "DATASET_PATH",
    os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "dataset"))
)

# topic → (csv filename, schema)
TOPIC_CONFIG = {
    "customers":        ("customers_raw.csv",       CUSTOMER_KAFKA_SCHEMA),
    "orders":           ("orders_raw.csv",           ORDER_KAFKA_SCHEMA),
    "returns":          ("returns_raw.csv",           RETURN_KAFKA_SCHEMA),
    "warehouse-scans":  ("warehouse_scans_raw.csv",  SCAN_KAFKA_SCHEMA),
    "support-chats":    ("support_chats_raw.csv",    CHAT_KAFKA_SCHEMA),
    "courier-events":   ("courier_events_raw.csv",   COURIER_KAFKA_SCHEMA),
}

# produce in this order
# customers first so joins work in Bronze/Silver
PRODUCE_ORDER = [
    "customers",
    "orders",
    "returns",
    "warehouse-scans",
    "support-chats",
    "courier-events",
]

# ─────────────────────────────────────────────
# Session
# ─────────────────────────────────────────────

spark = get_spark_session("fraud-csv-to-kafka")

print("\n" + "═" * 60)
print("  CSV → Kafka Producer (Spark)")
print("═" * 60)
print(f"\n  Kafka broker : {KAFKA_BOOTSTRAP}")
print(f"  Dataset path : {DATASET_PATH}")
print(f"  Topics       : {len(TOPIC_CONFIG)}")


# ─────────────────────────────────────────────
# Core function
# ─────────────────────────────────────────────

def csv_to_kafka(topic: str, filename: str, schema) -> int:
    """
    Reads one CSV file and writes every row to one Kafka topic.

    Steps:
      1. Read CSV with Spark — dtype=str equivalent via schema
      2. Replace null representations with actual nulls
      3. Convert each row to a JSON string using to_json()
      4. Write JSON strings to Kafka as the value column

    Args:
        topic    : Kafka topic name to write to
        filename : CSV filename inside DATASET_PATH
        schema   : StructType schema for the CSV

    Returns:
        Number of rows written
    """
    filepath = f"{DATASET_PATH}/{filename}"
    print(f"\n  [{topic}]")
    print(f"    reading  : {filename}")

    # ── Step 1: Read CSV ──────────────────────────────────────────────
    # mode=PERMISSIVE means bad rows get nulls instead of failing
    # columnNameOfCorruptRecord captures unparseable rows separately
    df = (
        spark.read
        .format("csv")
        .option("header", "true")
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .schema(schema)
        .load(filepath)
    )

    # ── Step 2: Replace common null representations ───────────────────
    # CSV files have many ways to represent null:
    # empty string, "nan", "NULL", "None" etc.
    # We standardize all of them to actual null
    # before sending to Kafka
    null_values = ["", "nan", "NaN", "NULL", "null", "None", "N/A", "NA"]

    for col_name in df.columns:
        if col_name == "_corrupt_record":
            continue
        df = df.withColumn(
            col_name,
            F.when(
                F.col(col_name).isin(null_values),
                F.lit(None)
            ).otherwise(F.col(col_name))
        )

    # ── Step 3: Drop corrupt record column if it exists ───────────────
    if "_corrupt_record" in df.columns:
        corrupt_df = df.filter(F.col("_corrupt_record").isNotNull())
        corrupt_count = corrupt_df.count()

        if corrupt_count > 0:
            print(f"    corrupt rows → quarantine : {corrupt_count:,}")
            (
                corrupt_df
                .select(
                    F.col("_corrupt_record").alias("raw_value"),
                    F.lit(topic).alias("source_topic"),
                    F.lit(filename).alias("source_file"),
                    F.current_timestamp().alias("quarantined_at"),
                )
                .write.format("delta")
                .mode("append")
                .save(f"s3a://fraud-detection/quarantine/{topic}/")
            )

        df = df.filter(F.col("_corrupt_record").isNull()).drop("_corrupt_record")


    # ── Step 4: Convert each row to JSON string ───────────────────────
    # to_json(struct(*)) converts the entire row to a JSON string
    # Kafka expects the value column to be string or bytes
    # key column is optional — we do not set it (Kafka assigns partition)
    kafka_df = df.select(
        F.to_json(F.struct(*df.columns)).alias("value")
    )

    # ── Step 5: Write to Kafka ────────────────────────────────────────
    # df.write (not writeStream) because CSV is a finite source
    # Spark reads it completely then writes all rows to Kafka at once
    row_count = kafka_df.count()

    (
        kafka_df.write
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("topic", topic)
        # wait for broker acknowledgement before moving to next batch
        .option("kafka.acks", "all")
        .save()
    )

    print(f"    rows sent : {row_count:,}")
    return row_count


# ─────────────────────────────────────────────
# Main — produce all topics in order
# ─────────────────────────────────────────────

print("\n  Sending data to Kafka topics...\n")

results      = {}
total_sent   = 0
total_errors = 0

for topic in PRODUCE_ORDER:
    filename, schema = TOPIC_CONFIG[topic]
    try:
        count = csv_to_kafka(topic, filename, schema)
        results[topic] = {"count": count, "status": "OK"}
        total_sent += count
    except Exception as e:
        print(f"    ERROR: {e}")
        results[topic] = {"count": 0, "status": f"FAILED: {e}"}
        total_errors += 1

# ─────────────────────────────────────────────
# Summary
# ─────────────────────────────────────────────

print("\n" + "═" * 60)
print("  SUMMARY")
print("═" * 60)
print(f"\n  {'Topic':<22}  {'Rows':>8}  Status")
print(f"  {'-'*22}  {'-'*8}  {'-'*10}")

for topic in PRODUCE_ORDER:
    r = results[topic]
    print(f"  {topic:<22}  {r['count']:>8,}  {r['status']}")

print(f"  {'-'*22}  {'-'*8}")
print(f"  {'TOTAL':<22}  {total_sent:>8,}")

if total_errors == 0:
    print("""
  All topics populated successfully.

  Next step — run Bronze streaming job:
    spark-submit \\
      --master spark://spark-master:7077 \\
      --packages \\
        io.delta:delta-spark_2.12:3.0.0,\\
        org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,\\
        org.apache.hadoop:hadoop-aws:3.3.4 \\
      /opt/spark_jobs/bronze_job.py

  Verify in Kafka UI → http://localhost:8080
""")
else:
    print(f"\n  {total_errors} topic(s) failed. Fix errors before running Bronze.")

spark.stop()

"""
spark_jobs/bronze_job.py

Reads all six Kafka topics using Spark Structured Streaming
and writes raw Delta tables to MinIO.

This is the first layer of the lakehouse.
Bronze never cleans, transforms, or filters data.
It is a faithful copy of exactly what Kafka received.

Why Bronze never cleans:
  - Safety net: if Silver has a bug you can reprocess from Bronze
  - Audit trail: raw data preserved exactly as received
  - Schema evolution: new fields in Kafka are captured automatically

Flow:
  Kafka topics (6)
        │  Spark Structured Streaming reads continuously
        │  micro-batch every 30 seconds
        ▼
  parse JSON value column using schema
  add Kafka metadata columns (offset, partition, timestamp)
  add ingested_at timestamp
        │
        ▼
  write to Delta tables on MinIO (append only)
  checkpoint tracks offsets — restarts resume from last position

Submit:
  spark-submit \\
    --master spark://spark-master:7077 \\
    --packages \\
      io.delta:delta-spark_2.12:3.0.0,\\
      org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,\\
      org.apache.hadoop:hadoop-aws:3.3.4 \\
    /opt/spark_jobs/bronze_job.py
"""

import sys
import os

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from utils.SparkSession import get_spark_session
from utils.schema_definition import TOPIC_SCHEMA_MAP, TOPIC_TABLE_MAP
from utils.deltahelpers import write_bronze_stream, checkpoint_path

# ─────────────────────────────────────────────
# Config
# ─────────────────────────────────────────────

KAFKA_BOOTSTRAP     = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TRIGGER_SECONDS     = 30
MAX_OFFSETS_TRIGGER = 5000

# ─────────────────────────────────────────────
# Session
# ─────────────────────────────────────────────

spark = get_spark_session("fraud-bronze-ingestion")

print("\n" + "═" * 60)
print("  Bronze Ingestion — Spark Structured Streaming")
print("═" * 60)
print(f"\n  Kafka broker         : {KAFKA_BOOTSTRAP}")
print(f"  Micro-batch interval : every {TRIGGER_SECONDS}s")
print(f"  Max offsets/trigger  : {MAX_OFFSETS_TRIGGER:,} per topic")
print(f"  Topics               : {list(TOPIC_SCHEMA_MAP.keys())}")


# ─────────────────────────────────────────────
# Core function — one per Kafka topic
# ─────────────────────────────────────────────

def read_kafka_topic(topic: str, schema: StructType):
    """
    Reads one Kafka topic as a Spark Structured Streaming DataFrame.

    What each Kafka message looks like before parsing:
      key       : bytes (we don't use this)
      value     : bytes — JSON string of the actual data row
      topic     : string — topic name
      partition : int   — which partition (0, 1, or 2)
      offset    : long  — position within partition
      timestamp : timestamp — when message was written to Kafka

    After .load() we get all these columns.
    We parse the value column from JSON using the schema.

    Args:
        topic  : Kafka topic name to subscribe to
        schema : StructType defining the JSON structure

    Returns:
        Parsed streaming DataFrame with data columns + metadata
    """

    # ── Step 1: Read raw Kafka stream ─────────────────────────────────
    raw_df = (
        spark
        .readStream
        .format("kafka")

        # broker address — internal Docker network
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)

        # which topic to subscribe to
        .option("subscribe", topic)

        # where to start reading
        # "earliest" only applies on very first run when
        # no checkpoint exists yet
        # after first run checkpoint takes over completely
        # and this option is ignored
        .option("startingOffsets", "earliest")

        # max messages to read per micro-batch per partition
        # 5000 across 3 partitions = up to 15000 rows per batch
        # prevents memory spikes on local machine
        .option("maxOffsetsPerTrigger", MAX_OFFSETS_TRIGGER)

        # do not fail if Kafka deletes old messages
        # (can happen if retention period expires)
        .option("failOnDataLoss", "false")

        .load()
    )

    # ── Step 2: Parse JSON value column ──────────────────────────────
    # raw_df.value is bytes — cast to string first
    # from_json parses the JSON string using our schema
    # corrupted JSON rows get null values (PERMISSIVE equivalent)
    parsed_df = (
        raw_df
        .select(
            # parse the JSON payload into typed columns
            F.from_json(
                F.col("value").cast("string"),
                schema
            ).alias("data"),

            # keep Kafka metadata for auditing and debugging
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
        )
        # flatten data struct into individual columns
        .select(
            "data.*",
            "kafka_topic",
            "kafka_partition",
            "kafka_offset",
            "kafka_timestamp",
        )
        # add ingestion timestamp
        # this tells us when Spark processed the message
        # different from kafka_timestamp which is when it was produced
        .withColumn("ingested_at", F.current_timestamp())
    )
    
    return parsed_df


def start_bronze_stream(topic: str, schema: StructType) -> object:
    """
    Reads one Kafka topic and starts a streaming write
    to the corresponding Bronze Delta table.

    Args:
        topic  : Kafka topic name
        schema : StructType for parsing JSON

    Returns:
        StreamingQuery — the running streaming query
    """
    table_name = TOPIC_TABLE_MAP[topic]

    print(f"\n  Starting stream: [{topic}] → [{table_name}]")

    parsed_df = read_kafka_topic(topic, schema)

    query = write_bronze_stream(
        df             = parsed_df,
        table_name     = table_name,
        trigger_seconds = TRIGGER_SECONDS,
    )
    
    return query


# ─────────────────────────────────────────────
# Start all six streaming queries
# one per Kafka topic, all run simultaneously
# ─────────────────────────────────────────────

print("\n  Starting streaming queries...\n")

active_queries = []

for topic, schema in TOPIC_SCHEMA_MAP.items():
    query = start_bronze_stream(topic, schema)
    active_queries.append(query)

print(f"\n  {len(active_queries)} streaming queries running")
print("\n  Monitoring:")
print("    Spark UI  → http://localhost:8181")
print("    MinIO UI  → http://localhost:9001")
print("              → bucket: fraud-detection/bronze/")
print("\n  Bronze tables being written:")

for topic, table_name in TOPIC_TABLE_MAP.items():
    print(f"    [{topic}] → bronze/{table_name}")

print("\n  Waiting for data... (Ctrl+C to stop)\n")


# ─────────────────────────────────────────────
# Progress monitoring
# prints status of all queries every 60 seconds
# ─────────────────────────────────────────────

import time

try:
    while True:
        time.sleep(60)

        print("\n" + "─" * 50)
        print(f"  Status check — {time.strftime('%H:%M:%S')}")
        print("─" * 50)

        all_active = True
        for q in active_queries:
            status = q.status

            # lastProgress has batch stats if available
            progress = q.lastProgress
            if progress:
                rows_in  = progress.get("numInputRows", 0)
                batch_id = progress.get("batchId", "?")
                print(
                    f"  {q.name or 'query':<30}"
                    f"  batch={batch_id}"
                    f"  rows_this_batch={rows_in:,}"
                )
            else:
                print(f"  {status.get('message', 'initializing...')}")

            if not q.isActive:
                print(f"  WARNING: query stopped — {q.exception()}")
                all_active = False

        if not all_active:
            print("\n  One or more queries stopped. Check logs above.")
            break

except KeyboardInterrupt:
    print("\n  Stopping all streaming queries...")
    for q in active_queries:
        q.stop()
    print("  All queries stopped.")

finally:
    spark.stop()
    print("  SparkSession closed.")
    print("""
  Bronze layer complete.

  Next step — run Silver job:
    spark-submit \\
      --master spark://spark-master:7077 \\
      --packages \\
        io.delta:delta-spark_2.12:3.0.0,\\
        org.apache.hadoop:hadoop-aws:3.3.4 \\
      /opt/spark_jobs/silver_job.py
""")

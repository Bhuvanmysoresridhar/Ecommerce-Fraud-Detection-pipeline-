"""
spark_jobs/utils/delta_helpers.py

Helper functions for reading and writing Delta tables.
Every Spark job imports from here instead of repeating
.format("delta").load(path) everywhere.

Why this exists:
  bronze_job writes to Bronze
  silver_job reads Bronze writes Silver
  gold_job reads Silver writes Gold
  All use the same base paths and same write options.
  One change here propagates everywhere.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming import StreamingQuery

# ─────────────────────────────────────────────
# Base paths on MinIO
# All Delta tables live under these prefixes
# ─────────────────────────────────────────────

BRONZE_BASE     = "s3a://fraud-detection/bronze"
SILVER_BASE     = "s3a://fraud-detection/silver"
GOLD_BASE       = "s3a://fraud-detection/gold"
QUARANTINE_BASE = "s3a://fraud-detection/quarantine"
CHECKPOINT_BASE = "s3a://fraud-detection/checkpoints"


# ─────────────────────────────────────────────
# Path builders
# ─────────────────────────────────────────────

def bronze_path(table_name: str) -> str:
    return f"{BRONZE_BASE}/{table_name}"

def silver_path(table_name: str) -> str:
    return f"{SILVER_BASE}/{table_name}"

def gold_path(table_name: str) -> str:
    return f"{GOLD_BASE}/{table_name}"

def quarantine_path(layer: str, table_name: str) -> str:
    return f"{QUARANTINE_BASE}/{layer}/{table_name}"

def checkpoint_path(layer: str, table_name: str) -> str:
    return f"{CHECKPOINT_BASE}/{layer}/{table_name}"


# ─────────────────────────────────────────────
# Batch readers
# Used by Silver and Gold jobs
# ─────────────────────────────────────────────

def read_bronze(spark: SparkSession, table_name: str) -> DataFrame:
    """
    Reads a Bronze Delta table as a batch DataFrame.
    Used by silver_job.py.
    """
    path = bronze_path(table_name)
    print(f"  [READ] Bronze → {path}")
    return spark.read.format("delta").load(path)


def read_silver(spark: SparkSession, table_name: str) -> DataFrame:
    """
    Reads a Silver Delta table as a batch DataFrame.
    Used by gold_layer_job.py.
    """
    path = silver_path(table_name)
    print(f"  [READ] Silver → {path}")
    return spark.read.format("delta").load(path)


def read_gold(spark: SparkSession, table_name: str) -> DataFrame:
    """
    Reads a Gold Delta table as a batch DataFrame.
    Used by validation jobs.
    """
    path = gold_path(table_name)
    print(f"  [READ] Gold → {path}")
    return spark.read.format("delta").load(path)


# ─────────────────────────────────────────────
# Batch writers
# Used by Silver and Gold jobs
# ─────────────────────────────────────────────

def write_silver(
    df: DataFrame,
    table_name: str,
    mode: str = "overwrite",
    partition_by: list = None,
) -> None:
    """
    Writes a DataFrame to a Silver Delta table.

    Args:
        df          : DataFrame to write
        table_name  : table name under silver/
        mode        : overwrite (default) or append
        partition_by: optional list of columns to partition by
    """
    path = silver_path(table_name)
    print(f"  [WRITE] Silver → {path}  mode={mode}")

    writer = (
        df.write
        .format("delta")
        .mode(mode)
        .option("overwriteSchema", "true")
    )

    if partition_by:
        writer = writer.partitionBy(*partition_by)

    writer.save(path)
    print(f"  [WRITE] Done → {table_name}")


def write_gold(
    df: DataFrame,
    table_name: str,
    mode: str = "overwrite",
    partition_by: list = None,
) -> None:
    """
    Writes a DataFrame to a Gold Delta table.

    Args:
        df          : DataFrame to write
        table_name  : table name under gold/
        mode        : overwrite (default) or append
        partition_by: optional list of columns to partition by
    """
    path = gold_path(table_name)
    print(f"  [WRITE] Gold → {path}  mode={mode}")

    writer = (
        df.write
        .format("delta")
        .mode(mode)
        .option("overwriteSchema", "true")
    )

    if partition_by:
        writer = writer.partitionBy(*partition_by)

    writer.save(path)
    print(f"  [WRITE] Done → {table_name}")


def write_quarantine(
    df: DataFrame,
    layer: str,
    table_name: str,
    mode: str = "overwrite",
    partition_by: list = None,
) -> None:
    """
    Writes rejected records to a quarantine Delta table.

    Args:
        df          : rejected records to write
        layer       : source layer that rejected the records, such as silver
        table_name  : table name under quarantine/<layer>/
        mode        : overwrite (default) or append
        partition_by: optional list of columns to partition by
    """
    path = quarantine_path(layer, table_name)
    print(f"  [WRITE] Quarantine → {path}  mode={mode}")

    writer = (
        df.write
        .format("delta")
        .mode(mode)
        .option("overwriteSchema", "true")
    )

    if partition_by:
        writer = writer.partitionBy(*partition_by)

    writer.save(path)
    print(f"  [WRITE] Done → quarantine/{layer}/{table_name}")


# ─────────────────────────────────────────────
# Streaming writer
# Used by bronze_job.py
# ─────────────────────────────────────────────

def write_bronze_stream(
    df: DataFrame,
    table_name: str,
    trigger_seconds: int = 30,
    partition_by: list = None,
) -> StreamingQuery:
    """
    Writes a streaming DataFrame to a Bronze Delta table.

    Key decisions:
      outputMode=append  → Bronze only ever grows, never overwrites
      checkpointLocation → tracks Kafka offsets so restarts resume
                           from where they stopped
      trigger            → process a micro-batch every N seconds

    Args:
        df              : streaming DataFrame from Kafka
        table_name      : table name under bronze/
        trigger_seconds : micro-batch interval in seconds
        partition_by    : optional partition columns

    Returns:
        StreamingQuery object — call .awaitTermination() on it
    """
    path       = bronze_path(table_name)
    checkpoint = checkpoint_path("bronze", table_name)

    print(f"  [STREAM] Bronze → {path}")
    print(f"  [STREAM] Checkpoint → {checkpoint}")
    print(f"  [STREAM] Trigger every {trigger_seconds}s")

    writer = (
        df.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint)
        .option("path", path)
        .trigger(processingTime=f"{trigger_seconds} seconds")
    )

    if partition_by:
        writer = writer.partitionBy(*partition_by)

    return writer.start()


# ─────────────────────────────────────────────
# Utility
# ─────────────────────────────────────────────

def table_exists(spark: SparkSession, path: str) -> bool:
    """
    Checks if a Delta table exists at the given path.
    Used by validation jobs to verify a layer ran successfully.
    """
    try:
        spark.read.format("delta").load(path).limit(1).count()
        return True
    except Exception:
        return False


def row_count(spark: SparkSession, path: str) -> int:
    """
    Returns the row count of a Delta table.
    Returns 0 if the table does not exist.
    """
    try:
        return spark.read.format("delta").load(path).count()
    except Exception:
        return 0

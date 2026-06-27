"""
spark_jobs/utils/spark_session.py

Single SparkSession factory.
Every Spark job imports get_spark_session() from here.
No job creates its own SparkSession directly.

Why this exists:
  If MinIO credentials change you update one file.
  If Delta version changes you update one file.
  All jobs automatically pick up the change.
"""

import os

from pyspark.sql import SparkSession


def get_spark_session(app_name: str) -> SparkSession:
    """
    Creates and returns a configured SparkSession.

    Configured for:
      - Delta Lake (read/write Delta tables)
      - MinIO     (S3-compatible local object store)
      - Kafka     (read/write Kafka topics)

    Args:
        app_name: name shown in Spark UI for this job

    Returns:
        SparkSession ready to use
    """

    spark = (
        SparkSession.builder
        .appName(app_name)

        # ── Delta Lake ────────────────────────────────────────────────
        # Required for Delta table read/write support
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension"
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )

        # ── MinIO (S3-compatible) ─────────────────────────────────────
        # MinIO is our local S3 — stores all Delta tables
        .config(
            "spark.hadoop.fs.s3a.endpoint",
            os.getenv("MINIO_ENDPOINT", "http://minio:9000")
        )
        .config(
            "spark.hadoop.fs.s3a.access.key",
            os.getenv("MINIO_ACCESS_KEY", "minioadmin")
        )
        .config(
            "spark.hadoop.fs.s3a.secret.key",
            os.getenv("MINIO_SECRET_KEY", "minioadmin")
        )
        # path style access required for MinIO
        # (unlike AWS S3 which uses virtual hosted style)
        .config(
            "spark.hadoop.fs.s3a.path.style.access",
            "true"
        )
        .config(
            "spark.hadoop.fs.s3a.impl",
            "org.apache.hadoop.fs.s3a.S3AFileSystem"
        )
        # Avoid native OpenSSL crashes in local Docker Desktop runs.
        .config(
            "spark.hadoop.fs.s3a.ssl.channel.mode",
            "default_jsse"
        )
        # faster S3A connection pool
        .config(
            "spark.hadoop.fs.s3a.connection.maximum",
            "100"
        )

        # ── Performance ───────────────────────────────────────────────
        # 4 shuffle partitions is right for local single-worker setup
        # increase to 200+ for production clusters
        .config("spark.sql.shuffle.partitions", "4")

        # ── Delta auto-optimize ───────────────────────────────────────
        # compacts small files written by streaming into larger ones
        # improves Silver/Gold read performance
        .config(
            "spark.databricks.delta.optimizeWrite.enabled",
            "true"
        )

        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark

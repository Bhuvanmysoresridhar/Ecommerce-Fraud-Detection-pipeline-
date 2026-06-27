"""
spark_jobs/silver_job.py

Reads Bronze Delta tables from MinIO, applies dataset-specific cleaning,
then writes curated Silver Delta tables.

Submit:
  spark-submit \\
    --master spark://spark-master:7077 \\
    --packages \\
      io.delta:delta-spark_2.12:3.0.0,\\
      org.apache.hadoop:hadoop-aws:3.3.4 \\
    /workspace/spark_jobs/silver_job.py
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import functions as F

from silver_cleaners import CLEANERS
from utils.SparkSession import get_spark_session
from utils.deltahelpers import read_bronze, write_quarantine, write_silver


BRONZE_TO_SILVER = {
    "customers_raw": "customers",
    "orders_raw": "orders",
    "returns_raw": "returns",
    "warehouse_scans_raw": "warehouse_scans",
    "support_chats_raw": "support_chats",
    "courier_events_raw": "courier_events",
}


def process_table(spark, bronze_table: str, silver_table: str) -> None:
    print(f"\n  [{bronze_table}] -> [{silver_table}]")

    bronze_df = read_bronze(spark, bronze_table)
    bronze_count = bronze_df.count()
    print(f"    Bronze rows : {bronze_count:,}")

    cleaned_df = CLEANERS[bronze_table](bronze_df)
    silver_df = cleaned_df.filter(F.col("is_valid_record"))
    quarantine_df = (
        cleaned_df
        .filter(~F.col("is_valid_record"))
        .withColumn("quarantine_layer", F.lit("silver"))
        .withColumn("quarantine_table", F.lit(silver_table))
        .withColumn(
            "quarantine_reason",
            F.concat(F.lit("missing required columns: "), F.concat_ws(", ", F.col("missing_required_columns"))),
        )
        .withColumn("quarantined_at", F.current_timestamp())
    )

    cleaned_count = cleaned_df.count()
    silver_count = silver_df.count()
    quarantine_count = quarantine_df.count()

    print(f"    Cleaned rows    : {cleaned_count:,}")
    print(f"    Silver rows     : {silver_count:,}")
    print(f"    Quarantine rows : {quarantine_count:,}")

    write_silver(silver_df, silver_table, mode="overwrite")
    write_quarantine(quarantine_df, "silver", silver_table, mode="overwrite")


def main() -> None:
    spark = get_spark_session("fraud-silver-cleaning")

    print("\n" + "=" * 60)
    print("  Silver Cleaning Job")
    print("=" * 60)

    try:
        for bronze_table, silver_table in BRONZE_TO_SILVER.items():
            process_table(spark, bronze_table, silver_table)

        print("\n" + "=" * 60)
        print("  Silver layer complete")
        print("=" * 60)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()

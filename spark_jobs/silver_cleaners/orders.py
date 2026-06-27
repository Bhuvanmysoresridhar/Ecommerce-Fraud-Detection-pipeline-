from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from silver_cleaners.common import (
    add_quality_columns,
    address_city,
    address_state,
    address_street,
    address_zip_code,
    cleaned_str,
    keep_audit_columns,
    money_to_double,
    normalized_id,
    parse_timestamp,
    standard_category,
    standard_payment_method,
)


def clean_orders(df: DataFrame) -> DataFrame:
    audit = keep_audit_columns(df)
    cleaned = df.select(
        normalized_id("order_id").alias("order_id"),
        normalized_id("customer_id").alias("customer_id"),
        normalized_id("product_id").alias("product_id"),
        cleaned_str("product_name").alias("product_name"),
        standard_category("product_category").alias("product_category"),
        money_to_double("declared_value_usd").alias("declared_value_usd"),
        parse_timestamp("order_ts").alias("order_ts"),
        address_street("shipping_address").alias("shipping_street"),
        address_city("shipping_address").alias("shipping_city"),
        address_state("shipping_address").alias("shipping_state"),
        address_zip_code("shipping_address").alias("shipping_zip_code"),
        standard_payment_method("payment_method").alias("payment_method"),
        *[F.col(col_name) for col_name in audit],
    )

    cleaned = cleaned.withColumn(
        "declared_value_usd",
        F.when(F.col("declared_value_usd") < 0, F.lit(None)).otherwise(F.col("declared_value_usd")),
    )

    category_rank = Window.partitionBy("product_id").orderBy(F.desc("category_count"), F.asc("product_category"))
    product_category_df = (
        cleaned
        .filter(F.col("product_id").isNotNull() & F.col("product_category").isNotNull())
        .groupBy("product_id", "product_category")
        .agg(F.count("*").alias("category_count"))
        .withColumn("category_rank", F.row_number().over(category_rank))
        .filter(F.col("category_rank") == 1)
        .select(
            "product_id",
            F.col("product_category").alias("product_category_imputed"),
        )
    )

    cleaned = (
        cleaned.join(product_category_df, on="product_id", how="left")
        .withColumn(
            "product_category_was_imputed",
            F.col("product_category").isNull() & F.col("product_category_imputed").isNotNull(),
        )
        .withColumn(
            "product_category",
            F.coalesce(F.col("product_category"), F.col("product_category_imputed")),
        )
        .drop("product_category_imputed")
    )

    product_avg_df = cleaned.groupBy("product_id").agg(
        F.avg("declared_value_usd").alias("product_avg_declared_value_usd")
    )

    cleaned = (
        cleaned.join(product_avg_df, on="product_id", how="left")
        .withColumn(
            "declared_value_was_imputed",
            F.col("declared_value_usd").isNull() & F.col("product_avg_declared_value_usd").isNotNull(),
        )
        .withColumn(
            "declared_value_usd",
            F.coalesce(F.col("declared_value_usd"), F.col("product_avg_declared_value_usd")).cast("double"),
        )
        .drop("product_avg_declared_value_usd")
    )

    audit_aggregations = [
        F.first(col_name, ignorenulls=True).alias(col_name)
        for col_name in audit
    ]

    cleaned = cleaned.groupBy("order_id", "product_id").agg(
        F.count("*").cast("int").alias("quantity_ordered"),
        F.first("customer_id", ignorenulls=True).alias("customer_id"),
        F.first("product_name", ignorenulls=True).alias("product_name"),
        F.first("product_category", ignorenulls=True).alias("product_category"),
        F.max(F.col("product_category_was_imputed").cast("int")).cast("boolean").alias("product_category_was_imputed"),
        F.first("declared_value_usd", ignorenulls=True).alias("declared_value_usd"),
        F.max(F.col("declared_value_was_imputed").cast("int")).cast("boolean").alias("declared_value_was_imputed"),
        F.first("order_ts", ignorenulls=True).alias("order_ts"),
        F.first("shipping_street", ignorenulls=True).alias("shipping_street"),
        F.first("shipping_city", ignorenulls=True).alias("shipping_city"),
        F.first("shipping_state", ignorenulls=True).alias("shipping_state"),
        F.first("shipping_zip_code", ignorenulls=True).alias("shipping_zip_code"),
        F.first("payment_method", ignorenulls=True).alias("payment_method"),
        *audit_aggregations,
    )

    return add_quality_columns(cleaned, ["order_id", "customer_id", "product_id"])

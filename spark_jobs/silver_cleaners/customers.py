from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from silver_cleaners.common import (
    add_quality_columns,
    cleaned_lower,
    cleaned_str,
    keep_audit_columns,
    money_to_double,
    normalize_phone,
    normalize_zip_code,
    normalized_id,
    numeric_to_int,
    parse_timestamp,
    standard_country,
    standard_gender,
    string_to_bool,
)


def clean_customers(df: DataFrame) -> DataFrame:
    audit = keep_audit_columns(df)
    cleaned = df.select(
        normalized_id("customer_id").alias("customer_id"),
        cleaned_str("full_name").alias("full_name"),
        cleaned_lower("email").alias("email"),
        normalize_phone("phone").alias("phone"),
        numeric_to_int("age").alias("age"),
        standard_gender("gender").alias("gender"),
        cleaned_lower("account_tier").alias("account_tier"),
        standard_country("country").alias("country"),
        cleaned_str("city").alias("city"),
        F.upper(cleaned_str("state")).alias("state"),
        normalize_zip_code("zip_code").alias("zip_code"),
        parse_timestamp("account_created_at").alias("account_created_at"),
        parse_timestamp("last_login_at").alias("last_login_at"),
        cleaned_lower("account_status").alias("account_status"),
        money_to_double("lifetime_spend_usd").alias("lifetime_spend_usd"),
        numeric_to_int("prior_complaints").alias("prior_complaints"),
        cleaned_lower("preferred_contact").alias("preferred_contact"),
        string_to_bool("is_verified").alias("is_verified"),
        *[F.col(col_name) for col_name in audit],
    )

    cleaned = cleaned.withColumn(
        "age",
        F.when((F.col("age") <= 10) | (F.col("age") > 110), F.lit(None)).otherwise(F.col("age")),
    )

    return add_quality_columns(cleaned, ["customer_id"]).dropDuplicates(["customer_id"])

from typing import List

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


NULL_LIKE = ["", "nan", "null", "none", "n/a", "na"]


def cleaned_str(col_name: str):
    value = F.trim(F.col(col_name))
    return (
        F.when(F.col(col_name).isNull(), F.lit(None))
        .when(F.lower(value).isin(NULL_LIKE), F.lit(None))
        .otherwise(value)
    )


def cleaned_lower(col_name: str):
    return F.lower(cleaned_str(col_name))


def normalized_id(col_name: str):
    return F.upper(F.regexp_replace(cleaned_str(col_name), r"\s+", ""))


def money_to_double(col_name: str):
    cleaned = F.regexp_replace(cleaned_str(col_name), r"[^0-9.\-]", "")
    return F.when(cleaned == "", F.lit(None)).otherwise(cleaned.cast("double"))


def numeric_to_int(col_name: str):
    cleaned = F.regexp_replace(cleaned_str(col_name), r"[^0-9\-]", "")
    return F.when(cleaned == "", F.lit(None)).otherwise(cleaned.cast("int"))


def normalize_phone(col_name: str):
    digits = F.regexp_replace(cleaned_str(col_name), r"[^0-9]", "")
    return F.when(
        F.length(digits) == 10,
        F.concat_ws(
            "-",
            F.substring(digits, 1, 3),
            F.substring(digits, 4, 3),
            F.substring(digits, 7, 4),
        ),
    ).otherwise(F.lit(None))


def normalize_zip_code(col_name: str):
    digits = F.regexp_replace(cleaned_str(col_name), r"[^0-9]", "")
    return F.when(F.length(digits) == 5, digits).otherwise(F.lit(None))


def string_to_bool(col_name: str):
    value = cleaned_lower(col_name)
    return (
        F.when(value.isin("true", "t", "yes", "y", "1"), F.lit(True))
        .when(value.isin("false", "f", "no", "n", "0"), F.lit(False))
        .otherwise(F.lit(None).cast("boolean"))
    )


def parse_timestamp(col_name: str):
    value = cleaned_str(col_name)
    return F.coalesce(
        F.to_timestamp(value, "yyyy-MM-dd HH:mm:ss"),
        F.to_timestamp(value, "yyyy-MM-dd'T'HH:mm:ssX"),
        F.to_timestamp(value, "MM/dd/yyyy HH:mm"),
        F.to_timestamp(value, "MM/dd/yyyy HH:mm:ss"),
        F.to_timestamp(value, "dd-MM-yyyy HH:mm:ss"),
        F.to_timestamp(value, "dd-MM-yyyy HH:mm"),
        F.to_timestamp(value, "yyyyMMddHHmmss"),
        F.to_timestamp(value, "yyyyMMdd"),
    )


def standard_category(col_name: str):
    value = cleaned_lower(col_name)
    return (
        F.when(value.rlike("^elect"), F.lit("electronics"))
        .when(value.rlike("^apparel"), F.lit("apparel"))
        .when(value.rlike("^appliance"), F.lit("appliances"))
        .otherwise(value)
    )


def standard_payment_method(col_name: str):
    value = cleaned_lower(col_name)
    return (
        F.when(value.isin("cc", "credit_card", "credit card"), F.lit("credit_card"))
        .when(value.isin("debit_card", "debit card"), F.lit("debit_card"))
        .when(value == "paypal", F.lit("paypal"))
        .when(value == "gift_card", F.lit("gift_card"))
        .otherwise(value)
    )


def standard_country(col_name: str):
    value = cleaned_lower(col_name)
    return (
        F.when(value.isin("usa", "us", "u.s.", "united states"), F.lit("US"))
        .when(value.isin("uk", "gb", "united kingdom"), F.lit("GB"))
        .when(value.isin("ca", "canada"), F.lit("CA"))
        .otherwise(F.upper(value))
    )


def standard_gender(col_name: str):
    value = cleaned_lower(col_name)
    return (
        F.when(value.isin("m", "male"), F.lit("male"))
        .when(value.isin("f", "female"), F.lit("female"))
        .when(value == "non-binary", F.lit("non_binary"))
        .otherwise(value)
    )


def standard_channel(col_name: str):
    value = cleaned_lower(col_name)
    return (
        F.when(value.isin("live chat", "live_chat"), F.lit("live_chat"))
        .when(value == "chat", F.lit("chat"))
        .when(value == "email", F.lit("email"))
        .when(value == "phone_transcript", F.lit("phone_transcript"))
        .otherwise(value)
    )


def standard_carrier(col_name: str):
    value = cleaned_lower(col_name)
    return (
        F.when(value.isin("fed ex", "fedex"), F.lit("fedex"))
        .when(value.isin("ups", "u.p.s"), F.lit("ups"))
        .when(value == "usps", F.lit("usps"))
        .when(value == "dhl", F.lit("dhl"))
        .otherwise(value)
    )


def standard_warehouse_location(col_name: str):
    value = F.upper(cleaned_str(col_name))
    return (
        F.when(value.rlike("SEA$"), F.lit("SEA"))
        .when(value.rlike("LAX$"), F.lit("LAX"))
        .otherwise(value)
    )


def location_city(col_name: str):
    parts = F.split(cleaned_str(col_name), ",")
    return F.when(F.size(parts) >= 1, F.trim(parts.getItem(0))).otherwise(F.lit(None))


def location_state(col_name: str):
    parts = F.split(cleaned_str(col_name), ",")
    state = F.upper(F.trim(parts.getItem(1)))
    return F.when((F.size(parts) >= 2) & (F.length(state) == 2), state).otherwise(F.lit(None))


def normalize_tracking_number(col_name: str):
    value = normalized_id(col_name)
    return F.when(F.length(value) == 11, value).otherwise(F.lit(None))


def address_street(col_name: str):
    parts = F.split(cleaned_str(col_name), ",")
    return F.when(F.size(parts) >= 1, F.trim(parts.getItem(0))).otherwise(F.lit(None))


def address_tail(col_name: str):
    parts = F.split(cleaned_str(col_name), ",")
    return F.when(F.size(parts) >= 2, F.trim(parts.getItem(1))).otherwise(F.lit(None))


def address_city(col_name: str):
    tail = address_tail(col_name)
    city = F.trim(F.regexp_extract(tail, r"^(.*)\s+[A-Za-z]{2}\s+\d{5}$", 1))
    return F.when(city != "", city).otherwise(F.lit(None))


def address_state(col_name: str):
    tail = address_tail(col_name)
    state = F.upper(F.regexp_extract(tail, r"\b([A-Za-z]{2})\s+\d{5}$", 1))
    return F.when(F.length(state) == 2, state).otherwise(F.lit(None))


def address_zip_code(col_name: str):
    tail = address_tail(col_name)
    zip_code = F.regexp_extract(tail, r"(\d{5})$", 1)
    return F.when(F.length(zip_code) == 5, zip_code).otherwise(F.lit(None))


def add_quality_columns(df: DataFrame, required_columns: List[str]) -> DataFrame:
    missing_exprs = [
        F.when(F.col(col_name).isNull(), F.lit(1)).otherwise(F.lit(0))
        for col_name in required_columns
    ]
    missing_name_exprs = [
        F.when(F.col(col_name).isNull(), F.lit(col_name))
        for col_name in required_columns
    ]

    missing_count = missing_exprs[0]
    for expr in missing_exprs[1:]:
        missing_count = missing_count + expr

    return (
        df.withColumn("missing_required_count", missing_count)
        .withColumn("missing_required_columns", F.array_compact(F.array(*missing_name_exprs)))
        .withColumn("is_valid_record", F.col("missing_required_count") == 0)
        .withColumn("silver_processed_at", F.current_timestamp())
    )


def keep_audit_columns(df: DataFrame) -> List[str]:
    return [
        col_name
        for col_name in [
            "kafka_topic",
            "kafka_partition",
            "kafka_offset",
            "kafka_timestamp",
            "ingested_at",
        ]
        if col_name in df.columns
    ]

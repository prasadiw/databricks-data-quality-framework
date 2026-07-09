"""
Silver layer: cleansed, conformed, trusted data.

Responsibilities:
  1. Type casting (string -> int/date/double) against the Silver schema contract
  2. Standardization (trim whitespace, normalize casing where relevant)
  3. Deduplication on primary key (keep latest by _ingested_at)
  4. Rule-based quarantine: rows that fail hard business rules (null PK,
     negative quantity, non-positive amounts, etc.) are routed to a
     separate quarantine DataFrame rather than silently dropped OR
     silently let through. This is the "reject records to a dead-letter
     table" pattern used in most production DQ frameworks.

Each transform_* function returns a tuple: (clean_df, quarantine_df)
so tests can assert on both what passed AND what was correctly rejected.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

def _dedupe_keep_latest(df: DataFrame, key_col: str, order_col: str = "_ingested_at") -> DataFrame:
    w = Window.partitionBy(key_col).orderBy(F.col(order_col).desc())
    return (
        df.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

def transform_customers_silver(bronze_customers: DataFrame):
    df = bronze_customers.withColumn("country", F.trim(F.col("country")))

    # Cast types; malformed values (e.g. "not-a-date") become null via
    # try_cast semantics rather than blowing up the job.
    df = (
        df.withColumn("customer_id_casted", F.col("customer_id").try_cast("int"))
        .withColumn("signup_date_casted", F.try_to_date("signup_date", "yyyy-MM-dd"))
    )

    # Quarantine rule: null/non-castable PK, OR malformed signup_date
    # (non-null raw string that failed to parse), OR future-dated signup.
    quarantine_cond = (
        F.col("customer_id_casted").isNull()
        | (F.col("signup_date").isNotNull() & F.col("signup_date_casted").isNull())
        | (F.col("signup_date_casted").isNotNull() & (F.col("signup_date_casted") > F.current_date()))
    )

    quarantine_df = df.filter(quarantine_cond).withColumn(
        "_quarantine_reason",
        F.when(F.col("customer_id_casted").isNull(), F.lit("missing/invalid customer_id"))
        .when(
            F.col("signup_date").isNotNull() & F.col("signup_date_casted").isNull(),
            F.lit("unparseable signup_date"),
        )
        .when(F.col("signup_date_casted").isNotNull() & (F.col("signup_date_casted") > F.current_date()), F.lit("future-dated signup_date"))
        .otherwise(F.lit("unknown")),
    )

    clean_df = (
        df.filter(~quarantine_cond)
        .select(
            F.col("customer_id_casted").alias("customer_id"),
            "first_name",
            "last_name",
            "country",
            F.col("signup_date_casted").alias("signup_date"),
            "_ingested_at",
        )
    )
    clean_df = _dedupe_keep_latest(clean_df, "customer_id")

    return clean_df, quarantine_df

def transform_orders_silver(bronze_orders: DataFrame):
    df = (
        bronze_orders.withColumn("order_id_casted", F.col("order_id").try_cast("int"))
        .withColumn("customer_id_casted", F.col("customer_id").try_cast("int"))
        .withColumn("product_id_casted", F.col("product_id").try_cast("int"))
        .withColumn("order_date_casted", F.try_to_date("order_date", "yyyy-MM-dd"))
        .withColumn("quantity_casted", F.col("quantity").try_cast("int"))
        .withColumn("total_amount_casted", F.col("total_amount").try_cast("double"))
    )

    quarantine_cond = (
        F.col("order_id_casted").isNull()
        | F.col("customer_id_casted").isNull()
        | F.col("product_id_casted").isNull()
        | F.col("quantity_casted").isNull()
        | (F.col("quantity_casted") <= 0)
        | F.col("total_amount_casted").isNull()
        | (F.col("total_amount_casted") < 0)
        | (F.col("order_date").isNotNull() & F.col("order_date_casted").isNull())
    )

    quarantine_df = df.filter(quarantine_cond).withColumn(
        "_quarantine_reason",
        F.when(F.col("order_id_casted").isNull(), F.lit("missing/invalid order_id"))
        .when(F.col("customer_id_casted").isNull(), F.lit("missing/invalid customer_id"))
        .when(F.col("product_id_casted").isNull(), F.lit("missing/invalid product_id"))
        .when(F.col("quantity_casted").isNull() | (F.col("quantity_casted") <= 0), F.lit("non-positive quantity"))
        .when(F.col("total_amount_casted").isNull() | (F.col("total_amount_casted") < 0), F.lit("negative/missing total_amount"))
        .when(F.col("order_date").isNotNull() & F.col("order_date_casted").isNull(), F.lit("unparseable order_date"))
        .otherwise(F.lit("unknown")),
    )

    clean_df = (
        df.filter(~quarantine_cond)
        .select(
            F.col("order_id_casted").alias("order_id"),
            F.col("customer_id_casted").alias("customer_id"),
            F.col("product_id_casted").alias("product_id"),
            F.col("order_date_casted").alias("order_date"),
            F.col("quantity_casted").alias("quantity"),
            F.col("total_amount_casted").alias("total_amount"),
            "_ingested_at",
        )
    )
    clean_df = _dedupe_keep_latest(clean_df, "order_id")

    return clean_df, quarantine_df

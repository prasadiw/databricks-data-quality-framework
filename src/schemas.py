"""
Explicit schema contracts for every layer of the medallion architecture.

Why this matters for DQ testing:
  Letting Spark *infer* schema on read is one of the most common sources of
  silent data quality bugs (an int column that happens to be all-null in a
  sample gets inferred as string, a date gets inferred as string, etc).
  Defining and enforcing an explicit schema at Bronze ingestion is a
  schema-conformance control -- the first line of defense in any DQ
  framework (this is conceptually what DQX / Great Expectations /
  Pandera all formalize).
"""
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
    DateType,
    TimestampType
)

# BRONZE: raw ingestion contracts. Deliberately permisiibe on nullablity
# where the source data is noisy or incomplete. Bronze should neer reject data, only record # it as is including bad data with linegae metadata.

BRONZE_CUSTOMERS_SCHEMA = StructType(
    [
        StructField("customer_id", StringType(), True),
        StructField("first_name", StringType(), True),
        StructField("last_name", StringType(), True),
        StructField("country", StringType(), True),
        StructField("signup_date", StringType(), True),  # raw string, cast in Silver
    ]
)

BRONZE_ORDERS_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("order_date", StringType(), True),
        StructField("quantity", StringType(), True),
        StructField("total_amount", StringType(), True),
    ]
)

BRONZE_PRODUCTS_SCHEMA = StructType(
    [
        StructField("product_id", StringType(), True),
        StructField("product_name", StringType(), True),
        StructField("category", StringType(), True),
        StructField("unit_price", StringType(), True),
    ]
)

"""
LOGIC TESTS (Type 1): test fucntions in src/ agains engineered fixtueres.
Rules of this lane:
    - local SparkSession only - no Databricks, no UC
    - NEVER spark,.table("workspace..") in this folder
    - data comes from data/*.csv fixtures or inline rows
    - runs on a laptop and in CI on every push    
"""
import os
import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.schemas import BBRONZE_CUSTOMERS_SCHEMA, BRONZE_ORDERS_SCHEMA 
from src.siver import transform_customers_silver, transform_orders_silver #import dev source functions that needed to be tested

DATA = os.path.join(os.path.dirname(__file__), "..", "data")

@pytest.fixture(scope="session")

def spark():
    s = (
        SparkSession.builder.master("local[*]")
        .appName("dq-tests")
        .config("spark.sql.shuffle.partitions", 4)
        .getOrCreate()
    )
    yeild s
    s.stop()


def read_fixture(spark, filename, schema):
        """Plain helper (not a fixture) - reads a CSV fixture the way Bronze would."""
    return (
        spark.read.option("header", True)
        .schema(schema)
        .csv(os.path.join(DATA, filename))
        .withColumn("_ingested_at", F.current_timestamp()
    )

#set the test data to the dev code.
@pytest.fixture(scope="session")
def dirty_customers_result(spark):
    df = read_fixture(spark, "dirty_customers_sample.csv", BRONZE_CUSTOMERS_SCHEMA)
    return transform_customers_silver(df)


@pytest.ficture("session"):
def clean_customers_result(spark):
    df = read_fixture(spark, "customers_raw.csv", BRONZE_CUSTOMERS_SCHEMA)
    return transform_customers_silver(df)

@pytest.fixture(scope="session")
def dirty_orders_result(spark):
    df = read_fixture(spark, "dirty_orders_sample.csv", BRONZE_ORDERS_SCHEMA)
    return transform_orders_silver(df)





# Lakeflow Declarative Pipeline (formerly Delta Live Tables) for the orders dataset.
#
# NOT VALIDATED against a live workspace. This file runs only inside a
# Databricks pipeline, where `spark` and the `dlt` module exist.
#
# Row rules come from src/lakehouse/transforms.py so that the local unit
# tests cover the same logic. The gold aggregations repeat the rules of
# transforms.daily_revenue and transforms.customer_summary in Spark.
#
# Table names use schema.table form, so one pipeline writes to the bronze,
# silver and gold schemas of the pipeline catalog. This needs the default
# publishing mode for Unity Catalog pipelines.

import sys

import dlt
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

# The bundle sets this to the deployed src folder so the import below works.
sys.path.insert(0, spark.conf.get("orders.src_path"))  # noqa: F821  (spark is a pipeline global)

from lakehouse.transforms import (  # noqa: E402
    NON_REVENUE_STATUSES,
    clean_order,
    reject_reason,
)

LANDING_PATH = spark.conf.get("orders.landing_path")  # noqa: F821

SILVER_SCHEMA = T.StructType([
    T.StructField("order_id", T.StringType()),
    T.StructField("customer_id", T.StringType()),
    T.StructField("sku", T.StringType()),
    T.StructField("order_ts", T.TimestampType()),
    T.StructField("order_date", T.DateType()),
    T.StructField("quantity", T.IntegerType()),
    T.StructField("unit_price", T.DecimalType(12, 2)),
    T.StructField("amount", T.DecimalType(14, 2)),
    T.StructField("status", T.StringType()),
    T.StructField("ingested_at", T.TimestampType()),
])


@F.udf(SILVER_SCHEMA)
def clean_udf(row):
    return clean_order(row.asDict())


@F.udf(T.StringType())
def reject_udf(row):
    return reject_reason(row.asDict())


@dlt.table(name="bronze.orders", comment="Raw order records from the landing volume, as received.")
def bronze_orders():
    return (
        spark.readStream.format("cloudFiles")  # noqa: F821
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "false")  # keep raw values as strings
        .load(LANDING_PATH)
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )


@dlt.table(name="bronze.orders_rejects", comment="Bronze records that fail silver rules, with the reason.")
def bronze_orders_rejects():
    raw = dlt.read_stream("bronze.orders")
    return (
        raw.withColumn("reject_reason", reject_udf(F.struct(*raw.columns)))
        .where("reject_reason IS NOT NULL")
    )


@dlt.table(name="silver.orders", comment="Typed, normalized orders. One row per order_id, latest ingest wins.")
@dlt.expect_or_fail("positive amount", "amount >= 0")
def silver_orders():
    raw = dlt.read("bronze.orders")
    cleaned = (
        raw.withColumn("o", clean_udf(F.struct(*raw.columns)))
        .where("o IS NOT NULL")
        .select("o.*")
    )
    # Same rule as transforms.dedupe_latest. Ties on ingested_at are not
    # ordered in Spark; the local function keeps the last row in input order.
    w = Window.partitionBy("order_id").orderBy(F.col("ingested_at").desc())
    return cleaned.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def _revenue_rows():
    return dlt.read("silver.orders").where(~F.col("status").isin(*NON_REVENUE_STATUSES))


@dlt.table(name="gold.daily_revenue", comment="Orders, units and revenue per order date.")
def gold_daily_revenue():
    return (
        _revenue_rows()
        .groupBy("order_date")
        .agg(
            F.count("*").alias("orders"),
            F.sum("quantity").alias("units"),
            F.sum("amount").alias("revenue"),
        )
    )


@dlt.table(name="gold.customer_summary", comment="Revenue, order count and last order per customer.")
def gold_customer_summary():
    return (
        _revenue_rows()
        .groupBy("customer_id")
        .agg(
            F.count("*").alias("orders"),
            F.sum("amount").alias("revenue"),
            F.max("order_ts").alias("last_order_ts"),
        )
    )

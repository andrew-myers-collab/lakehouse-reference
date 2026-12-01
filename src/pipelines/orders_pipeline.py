# Lakeflow Declarative Pipeline (formerly Delta Live Tables) for the orders dataset.
#
# NOT VALIDATED against a live workspace. This file runs only inside a
# Databricks pipeline, where `spark` and the `dlt` module exist.
#
# Row rules come from src/lakehouse so that the local unit tests cover the
# same logic:
#   transforms   silver cleaning and reject reasons
#   contract     producer contract from contracts/orders.schema.json
#   quality      expectations (SQL form for decorators, Python form for quarantine)
#   incremental  merge keys, sequence column and the late-arrival rule
#   scd2         type 2 customer history
#   lineage      dataset names, comments and the lineage diagram
# The gold aggregations are built from transforms.gold_spec(), the same data
# that the local tests use to check transforms.daily_revenue and
# transforms.customer_summary. The Spark execution itself is not tested.
#
# Table names use schema.table form, so one pipeline writes to the bronze,
# silver and gold schemas of the pipeline catalog. This needs the default
# publishing mode for Unity Catalog pipelines.

import json
import sys

import dlt
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

# The bundle sets this to the deployed src folder so the import below works.
sys.path.insert(0, spark.conf.get("orders.src_path"))  # noqa: F821  (spark is a pipeline global)

from lakehouse import contract, incremental, quality, scd2  # noqa: E402
from lakehouse.lineage import table_args  # noqa: E402
from lakehouse.transforms import (  # noqa: E402
    NON_REVENUE_STATUSES,
    clean_order,
    gold_spec,
    reject_reason,
)

LANDING_PATH = spark.conf.get("orders.landing_path")  # noqa: F821
CUSTOMERS_PATH = spark.conf.get("orders.customers_path")  # noqa: F821
CONTRACT = contract.load(spark.conf.get("orders.contract_path"))  # noqa: F821
DROP_NAMES = list(quality.sql_rules("drop"))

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

DIM_SCHEMA = (
    "customer_sk long, customer_id string, name string, region string, tier string, "
    "valid_from string, valid_to string, is_current boolean"
)


@F.udf(SILVER_SCHEMA)
def clean_udf(row):
    return clean_order(row.asDict())


@F.udf(T.StringType())
def reject_udf(row):
    return reject_reason(row.asDict())


@F.udf(T.ArrayType(T.StringType()))
def contract_udf(line):
    try:
        record = json.loads(line)
    except ValueError:
        return ["$ not valid JSON"]
    return [f"{path} {rule}: {msg}" for path, rule, msg in contract.validate(record, CONTRACT)]


@F.udf(T.ArrayType(T.StringType()))
def dq_udf(row):
    return quality.failed_expectations(row.asDict())


@F.udf(T.BooleanType())
def late_udf(order_ts, watermark):
    return incremental.is_late(order_ts, watermark)


def _cleaned(df, with_source=False):
    out = df.withColumn("o", clean_udf(F.struct(*df.columns))).where("o IS NOT NULL")
    if with_source:
        # Keep the source file so the CDC flow can break ties on ingested_at.
        return out.select("o.*", F.col("_source_file").alias("source_file"))
    return out.select("o.*")


@dlt.table(**table_args("bronze.orders"))
def bronze_orders():
    return (
        spark.readStream.format("cloudFiles")  # noqa: F821
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "false")  # keep raw values as strings
        .load(LANDING_PATH)
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )


@dlt.table(**table_args("bronze.orders_rejects"))
def bronze_orders_rejects():
    raw = dlt.read_stream("bronze.orders")
    return (
        raw.withColumn("reject_reason", reject_udf(F.struct(*raw.columns)))
        .where("reject_reason IS NOT NULL")
    )


@dlt.table(**table_args("bronze.orders_contract_violations"))
def bronze_orders_contract_violations():
    # Read the raw lines, not bronze.orders: bronze keeps every value as a
    # string, and the contract checks the JSON types the producer sent.
    lines = (
        spark.readStream.format("cloudFiles")  # noqa: F821
        .option("cloudFiles.format", "text")
        .load(LANDING_PATH)
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )
    return (
        lines.withColumn("contract_errors", contract_udf("value"))
        .where(F.size("contract_errors") > 0)
    )


@dlt.view(**table_args("orders_clean"))
@dlt.expect_all(quality.sql_rules("warn"))
@dlt.expect_all_or_drop(quality.sql_rules("drop"))
@dlt.expect_all_or_fail(quality.sql_rules("fail"))
def orders_clean():
    return _cleaned(dlt.read_stream("bronze.orders"), with_source=True)


# Incremental, idempotent merge: the same rule as incremental.merge. The
# checkpoint is the ingest watermark; sequence_by makes replays and
# out-of-order rows unable to move a row back. Ties on ingested_at go to the
# larger source_file, as in transforms.dedupe_latest. NOT TESTED in Spark.
dlt.create_streaming_table(**table_args("silver.orders"))
dlt.create_auto_cdc_flow(
    target="silver.orders",
    source="orders_clean",
    keys=list(incremental.KEYS),
    sequence_by=F.struct(F.col(incremental.SEQUENCE_BY), F.col("source_file")),
    except_column_list=["source_file"],
    stored_as_scd_type=1,
)


@dlt.table(**table_args("silver.orders_quarantine"))
def silver_orders_quarantine():
    rows = _cleaned(dlt.read_stream("bronze.orders"))
    return (
        rows.withColumn("dq_failures", dq_udf(F.struct(*rows.columns)))
        .where(F.arrays_overlap("dq_failures", F.array(*[F.lit(n) for n in DROP_NAMES])))
    )


@dlt.table(**table_args("silver.orders_late"))
def silver_orders_late():
    rows = _cleaned(dlt.read("bronze.orders"))
    # Event watermark for a row: newest order_ts among rows ingested before it.
    # This window has no partition, so it runs on one task. Fine for an audit table.
    w = (Window.orderBy(F.col("ingested_at").cast("long"))
         .rangeBetween(Window.unboundedPreceding, -1))
    return (
        rows.withColumn("event_watermark", F.max("order_ts").over(w))
        .where(late_udf("order_ts", "event_watermark"))
    )


def _revenue_rows():
    return dlt.read("silver.orders").where(~F.col("status").isin(*NON_REVENUE_STATUSES))


def _gold(rows, name):
    spec = gold_spec()[name]
    aggs = [getattr(F, fn)("*" if col is None else col).alias(alias)
            for alias, fn, col in spec["aggregates"]]
    return rows.groupBy(*spec["group_by"]).agg(*aggs)


@dlt.table(**table_args("gold.daily_revenue"))
def gold_daily_revenue():
    return _gold(_revenue_rows(), "daily_revenue")


@dlt.table(**table_args("gold.customer_summary"))
def gold_customer_summary():
    return _gold(_revenue_rows(), "customer_summary")


@dlt.table(**table_args("bronze.customer_snapshots"))
def bronze_customer_snapshots():
    return (
        spark.readStream.format("cloudFiles")  # noqa: F821
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "false")
        .load(CUSTOMERS_PATH)
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )


def _history_for_one_customer(pdf):
    # Keys are independent when missing keys stay open, so one group per
    # customer gives the same rows as scd2.build_history on the whole table.
    import pandas as pd  # present on Databricks runtimes; not a local dependency

    rows = scd2.build_history(pdf.to_dict("records"))
    return pd.DataFrame(rows, columns=[c.split()[0] for c in DIM_SCHEMA.split(", ")])


@dlt.table(**table_args("gold.dim_customer"))
def gold_dim_customer():
    hist = (
        dlt.read("bronze.customer_snapshots")
        .select("customer_id", "name", "region", "tier", "snapshot_date")
        .groupBy("customer_id")
        .applyInPandas(_history_for_one_customer, DIM_SCHEMA)
    )
    # Surrogate keys in (valid_from, customer_id) order, as scd2.apply_snapshot assigns them.
    w = Window.orderBy("valid_from", "customer_id")
    return (
        hist.withColumn("customer_sk", F.row_number().over(w).cast("long"))
        .withColumn("valid_from", F.to_date("valid_from"))
        .withColumn("valid_to", F.to_date("valid_to"))
    )

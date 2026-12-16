"""Land both clickstream layouts in raw.events, read separately with their own explicit schemas (D-01).
Values stay as delivered (event names, price unit, customer 0); curate.py normalises them. Safe to rerun: it replaces, not appends.

Each folder month is its own read. A task then holds rows of one table partition only, so the write needs no shuffle and no sort.
The first version read each layout whole: Iceberg shuffled 9.08 GB by month and 30 tasks sorted whole months, spilling 7.55 GB
(442.5 s, 5.8 GiB peak; see work/bench/out/runs.csv)."""

import glob
import os
from functools import reduce

from pyspark.sql import functions as F

import common as C
from ledger import job
from schema_contract import check_files, check_prices

ROOT = f"{C.DATA}/clickstream"
OLD, NEW = f"{ROOT}/year=*/month=*", f"{ROOT}/ingest_date=*"


def read_old(spark, *paths):
    df = (
        spark.read.schema(C.ddl(C.SOURCE["events_old"]) + ", year int, month int")
        .option("basePath", ROOT)
        .parquet(*(paths or [OLD]))
    )
    return _shape(
        df,
        "old",
        C.utc("event_ts"),
        F.format_string("%04d-%02d", "year", "month"),
        F.lit(None).cast("date"),
        F.col("price_ghs"),
        F.lit(None).cast("bigint"),
        F.lit(None).cast("string"),
    )


def read_new(spark, *paths):
    df = (
        spark.read.schema(C.ddl(C.SOURCE["events_new"]) + ", ingest_date date")
        .option("basePath", ROOT)
        .parquet(*(paths or [NEW]))
    )
    return _shape(
        df,
        "new",
        F.col("event_ts"),
        F.date_format("ingest_date", "yyyy-MM"),
        F.col("ingest_date"),
        F.lit(None).cast("double"),
        F.col("price_pesewas"),
        F.col("app_version"),
    )


def _shape(df, layout, ts, src_month, ingest_date, ghs, pesewas, app_version):
    return df.select(
        "event_id",
        "session_id",
        "customer_id",
        "product_id",
        "event_type",
        ts.alias("event_ts"),
        ghs.alias("price_ghs"),
        pesewas.alias("price_pesewas"),
        "device",
        "city",
        "referrer",
        "order_id",
        app_version.alias("app_version"),
        F.lit(layout).alias("layout"),
        src_month.alias("src_month"),
        ingest_date.alias("ingest_date"),
        C.rel_path("clickstream").alias("src_file"),
        F.col("_metadata.row_index").alias("src_row"),
    )


def new_by_month():
    months = {}
    for d in sorted(glob.glob(NEW)):
        months.setdefault(os.path.basename(d)[len("ingest_date=") :][:7], []).append(d)
    return months


def main():
    with job("ingest_events") as run:
        spark = run.spark
        spark.conf.set("spark.sql.files.maxPartitionBytes", C.INGEST_TASK_BYTES)
        spark.conf.set("spark.sql.files.openCostInBytes", C.INGEST_OPEN_COST_BYTES)
        old, new = sorted(glob.glob(OLD)), new_by_month()
        if not old or not new:
            raise FileNotFoundError(f"a clickstream layout is missing under {ROOT}")
        for layout, pattern in (("old", OLD), ("new", NEW)):
            run.rows_in += check_files(
                spark,
                sorted(glob.glob(f"{pattern}/*.parquet")),
                f"events_{layout}",
                run.run_id,
            )
        reads = [read_old(spark, d) for d in old] + [
            read_new(spark, *ds) for ds in new.values()
        ]
        df = reduce(lambda a, b: a.unionByName(b), reads).withColumn(
            "run_id", F.lit(run.run_id)
        )
        run.wrote(
            "raw.events", C.write(spark, df, "raw.events", run.run_id, as_is=True)
        )
        spark.conf.unset("spark.sql.files.maxPartitionBytes")
        spark.conf.unset("spark.sql.files.openCostInBytes")
        if run.rows_in != run.rows_out:
            raise AssertionError(
                f"files hold {run.rows_in:,} rows, table got {run.rows_out:,}"
            )
        check_prices(spark.table(C.table("raw.events")))
    return run


if __name__ == "__main__":
    main()

"""Land both clickstream layouts in raw.events, read separately with their own explicit schemas (D-01).
Values stay as delivered (event names, price unit, customer 0); curate.py normalises them. Safe to rerun: it replaces, not appends."""
import glob
from concurrent.futures import ThreadPoolExecutor

import pyarrow.parquet as pq
from pyspark.sql import functions as F

import common as C
from ledger import job
from schema_contract import check_files

ROOT = f"{C.DATA}/clickstream"
OLD, NEW = f"{ROOT}/year=*/month=*", f"{ROOT}/ingest_date=*"


def read_old(spark):
    df = spark.read.schema(C.ddl(C.SOURCE["events_old"]) + ", year int, month int").option("basePath", ROOT).parquet(OLD)
    return _shape(df, "old", C.utc("event_ts"), F.format_string("%04d-%02d", "year", "month"), F.lit(None).cast("date"),
                  F.col("price_ghs"), F.lit(None).cast("bigint"), F.lit(None).cast("string"))


def read_new(spark):
    df = spark.read.schema(C.ddl(C.SOURCE["events_new"]) + ", ingest_date date").option("basePath", ROOT).parquet(NEW)
    return _shape(df, "new", F.col("event_ts"), F.date_format("ingest_date", "yyyy-MM"), F.col("ingest_date"),
                  F.lit(None).cast("double"), F.col("price_pesewas"), F.col("app_version"))


def _shape(df, layout, ts, src_month, ingest_date, ghs, pesewas, app_version):
    return df.select("event_id", "session_id", "customer_id", "product_id", "event_type", ts.alias("event_ts"), ghs.alias("price_ghs"),
                     pesewas.alias("price_pesewas"), "device", "city", "referrer", "order_id", app_version.alias("app_version"),
                     F.lit(layout).alias("layout"), src_month.alias("src_month"), ingest_date.alias("ingest_date"),
                     C.rel_path("clickstream").alias("src_file"), F.col("_metadata.row_index").alias("src_row"))


def main():
    with job("ingest_events") as run:
        spark = run.spark
        files = {"old": sorted(glob.glob(f"{OLD}/*.parquet")), "new": sorted(glob.glob(f"{NEW}/*.parquet"))}
        for layout, fs in files.items():
            if not fs:
                raise FileNotFoundError(f"no {layout}-layout clickstream files under {ROOT}")
            check_files(spark, fs, f"events_{layout}", run.run_id)
        with ThreadPoolExecutor(8) as ex:
            run.rows_in = sum(ex.map(lambda p: pq.read_metadata(p).num_rows, files["old"] + files["new"]))
        df = read_old(spark).unionByName(read_new(spark)).withColumn("run_id", F.lit(run.run_id))
        run.wrote("raw.events", C.write(spark, df, "raw.events", run.run_id))
        if run.rows_in != run.rows_out:
            raise AssertionError(f"files hold {run.rows_in:,} rows, table got {run.rows_out:,}")


if __name__ == "__main__":
    main()

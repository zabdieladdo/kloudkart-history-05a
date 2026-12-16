"""Land every order export in raw.orders, one explicit schema per export folder (D-01). Safe to rerun: it replaces, not appends."""

import datetime as dt
import glob
from functools import reduce

from pyspark.sql import functions as F

import common as C
from ledger import job
from schema_contract import check_files


def read_export(spark, folder, run):
    d = dt.date.fromisoformat(folder.rsplit("=", 1)[1])
    era = "v1" if d <= C.V1_LAST_EXPORT else "v2"
    run.rows_in += check_files(
        spark, sorted(glob.glob(f"{folder}/*.parquet")), f"orders_{era}", run.run_id
    )
    return (
        spark.read.schema(C.ddl(C.SOURCE[f"orders_{era}"]))
        .parquet(folder)
        .select(
            "order_id",
            "line_no",
            F.col("customer_id").cast("string").alias("customer_id_raw"),
            "product_id",
            "quantity",
            "unit_price_ghs",
            "discount_ghs",
            "promo_code",
            C.utc("order_ts").alias("order_ts"),
            "channel",
            "city",
            "status",
            C.utc("exported_at").alias("exported_at"),
            F.lit(d).alias("export_date"),
            F.lit(era).alias("era"),
            C.rel_path("orders").alias("src_file"),
            F.col("_metadata.row_index").alias("src_row"),
            F.lit(run.run_id).alias("run_id"),
        )
    )


def main():
    with job("ingest_orders") as run:
        folders = sorted(glob.glob(f"{C.DATA}/orders/export_date=*"))
        if not folders:
            raise FileNotFoundError(f"no order exports under {C.DATA}")
        df = reduce(
            lambda a, b: a.unionByName(b),
            [read_export(run.spark, f, run) for f in folders],
        )
        run.wrote("raw.orders", C.write(run.spark, df, "raw.orders", run.run_id))
        if run.rows_in != run.rows_out:
            raise AssertionError(
                f"files hold {run.rows_in:,} rows, table got {run.rows_out:,}"
            )
    return run


if __name__ == "__main__":
    main()

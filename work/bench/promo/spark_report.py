"""The analyst's promotion report in Spark, on the same raw files and with the same logic as lean_pandas.py. No UDFs.

  spark-submit spark_report.py --size 1|3|6|12|24|full|3x --out report.csv [--dedupe]

Zone-less times are read as UTC: common.get_spark pins the session timezone to Etc/UTC.
Promotions become one small row per category and clock hour, so the 100M events meet them in a broadcast hash join, not a range join."""

import argparse
import os
import sys
import time
from functools import reduce

sys.path.insert(0, "/home/jovyan/work/jobs")
import common as C  # noqa: E402
import inputs as I  # noqa: E402
from pyspark.sql import Window, functions as F  # noqa: E402

HOUR_US = 3600 * 1_000_000
NONE = "?"  # category of an event whose product is not in the product list
MONEY = "decimal(18,2)"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--size", required=True, choices=I.SIZES)
    ap.add_argument("--out", required=True)
    ap.add_argument("--dedupe", action="store_true")
    a = ap.parse_args()
    t0 = time.time()
    spark = C.get_spark(f"promo_bench_{a.size}_{'dedupe' if a.dedupe else 'plain'}")
    spark.conf.set(
        "spark.sql.files.maxPartitionBytes", C.INGEST_TASK_BYTES
    )  # same file settings as the event ingest
    spark.conf.set("spark.sql.files.openCostInBytes", C.INGEST_OPEN_COST_BYTES)
    ev_files, od_files, copies = I.files(a.size)

    promos = (
        spark.read.schema(C.ddl(C.SOURCE["promotions"]))
        .option("header", True)
        .csv(f"{I.DATA}/reference/promotions.csv")
    )
    rows = [
        (r[0], r[1], r[2], r[3], r[4])
        for r in promos.select(
            "promo_code",
            "category",
            "starts_at_local",
            *[
                F.expr(f"unix_micros(to_timestamp({c}, 'yyyy-MM-dd HH:mm'))")
                for c in ("starts_at_local", "ends_at_local")
            ],
        ).collect()
    ]
    prod = (
        spark.read.schema(C.ddl(C.SOURCE["products"]))
        .parquet(f"{I.DATA}/reference/products.parquet")
        .select("product_id", F.col("category").alias("cat"))
    )
    cats = [r[0] for r in prod.select("cat").distinct().collect()] + [NONE]
    slots = F.broadcast(
        spark.createDataFrame(
            [
                (code, c, h, s, e)
                for code, cat, _, s, e in rows
                for c in (cats if cat == "ALL" else [cat])
                for h in range(s // HOUR_US, (e - 1) // HOUR_US + 1)
            ],
            "promo string, cat string, hour bigint, s bigint, e bigint",
        )
    )

    def in_promos(df):
        return (
            df.join(F.broadcast(prod), "product_id", "left")
            .withColumn("cat", F.coalesce("cat", F.lit(NONE)))
            .withColumn("hour", F.floor(F.col("us") / HOUR_US))
            .join(slots, ["cat", "hour"])
            .where("us >= s AND us < e")
        )

    def folders(
        fs,
    ):  # every file of a folder is in the list; 9,199 separate paths cost a 48 s listing job
        return sorted({os.path.dirname(f) for f in fs})

    def union(parts):
        return reduce(lambda x, y: x.unionByName(y), parts)

    def ident(col, n):
        return F.concat(F.lit(f"c{n}-"), F.col(col))

    layouts = [
        (k, [f for f in ev_files if ("ingest_date=" in f) == new])
        for k, new in (("events_old", False), ("events_new", True))
    ]
    ev = union(
        [
            spark.read.schema(C.ddl(C.SOURCE[k]))
            .parquet(*folders(fs))
            .select(
                (F.unix_micros(F.col("event_ts").cast("timestamp"))).alias("us"),
                "product_id",
                "event_type",
                ident("event_id", n).alias("id"),
            )
            for n in range(copies)
            for k, fs in layouts
            if fs
        ]
    )
    ev = in_promos(
        ev.where(F.col("event_type").isin("page_view", "cart_add", "purchase"))
    )
    if a.dedupe:
        ev = ev.dropDuplicates(["promo", "id"])
    counts = {
        r[0]: tuple(r[1:])
        for r in ev.groupBy("promo")
        .agg(
            *[
                F.count(F.when(F.col("event_type") == t, 1))
                for t in ("page_view", "cart_add", "purchase")
            ]
        )
        .collect()
    }

    cols = [
        c for c in C.SOURCE["orders_v2"] if c[0] != "customer_id"
    ]  # the one column whose type differs between exports, and not needed
    od = union(
        [
            spark.read.schema(C.ddl(cols))
            .parquet(*folders(od_files))
            .select(
                F.unix_micros(F.col("order_ts").cast("timestamp")).alias("us"),
                "product_id",
                "line_no",
                "status",
                "exported_at",
                ident("order_id", n).alias("id"),
                (F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs"))
                .cast(MONEY)
                .alias("rev"),
            )
            for n in range(copies)
        ]
    )
    od = in_promos(od)
    if a.dedupe:
        od = od.withColumn(
            "rn",
            F.row_number().over(
                Window.partitionBy("promo", "id", "line_no").orderBy(
                    F.desc("exported_at")
                )
            ),
        ).where("rn = 1")
    orders = {
        r[0]: (r[1], int(r[2] * 100))
        for r in od.where("status <> 'cancelled'")
        .groupBy("promo")
        .agg(F.countDistinct("id"), F.sum("rev"))
        .collect()
    }
    I.write_report(a.out, [r[:3] for r in rows], counts, orders)
    print(
        f"[DONE] files={copies * len(ev_files + od_files)} file_bytes={copies * sum(map(os.path.getsize, ev_files + od_files))} work_seconds={time.time() - t0:.1f}",
        flush=True,
    )


if __name__ == "__main__":
    main()

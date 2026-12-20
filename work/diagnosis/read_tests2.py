import os

from pyspark.sql import SparkSession, functions as F

BASE = os.environ.get("KK_DATA", "/home/jovyan/data/history")
spark = SparkSession.builder.appName("read_tests2").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
KEYS = ("Caused by", "Failed to merge", "annot be converted", "ncompatible", "Cannot")


def attempt(label, fn):
    try:
        print(f"[OK]   {label}: {fn()}")
    except Exception as e:
        lines = [l.strip() for l in str(e).splitlines() if any(k in l for k in KEYS)]
        print(f"[FAIL] {label}: {type(e).__name__}: {' | '.join(lines[:2])[:300]}")


o1 = f"{BASE}/orders/export_date=2024-11-02"
o2 = f"{BASE}/orders/export_date=2025-08-02"
c_old = f"{BASE}/clickstream/year=2025/month=07"
c_new_day = f"{BASE}/clickstream/ingest_date=2025-07-13"
c_new_jul = f"{BASE}/clickstream/ingest_date=2025-07-*"

attempt(
    "G v1 customer_id int64 read as string, max length",
    lambda: (
        spark.read.schema("customer_id string")
        .parquet(o1)
        .agg(F.max(F.length("customer_id")).alias("maxlen"))
        .collect()[0]
        .asDict()
    ),
)
attempt(
    "H v2 customer_id string profile",
    lambda: (
        spark.read.parquet(o2)
        .agg(
            F.min(F.length("customer_id")).alias("minlen"),
            F.max(F.length("customer_id")).alias("maxlen"),
            F.count("customer_id").alias("nonnull"),
            F.count(F.lit(1)).alias("n"),
            F.count(F.when(F.col("customer_id").rlike("^[0-9]+$"), 1)).alias(
                "all_digits"
            ),
        )
        .collect()[0]
        .asDict()
    ),
)
attempt(
    "H2 v2 sample values",
    lambda: [
        r[0] for r in spark.read.parquet(o2).select("customer_id").limit(3).collect()
    ],
)
attempt(
    "I1 old event_ts native min/max",
    lambda: [
        str(x)
        for x in spark.read.parquet(c_old)
        .agg(F.min("event_ts"), F.max("event_ts"))
        .collect()[0]
    ],
)
attempt(
    "I2 old event_ts read as timestamp (LTZ) min/max",
    lambda: [
        str(x)
        for x in spark.read.schema("event_ts timestamp")
        .parquet(c_old)
        .agg(F.min("event_ts"), F.max("event_ts"))
        .collect()[0]
    ],
)
attempt(
    "I3 new day event_ts native min/max",
    lambda: [
        str(x)
        for x in spark.read.parquet(c_new_day)
        .agg(F.min("event_ts"), F.max("event_ts"))
        .collect()[0]
    ],
)
attempt(
    "J1 old price_ghs min/avg/max",
    lambda: (
        spark.read.parquet(c_old)
        .agg(F.min("price_ghs"), F.avg("price_ghs"), F.max("price_ghs"))
        .collect()[0]
        .asDict()
    ),
)
attempt(
    "J2 new price_pesewas/100 min/avg/max",
    lambda: (
        spark.read.parquet(c_new_day)
        .select((F.col("price_pesewas") / 100).alias("p"))
        .agg(F.min("p"), F.avg("p"), F.max("p"))
        .collect()[0]
        .asDict()
    ),
)


def overlap():
    old = spark.read.parquet(c_old).select("event_id")
    new = spark.read.parquet(c_new_jul).select("event_id")
    od, nd = old.distinct(), new.distinct()
    return {
        "old_rows": old.count(),
        "old_distinct": od.count(),
        "new_jul_rows": new.count(),
        "new_jul_distinct": nd.count(),
        "distinct_ids_in_both": od.join(nd, "event_id", "left_semi").count(),
    }


attempt("K overlap old 2025-07 vs new ingest_date=2025-07-*", overlap)
spark.stop()

import os

from pyspark.sql import SparkSession, functions as F

ROOT = os.environ.get("KK_DATA", "/home/jovyan/data/history")
CS = f"{ROOT}/clickstream"
spark = SparkSession.builder.appName("read_tests4").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
KEYS = ("Caused by", "Failed to merge", "annot be converted", "ncompatible", "Cannot")


def attempt(label, fn):
    try:
        print(f"[OK]   {label}: {fn()}")
    except Exception as e:
        lines = [l.strip() for l in str(e).splitlines() if any(k in l for k in KEYS)]
        print(
            f"[FAIL] {label}: {type(e).__name__}: {' | '.join(lines[:2]) or str(e)[:200]}"
        )


def zero_price():
    rows = (
        spark.read.parquet(f"{CS}/year=2025/month=07")
        .groupBy("event_type")
        .agg(
            F.count(F.lit(1)).alias("n"),
            F.count("price_ghs").alias("nonnull"),
            F.coalesce(F.sum((F.col("price_ghs") == 0).cast("int")), F.lit(0)).alias(
                "zero"
            ),
        )
        .orderBy("event_type")
        .collect()
    )
    return "\n   " + "\n   ".join(
        f"{r['event_type']}: n={r['n']:,} nonnull={r['nonnull']:,} zero={r['zero']:,}"
        for r in rows
    )


attempt("M1 old July price by event_type", zero_price)


def adjacent():
    pairs = [
        ("2024", "10", "2024", "11"),
        ("2024", "11", "2024", "12"),
        ("2024", "12", "2025", "01"),
        ("2025", "06", "2025", "07"),
    ]

    def ids(y, m):
        return (
            spark.read.parquet(f"{CS}/year={y}/month={m}").select("event_id").distinct()
        )

    out = []
    for y1, m1, y2, m2 in pairs:
        out.append(
            f"{y1}/{m1} vs {y2}/{m2}: ids in both = {ids(y1, m1).join(ids(y2, m2), 'event_id', 'left_semi').count():,}"
        )
    return "\n   " + "\n   ".join(out)


attempt("M2 adjacent old folders sharing event_id", adjacent)


def edges():
    old_pre = (
        spark.read.option("basePath", CS)
        .parquet(f"{CS}/year=*/month=*")
        .where("event_ts < '2024-10-01'")
        .count()
    )
    new = spark.read.option("basePath", CS).parquet(f"{CS}/ingest_date=*")
    cut = F.lit("2026-10-01").cast("timestamp")
    tail = (
        new.where(F.col("ingest_date").cast("date") >= F.lit("2026-09-30").cast("date"))
        .groupBy(F.col("ingest_date").cast("string").alias("ingest"))
        .agg(
            F.count(F.lit(1)).alias("rows"),
            F.sum((F.col("event_ts") < cut).cast("int")).alias("before_oct1"),
            F.min("event_ts").alias("min_ts"),
            F.max("event_ts").alias("max_ts"),
        )
        .orderBy("ingest")
        .collect()
    )
    return f"\n   old events before 2024-10-01: {old_pre:,}\n   " + "\n   ".join(
        f"ingest {r['ingest']}: rows={r['rows']:,} before_oct1={r['before_oct1']:,} {r['min_ts']} -> {r['max_ts']}"
        for r in tail
    )


attempt("M3 window edges", edges)


def orders_anti():
    # channel is F.min, not F.first: first() on an unordered group can change between runs.
    orders = (
        spark.read.parquet(f"{ROOT}/orders")
        .select("order_id", "order_ts", "channel")
        .groupBy("order_id")
        .agg(F.min("order_ts").alias("ts"), F.min("channel").alias("channel"))
    )
    old = (
        spark.read.option("basePath", CS)
        .parquet(f"{CS}/year=*/month=*")
        .select("order_id")
    )
    new = (
        spark.read.option("basePath", CS)
        .parquet(f"{CS}/ingest_date=*")
        .select("order_id")
    )
    cs = old.unionByName(new).where(F.col("order_id").isNotNull()).distinct()
    n = orders.count()
    miss = orders.join(cs, "order_id", "left_anti").cache()
    m = miss.count()
    by_month = (
        miss.groupBy(F.date_format("ts", "yyyy-MM").alias("k"))
        .count()
        .orderBy("k")
        .collect()
    )
    by_chan = miss.groupBy("channel").count().orderBy("channel").collect()
    return (
        f"\n   distinct orders={n:,} not_in_clickstream={m:,} matched={n - m:,}\n   by month: "
        + ", ".join(f"{r['k']}={r['count']:,}" for r in by_month)
        + "\n   by channel: "
        + ", ".join(f"{r['channel']}={r['count']:,}" for r in by_chan)
    )


attempt("M4 orders left-anti clickstream order_id", orders_anti)
spark.stop()

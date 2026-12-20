import os

from pyspark.sql import SparkSession, functions as F

ROOT = os.environ.get("KK_DATA", "/home/jovyan/data/history") + "/clickstream"
spark = SparkSession.builder.appName("read_tests3").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
KEYS = ("Caused by", "Failed to merge", "annot be converted", "ncompatible", "Cannot")


def attempt(label, fn):
    try:
        print(f"[OK]   {label}: {fn()}")
    except Exception as e:
        lines = [l.strip() for l in str(e).splitlines() if any(k in l for k in KEYS)]
        print(f"[FAIL] {label}: {type(e).__name__}: {' | '.join(lines[:2])[:300]}")


old = spark.read.option("basePath", ROOT).parquet(f"{ROOT}/year=*/month=*")


def old_folders():
    rows = (
        old.groupBy("year", "month")
        .agg(
            F.count(F.lit(1)).alias("rows"),
            F.min("event_ts").alias("min_ts"),
            F.max("event_ts").alias("max_ts"),
        )
        .orderBy("year", "month")
        .collect()
    )
    return "\n   " + "\n   ".join(
        f"{r['year']}/{r['month']} rows={r['rows']:,} {r['min_ts']} -> {r['max_ts']}"
        for r in rows
    )


attempt("L1 old folders vs event_ts range", old_folders)


def old_zero_price():
    rows = (
        spark.read.parquet(f"{ROOT}/year=2025/month=07")
        .groupBy("event_type")
        .agg(
            F.count(F.lit(1)).alias("n"),
            F.count("price_ghs").alias("nonnull"),
            F.sum((F.col("price_ghs") == 0).cast("int")).alias("zero"),
        )
        .orderBy("event_type")
        .collect()
    )
    return "\n   " + "\n   ".join(
        f"{r['event_type']}: n={r['n']:,} nonnull={r['nonnull']:,} zero={r['zero']:,}"
        for r in rows
    )


attempt("L2 old July price by event_type", old_zero_price)


def boundary():
    new = spark.read.option("basePath", ROOT).parquet(f"{ROOT}/ingest_date=2025-07-1*")
    rows = (
        new.groupBy(
            F.col("ingest_date").cast("string").alias("ingest"),
            F.to_date("event_ts").cast("string").alias("event_date"),
        )
        .count()
        .orderBy("ingest", "event_date")
        .collect()
    )
    o = (
        spark.read.parquet(f"{ROOT}/year=2025/month=07")
        .where("event_ts >= '2025-07-09'")
        .groupBy(F.to_date("event_ts").cast("string").alias("event_date"))
        .count()
        .orderBy("event_date")
        .collect()
    )
    return (
        "\n   OLD by event_date: "
        + ", ".join(f"{r['event_date']}={r['count']:,}" for r in o)
        + "\n   NEW (ingest -> event_date): "
        + ", ".join(f"{r['ingest']}->{r['event_date']}={r['count']:,}" for r in rows)
    )


attempt("L3 boundary by day", boundary)


def lag():
    new = spark.read.option("basePath", ROOT).parquet(f"{ROOT}/ingest_date=*")
    rows = (
        new.withColumn(
            "lag", F.datediff(F.col("ingest_date").cast("date"), F.to_date("event_ts"))
        )
        .groupBy("lag")
        .count()
        .orderBy("lag")
        .collect()
    )
    return "\n   " + ", ".join(f"lag{r['lag']}={r['count']:,}" for r in rows)


attempt(
    "L4 new layout: ingest_date minus event date (slowest, reads all 9,199 files)", lag
)
spark.stop()

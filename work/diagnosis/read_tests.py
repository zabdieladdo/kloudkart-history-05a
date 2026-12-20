import os

from pyspark.sql import SparkSession

BASE = os.environ.get("KK_DATA", "/home/jovyan/data/history")
spark = SparkSession.builder.appName("read_tests").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")


def attempt(label, fn):
    try:
        print(f"[OK]   {label}: {fn()}")
    except Exception as e:
        first = str(e).strip().splitlines()[0][:230]
        print(f"[FAIL] {label}: {type(e).__name__}: {first}")


print("session tz:", spark.conf.get("spark.sql.session.timeZone"))
print(
    "inferTimestampNTZ:", spark.conf.get("spark.sql.parquet.inferTimestampNTZ.enabled")
)

orders = f"{BASE}/orders"
attempt(
    "A orders whole folder, no schema, count",
    lambda: spark.read.parquet(orders).count(),
)
attempt(
    "B orders mergeSchema=true, count",
    lambda: spark.read.option("mergeSchema", "true").parquet(orders).count(),
)
attempt(
    "C orders customer_id as string, per variant",
    lambda: [
        spark.read.schema("customer_id string").parquet(p).count()
        for p in (
            f"{orders}/export_date=2024-11-02",
            f"{orders}/export_date=2025-08-02",
        )
    ],
)

old = f"{BASE}/clickstream/year=2025/month=07"
new = f"{BASE}/clickstream/ingest_date=2025-07-13"
attempt(
    "D old+new paths, no basePath, schema",
    lambda: spark.read.parquet(old, new).schema.simpleString(),
)
attempt(
    "E old+new paths, basePath=clickstream",
    lambda: (
        spark.read.option("basePath", f"{BASE}/clickstream")
        .parquet(old, new)
        .schema.simpleString()
    ),
)
# Hand-typed on purpose: this probe reproduces what happens when old files are read with the new layout's column names. It is not the pipeline's contract (work/jobs/schema_contract.py); do not copy it into pipeline code.
new_schema = (
    "event_id string, event_ts timestamp, price_pesewas long, app_version string"
)
attempt(
    "F old files read with the NEW names, null counts",
    lambda: (
        spark.read.schema(new_schema)
        .parquet(old)
        .selectExpr(
            "count(*) n", "count(price_pesewas) price_nn", "count(app_version) app_nn"
        )
        .collect()[0]
        .asDict()
    ),
)
spark.stop()

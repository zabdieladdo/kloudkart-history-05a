"""Where does the ingest CPU go? Two months of one layout each, adding one thing at a time, discarded sink, then a real scratch table."""

import glob
import sys
import time

sys.path.insert(0, "/home/jovyan/work/jobs")
import common as C  # noqa: E402
import ingest_events as I  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

spark = C.get_spark("ingest_profile")
spark.conf.set("spark.sql.files.maxPartitionBytes", C.INGEST_TASK_BYTES)
spark.conf.set("spark.sql.files.openCostInBytes", C.INGEST_OPEN_COST_BYTES)
new = I.new_by_month()["2026-03"]
old = [f"{I.ROOT}/year=2025/month=03"]
rd = lambda sch, ps: spark.read.schema(sch).option("basePath", I.ROOT).parquet(*ps)
N, O = (
    rd(C.ddl(C.SOURCE["events_new"]) + ", ingest_date date", new),
    rd(C.ddl(C.SOURCE["events_old"]) + ", year int, month int", old),
)


def t(label, df, sink="noop"):
    s = time.time()
    if sink == "noop":
        df.write.format("noop").mode("overwrite").save()
    else:
        df.writeTo("lake.learning.ingest_profile").using("iceberg").tableProperty(
            "write.parquet.compression-codec", sink
        ).createOrReplace()
    print(f"   {label} | {time.time() - s:.1f} s", flush=True)


t("warm-up", N)
t("new: plain read", N)
t("new: + path by regex split (current)", N.withColumn("p", C.rel_path("clickstream")))
cut = F.expr(
    "substring(_metadata.file_path, locate('/clickstream/', _metadata.file_path) + 13)"
)
t("new: + path by position", N.withColumn("p", cut))
t("new: + row number only", N.withColumn("r", F.col("_metadata.row_index")))
t("new: full shape (current)", I.read_new(spark, *new))
t("old: plain read", O)
t("old: + make_timestamp UTC (current)", O.withColumn("t", C.utc("event_ts")))
t("old: full shape (current)", I.read_old(spark, *old))
full = I.read_new(spark, *new).withColumn("run_id", F.lit("x"))
for codec in ("zstd", "snappy", "lz4"):
    t(f"new: full shape to Iceberg, {codec}", full, codec)
    print(
        "      size MB",
        spark.sql(
            "SELECT round(sum(file_size_in_bytes)/1048576) FROM lake.learning.ingest_profile.files"
        ).first()[0],
        flush=True,
    )
t(
    "new: full shape to Iceberg, zstd, without src_file and src_row",
    full.drop("src_file", "src_row"),
    "zstd",
)
t(
    "new: full shape to Iceberg, zstd, without event_id and session_id",
    full.drop("event_id", "session_id"),
    "zstd",
)
spark.sql("DROP TABLE lake.learning.ingest_profile PURGE")
spark.stop()

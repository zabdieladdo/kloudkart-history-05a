"""Print an order-independent content hash of every curated and quarantine table. Used by A14 (timezone) and to compare rebuilds."""

import sys

sys.path.insert(0, "/home/jovyan/work/jobs")
import common as C  # noqa: E402

spark = C.get_spark("table_hashes")
for t in C.TABLES:
    if (
        t.split(".")[0] in ("raw", "curated", "quarantine")
        and t != "quarantine.source_files"
        and spark.catalog.tableExists(C.table(t))
    ):
        print(f"   {t} {C.content_hash(spark.table(C.table(t)))}")
spark.stop()

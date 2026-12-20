"""Print an order-independent content hash of every raw, curated and quarantine table (not quarantine.source_files). Used by the session time zone check (KK_SESSION_TZ in jobs/common.py) and to compare rebuilds.

spark-submit /home/jovyan/work/tests/table_hashes.py

Read-only. Prints one line per table: "   <namespace.table> <hash>". There is no PASS or FAIL line: run it before and after a change and compare the lines; equal hashes mean equal content.
"""

import os
import sys

sys.path.insert(
    0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "jobs")
)
import common as C


def main():
    spark = C.get_spark("table_hashes")
    for t in C.TABLES:
        if (
            t.split(".")[0] in ("raw", "curated", "quarantine")
            and t != "quarantine.source_files"
            and spark.catalog.tableExists(C.table(t))
        ):
            print(f"   {t} {C.content_hash(spark.table(C.table(t)))}")
    spark.stop()


if __name__ == "__main__":
    main()

"""Bulk-buyer sensitivity: which customers does find_bulk return at other line thresholds? Reads and prints only.
curated.bulk_customers is never written here; its snapshot id is checked before and after.

  spark-submit /home/jovyan/work/tests/bulk_thresholds.py
"""

import sys

sys.path.insert(0, "/home/jovyan/work/jobs")
import common as C  # noqa: E402
from curate import find_bulk  # noqa: E402

THRESHOLDS = (1, 100, 1000)
spark = C.get_spark("bulk_thresholds")
lines = spark.table(C.table("curated.order_lines"))
before = C.snapshot(spark, "curated.bulk_customers")[0]
stored = [
    (r["customer_id"], r["bulk_lines"])
    for r in spark.table(C.table("curated.bulk_customers"))
    .orderBy("customer_id")
    .collect()
]
print(
    f"   source {C.table('curated.order_lines')}: {lines.count():,} lines; BULK_LINE_QTY={C.BULK_LINE_QTY}, BULK_MIN_LINES={C.BULK_MIN_LINES}"
)
print(f"   stored {C.table('curated.bulk_customers')}: {stored}")
for n in THRESHOLDS:
    got = [
        (r["customer_id"], r["bulk_lines"])
        for r in find_bulk(lines, min_lines=n).orderBy("customer_id").collect()
    ]
    print(
        f"   BULK_MIN_LINES={n}: {len(got)} customer(s) (customer_id, lines of {C.BULK_LINE_QTY}+ units) = {got}"
    )
after = C.snapshot(spark, "curated.bulk_customers")[0]
print(
    f"   {'PASS' if before == after else 'FAIL'} {C.table('curated.bulk_customers')} snapshot unchanged: {before} -> {after}"
)
spark.stop()

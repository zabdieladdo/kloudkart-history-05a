"""Drop day(order_ts) from curated.order_lines (metadata only) and prove that nothing else changed. Safe to run again.

spark-submit /home/jovyan/work/tests/drop_order_day.py

The comparison query covers the last WINDOW_DAYS whole days of order history, taken from the latest order_ts in the table, so it still means "the last 90 days" after the data is regenerated. The window is printed on the first line; the saved output in work/out/drop_order_day.txt was taken with 2026-07-03 to 2026-10-01.
"""

import datetime
import os
import sys
import time

sys.path.insert(
    0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "jobs")
)
import common as C
from ledger import job
from midlab_drill import state
from promo_table import promo_is_current

OL = "curated.order_lines"
WINDOW_DAYS = 90
Q = """SELECT to_date(o.order_ts) AS day, p.category, count(*) AS order_lines, count(DISTINCT o.order_id) AS orders, sum(o.revenue_ghs) AS revenue_ghs
       FROM {t} o JOIN {p} p ON o.product_id = p.product_id
       WHERE o.order_ts >= timestamp'{start}T00:00:00Z' AND o.order_ts < timestamp'{end}T00:00:00Z' AND o.status <> 'cancelled' GROUP BY 1, 2 ORDER BY 1, 2"""
out, bad = [], 0


def say(s):
    out.append(s)
    print("   " + s, flush=True)


def check(what, ok):
    global bad
    bad += not ok
    say(f"{'PASS' if ok else 'FAIL'} | {what}")


def window(spark):
    """(start, end) of the last WINDOW_DAYS whole days; end is the day after the latest order."""
    end = spark.sql(
        f"SELECT date_add(to_date(max(order_ts)), 1) FROM {C.table(OL)}"
    ).first()[0]
    return end - datetime.timedelta(days=WINDOW_DAYS), end


with job("drop_order_day") as run:
    spark = run.spark
    start, end = window(spark)
    say(f"window: {start} to {end} ({WINDOW_DAYS} days)")

    def look():
        """What the check compares before and after: content hash, window query rows, snapshot id and data files."""
        content_hash = C.content_hash(spark.table(C.table(OL)))
        rows = [
            tuple(r)
            for r in spark.sql(
                Q.format(
                    t=C.table(OL),
                    p=C.table("curated.products"),
                    start=start,
                    end=end,
                )
            ).collect()
        ]
        snapshot, files = state(spark, OL)
        return {
            "hash": content_hash,
            "rows": rows,
            "snapshot": snapshot,
            "files": files,
        }

    before = look()
    say(f"before: new writes use {C.partition_fields(spark, OL)}")
    t0 = time.time()
    if "days(order_ts)" in C.partition_fields(spark, OL):
        spark.sql(f"ALTER TABLE {C.table(OL)} DROP PARTITION FIELD day(order_ts)")
    secs = time.time() - t0
    after = look()
    say(f"after: new writes use {C.partition_fields(spark, OL)}; {secs:.2f} s")
    check(
        "new writes use months only",
        C.partition_fields(spark, OL) == ["months(order_ts)"],
    )
    check(
        f"{C.table(OL)}: content hash {before['hash']} -> {after['hash']}",
        before["hash"] == after["hash"],
    )
    check(
        f"{WINDOW_DAYS}-day query: {len(before['rows'])} rows -> {len(after['rows'])} rows, all values equal; {sum(r[2] for r in after['rows']):,} lines, {sum(r[4] for r in after['rows']):,} GHS",
        before["rows"] == after["rows"],
    )
    check(
        f"{len(before['files'])} data files -> {len(after['files'])}, none changed on disk; snapshot {before['snapshot']} -> {after['snapshot']}",
        (before["snapshot"], before["files"]) == (after["snapshot"], after["files"]),
    )
    partition_columns = (
        spark.table(f"{C.table(OL)}.files").schema["partition"].dataType.names
    )
    if "order_ts_day" in partition_columns:
        by_day = spark.sql(
            f"SELECT count(partition.order_ts_day) FROM {C.table(OL)}.files"
        ).first()[0]
    else:
        by_day = "column absent (no file has a day partition field)"
    say(
        f"files still split by day (March 2026, until that month is next rewritten): {by_day}"
    )
    ok, why = promo_is_current(spark)
    check(f"promo_is_current: {why}", ok)
    say("RESULT " + ("FAIL" if bad else "PASS"))
    if not C.PREFIX:
        with open(f"{C.OUT}/drop_order_day.txt", "w") as f:
            f.write("\n".join(out) + "\n")
    if bad:
        raise AssertionError(f"{bad} checks failed")

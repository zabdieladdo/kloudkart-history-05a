"""Drop day(order_ts) from curated.order_lines (metadata only) and prove that nothing else changed. Safe to run again.

spark-submit /home/jovyan/work/tests/drop_order_day.py
"""

import sys
import time

sys.path.insert(0, "/home/jovyan/work/jobs")
import common as C  # noqa: E402
from ledger import job  # noqa: E402
from midlab_drill import state  # noqa: E402
from promo_table import promo_is_current  # noqa: E402

OL = "curated.order_lines"
Q = """SELECT to_date(o.order_ts) AS day, p.category, count(*) AS order_lines, count(DISTINCT o.order_id) AS orders, sum(o.revenue_ghs) AS revenue_ghs
       FROM {t} o JOIN {p} p ON o.product_id = p.product_id
       WHERE o.order_ts >= timestamp'2026-07-03T00:00:00Z' AND o.order_ts < timestamp'2026-10-01T00:00:00Z' AND o.status <> 'cancelled' GROUP BY 1, 2 ORDER BY 1, 2"""
out, bad = [], 0


def say(s):
    out.append(s)
    print("   " + s, flush=True)


def check(what, ok):
    global bad
    bad += not ok
    say(f"{'PASS' if ok else 'FAIL'} | {what}")


with job("drop_order_day") as run:
    spark = run.spark
    look = lambda: (
        C.content_hash(spark.table(C.table(OL))),
        [
            tuple(r)
            for r in spark.sql(
                Q.format(t=C.table(OL), p=C.table("curated.products"))
            ).collect()
        ],
        state(spark, OL),
    )
    h0, q0, (s0, f0) = look()
    say(f"before: new writes use {C.partition_fields(spark, OL)}")
    t0 = time.time()
    if "days(order_ts)" in C.partition_fields(spark, OL):
        spark.sql(f"ALTER TABLE {C.table(OL)} DROP PARTITION FIELD day(order_ts)")
    secs = time.time() - t0
    h1, q1, (s1, f1) = look()
    say(f"after: new writes use {C.partition_fields(spark, OL)}; {secs:.2f} s")
    check(
        "new writes use months only",
        C.partition_fields(spark, OL) == ["months(order_ts)"],
    )
    check(f"{C.table(OL)}: content hash {h0} -> {h1}", h0 == h1)
    check(
        f"90-day query: {len(q0)} rows -> {len(q1)} rows, all values equal; {sum(r[2] for r in q1):,} lines, {sum(r[4] for r in q1):,} GHS",
        q0 == q1,
    )
    check(
        f"{len(f0)} data files -> {len(f1)}, none changed on disk; snapshot {s0} -> {s1}",
        (s0, f0) == (s1, f1),
    )
    by_day = (
        spark.sql(
            f"SELECT count(partition.order_ts_day) FROM {C.table(OL)}.files"
        ).first()[0]
        if "order_ts_day"
        in spark.table(f"{C.table(OL)}.files").schema["partition"].dataType.names
        else "not shown"
    )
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

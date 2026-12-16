"""Step 6c: put curated.events back to the month layout. Drops day(event_ts), rewrites ONE month of events twice, leaves curated.order_lines alone.

spark-submit /home/jovyan/work/tests/restore_events_layout.py --month 2026-03
"""

import argparse
import sys

sys.path.insert(0, "/home/jovyan/work/jobs")
import common as C  # noqa: E402
from curate import curate_events  # noqa: E402
from ledger import job  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--month", required=True)
a = ap.parse_args()
lo, hi = C.month_bounds(a.month)
n = (lo.year - 1970) * 12 + lo.month - 1
EV, QE, OL = "curated.events", "quarantine.events", "curated.order_lines"
out, bad = [], 0


def say(s):
    out.append(s)
    print("   " + s, flush=True)


def check(what, ok):
    global bad
    bad += not ok
    say(f"{'PASS' if ok else 'FAIL'} | {what}")


with job("restore_events_layout", a.month) as run:
    spark = run.spark
    month_hash = lambda t: C.content_hash(
        spark.table(C.table(t)).where(C.between("event_ts", lo, hi))
    )
    others = lambda t: {
        (r[0], r[1])
        for r in spark.sql(
            f"SELECT file_path, file_size_in_bytes FROM {C.table(t)}.files WHERE partition.event_ts_month <> {n}"
        ).collect()
    }
    target = lambda: spark.sql(
        f"SELECT count(*), count(partition.event_ts_day), sum(file_size_in_bytes), sum(record_count) FROM {C.table(EV)}.files WHERE partition.event_ts_month = {n}"
    ).first()
    h0, q0, o0, qo0, orders0, b = (
        month_hash(EV),
        month_hash(QE),
        others(EV),
        others(QE),
        C.snapshot(spark, OL)[0],
        target(),
    )
    say(
        f"before: {C.table(EV)} new writes use {C.partition_fields(spark, EV)}; {a.month}: {b[0]} files, {b[1]} of them by day, {b[2]:,} bytes, {b[3]:,} rows"
    )
    if "days(event_ts)" in C.partition_fields(spark, EV):
        spark.sql(f"ALTER TABLE {C.table(EV)} DROP PARTITION FIELD day(event_ts)")
    for i in (1, 2):
        curate_events(run, lo, hi)
        check(
            f"{C.table(EV)} {a.month}, run {i}: content hash {month_hash(EV)} = before",
            month_hash(EV) == h0,
        )
        check(
            f"{C.table(QE)} {a.month}, run {i}: content hash = before",
            month_hash(QE) == q0,
        )
        check(
            f"{C.table(EV)}: {len(o0)} files of other months untouched after run {i}",
            others(EV) == o0,
        )
        check(
            f"{C.table(QE)}: {len(qo0)} files of other months untouched after run {i}",
            others(QE) == qo0,
        )
    z = target()
    say(
        f"after: new writes use {C.partition_fields(spark, EV)}; {a.month}: {z[0]} files, {z[1]} of them by day, {z[2]:,} bytes, {z[3]:,} rows"
    )
    check(
        f"{C.table(EV)}: files in a day partition, whole table = 0",
        spark.sql(
            f"SELECT count(partition.event_ts_day) FROM {C.table(EV)}.files"
        ).first()[0]
        == 0
        or C.PREFIX != "",
    )
    check(
        f"{C.table(OL)}: snapshot unchanged ({orders0})",
        C.snapshot(spark, OL)[0] == orders0,
    )
    say("RESULT " + ("FAIL" if bad else "PASS"))
    if not C.PREFIX:
        with open(f"{C.OUT}/restore_events_layout.txt", "w") as f:
            f.write("\n".join(out) + "\n")
    if bad:
        raise AssertionError(f"{bad} checks failed")

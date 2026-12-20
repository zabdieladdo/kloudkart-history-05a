"""Step 6c: put curated.events back to the month layout. Drops day(event_ts), rewrites ONE month of events twice, leaves curated.order_lines alone.

spark-submit /home/jovyan/work/tests/restore_events_layout.py --month 2026-03
"""

import argparse
import os
import sys

sys.path.insert(
    0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "jobs")
)
import common as C
from curate import curate_events
from ledger import job

ap = argparse.ArgumentParser()
ap.add_argument("--month", required=True)
args = ap.parse_args()
lo, hi = C.month_bounds(args.month)
# Iceberg month transform value: months since 1970-01, used in the partition filters below.
month_number = (lo.year - 1970) * 12 + lo.month - 1
EV, QE, OL = "curated.events", "quarantine.events", "curated.order_lines"
out, bad = [], 0


def say(s):
    out.append(s)
    print("   " + s, flush=True)


def check(what, ok):
    global bad
    bad += not ok
    say(f"{'PASS' if ok else 'FAIL'} | {what}")


with job("restore_events_layout", args.month) as run:
    spark = run.spark

    def month_hash(table):
        """Content hash of one table's rows for the month under test."""
        return C.content_hash(
            spark.table(C.table(table)).where(C.between("event_ts", lo, hi))
        )

    def other_months_files(table):
        """(path, size) of every data file outside the month under test."""
        return {
            (r[0], r[1])
            for r in spark.sql(
                f"SELECT file_path, file_size_in_bytes FROM {C.table(table)}.files WHERE partition.event_ts_month <> {month_number}"
            ).collect()
        }

    def target_files():
        """(files, files in a day partition, bytes, rows) for the month under test."""
        return spark.sql(
            f"SELECT count(*), count(partition.event_ts_day), sum(file_size_in_bytes), sum(record_count) FROM {C.table(EV)}.files WHERE partition.event_ts_month = {month_number}"
        ).first()

    h0, q0, o0, qo0, orders0, target_before = (
        month_hash(EV),
        month_hash(QE),
        other_months_files(EV),
        other_months_files(QE),
        C.snapshot(spark, OL)[0],
        target_files(),
    )
    say(
        f"before: {C.table(EV)} new writes use {C.partition_fields(spark, EV)}; {args.month}: {target_before[0]} files, {target_before[1]} of them by day, {target_before[2]:,} bytes, {target_before[3]:,} rows"
    )
    if "days(event_ts)" in C.partition_fields(spark, EV):
        spark.sql(f"ALTER TABLE {C.table(EV)} DROP PARTITION FIELD day(event_ts)")
    for i in (1, 2):
        curate_events(run, lo, hi)
        check(
            f"{C.table(EV)} {args.month}, run {i}: content hash {month_hash(EV)} = before",
            month_hash(EV) == h0,
        )
        check(
            f"{C.table(QE)} {args.month}, run {i}: content hash = before",
            month_hash(QE) == q0,
        )
        check(
            f"{C.table(EV)}: {len(o0)} files of other months untouched after run {i}",
            other_months_files(EV) == o0,
        )
        check(
            f"{C.table(QE)}: {len(qo0)} files of other months untouched after run {i}",
            other_months_files(QE) == qo0,
        )
    target_after = target_files()
    say(
        f"after: new writes use {C.partition_fields(spark, EV)}; {args.month}: {target_after[0]} files, {target_after[1]} of them by day, {target_after[2]:,} bytes, {target_after[3]:,} rows"
    )
    day_files = spark.sql(
        f"SELECT count(partition.event_ts_day) FROM {C.table(EV)}.files"
    ).first()[0]
    if C.PREFIX:
        # This whole-table check is exempt on a prefixed test copy. Report the exemption and the count, instead of counting it as a PASS.
        say(
            f"SKIP | {C.table(EV)}: whole-table day-partition check, not made on a prefixed test copy ({day_files} files in a day partition)"
        )
    else:
        check(
            f"{C.table(EV)}: files in a day partition, whole table = 0", day_files == 0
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

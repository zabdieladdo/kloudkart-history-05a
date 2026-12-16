"""Mid-lab drill, rehearsed on 2026-12-15 (the client's request has not been received): add a column and a partition field to the live
curated.order_lines without rewriting a data file. Safe to run again: finished steps are skipped, and then nothing is written to the table.

  spark-submit /home/jovyan/work/jobs/midlab_drill.py              the drill
  spark-submit /home/jovyan/work/jobs/midlab_drill.py --report     file layout only, changes nothing

1. ADD COLUMNS correction_reason, filled for the corrected lines only
2. ADD PARTITION FIELD day(order_ts). Existing files keep the month layout; only later writes split by day. curated.events stays by month.
Order of a final rebuild: docs/final_rebuild_order.md
https://iceberg.apache.org/docs/1.11.0/spark-ddl/
"""

import argparse
import os
import time
from urllib.parse import urlparse

from pyspark.sql import functions as F

import common as C
from ledger import job

OL, EV = "curated.order_lines", "curated.events"
KEY = ["order_id", "line_no"]
lines, bad = [], 0


def say(s):
    lines.append(s)
    print("   " + s, flush=True)


def check(what, got, want):
    global bad
    bad += got != want
    say(
        f"{'PASS' if got == want else 'FAIL'} | {what} | expected {want:,} | observed {got:,}"
    )


def state(spark, name):
    """Snapshot id, and every live data file with its size and modification time on disk."""
    disk = {}
    for r in (
        spark.table(f"{C.table(name)}.files")
        .where("content = 0")
        .select("file_path")
        .collect()
    ):
        st = os.stat(urlparse(r[0]).path)
        disk[r[0]] = (st.st_size, st.st_mtime_ns)
    return C.snapshot(spark, name)[0], disk


def step(spark, name, label, sql, new_snapshot):
    """Run `sql`, time it, and prove that no data file was removed or touched."""
    snap0, f0 = state(spark, name)
    t0 = time.time()
    for q in sql:
        spark.sql(q)
    secs = time.time() - t0
    snap1, f1 = state(spark, name)
    say(
        f"STEP | {C.table(name)} | {label} | {secs:.2f} s | data files {len(f0):,} -> {len(f1):,} | snapshot {snap0} -> {snap1}"
    )
    check(
        f"{C.table(name)}: data files removed or changed on disk",
        sum(f1.get(k) != v for k, v in f0.items()),
        0,
    )
    if not new_snapshot:
        check(f"{C.table(name)}: new data files", len(set(f1) - set(f0)), 0)
        check(f"{C.table(name)}: new snapshots", int(snap0 != snap1), 0)


def layout(spark):
    for name in (OL, EV):
        ts = "order_ts" if name == OL else "event_ts"
        files = spark.table(f"{C.table(name)}.files")
        by_day = (
            F.col(f"partition.{ts}_day").isNotNull()
            if f"{ts}_day" in files.schema["partition"].dataType.names
            else F.lit(False)
        )
        f = files.withColumn("by_day", by_day).withColumn(
            "month",
            F.date_format(
                F.add_months(F.lit("1970-01-01"), F.col(f"partition.{ts}_month")),
                "yyyy-MM",
            ),
        )
        say(
            f"LAYOUT | {C.table(name)} | new writes use {', '.join(C.partition_fields(spark, name))}"
        )
        for r in (
            f.groupBy("by_day", "content")
            .agg(
                F.count("*"),
                F.sum("record_count"),
                F.sum("file_size_in_bytes"),
                F.countDistinct("month"),
                F.min("month"),
                F.max("month"),
            )
            .orderBy("by_day", "content")
            .collect()
        ):
            say(
                f"LAYOUT | {C.table(name)} | {'month + day' if r[0] else 'month only, day is null'} | {'data' if r[1] == 0 else 'delete'} files {r[2]:,} | rows {r[3]:,} | {r[4] / 1e6:,.2f} MB | months {r[5]}: {r[6]} to {r[7]}"
            )


def drill(run):
    spark, ol = run.spark, C.table(OL)
    rest = ("run_id", "quarantined_at", "correction_reason")
    before = C.content_hash(spark.table(ol), exclude=rest)

    if "correction_reason" in spark.table(ol).columns:
        say(f"SKIP | {ol} already has correction_reason")
    else:
        step(
            spark,
            OL,
            "ADD COLUMNS correction_reason",
            [
                f"ALTER TABLE {ol} ADD COLUMNS (correction_reason string COMMENT 'Finance reason for the corrected discount. Empty when the line was not corrected.')"
            ],
            False,
        )
        check(
            f"{ol}: lines with a reason before the fill",
            spark.table(ol).where("correction_reason IS NOT NULL").count(),
            0,
        )
        # merge-on-read: the changed rows go to a new small file and a delete file marks the old ones. The default, copy-on-write, rewrites the whole March 2026 file.
        step(
            spark,
            OL,
            "fill correction_reason (MERGE, merge-on-read)",
            [
                f"ALTER TABLE {ol} SET TBLPROPERTIES ('write.merge.mode'='merge-on-read')",
                f"MERGE INTO {ol} t USING {C.table('curated.corrections_applied')} s ON t.order_id = s.order_id AND t.line_no = s.line_no WHEN MATCHED THEN UPDATE SET t.correction_reason = s.reason",
                f"ALTER TABLE {ol} UNSET TBLPROPERTIES ('write.merge.mode')",
            ],
            True,
        )
    filled, ca = (
        spark.table(ol).where("correction_reason IS NOT NULL"),
        spark.table(C.table("curated.corrections_applied")),
    )
    check(
        f"{ol}: lines with a reason = rows of {C.table('curated.corrections_applied')}",
        filled.count(),
        ca.count(),
    )
    check(
        f"{ol} with a reason ANTI {C.table('curated.corrections_applied')}",
        filled.join(ca, KEY, "left_anti").count(),
        0,
    )
    check(
        f"{C.table('curated.corrections_applied')} ANTI {ol} with a reason",
        ca.join(filled, KEY, "left_anti").count(),
        0,
    )
    check(
        f"{ol}: all other columns changed (1 = yes)",
        int(C.content_hash(spark.table(ol), exclude=rest) != before),
        0,
    )

    if "days(order_ts)" in C.partition_fields(spark, OL):
        say(f"SKIP | {ol} is already partitioned by day(order_ts)")
    else:
        step(
            spark,
            OL,
            "ADD PARTITION FIELD day(order_ts)",
            [f"ALTER TABLE {ol} ADD PARTITION FIELD day(order_ts)"],
            False,
        )
    layout(spark)
    run.rows_out = filled.count()
    say(f"RESULT {'PASS' if not bad else 'FAIL'}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--report", action="store_true")
    if ap.parse_args().report:
        layout(C.get_spark("midlab_report"))
    else:
        with job("midlab_drill") as r:
            drill(r)
            with open(
                f"{C.OUT}/midlab_drill{'_' + C.PREFIX.strip('_') if C.PREFIX else ''}.txt",
                "w",
            ) as f:
                f.write("\n".join(lines) + "\n")
            if bad:
                raise AssertionError(f"{bad} drill checks failed")

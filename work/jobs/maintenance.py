"""Iceberg table maintenance. DRY RUN unless --apply is given. https://iceberg.apache.org/docs/1.11.0/spark-procedures/

  spark-submit /home/jovyan/work/jobs/maintenance.py                                           report only, every table
  spark-submit /home/jovyan/work/jobs/maintenance.py --table curated.events --action rewrite --apply

rewrite   merge small data files; the old files stay until their snapshots expire
expire    drop snapshots older than --older-than-days, always keeping the newest KEEP_SNAPSHOTS. Rollback to a dropped snapshot is impossible.
orphans   list files no snapshot refers to. Report only: runbooks/recovery.md step 8 requires an approved list before anything is removed.
"""

import argparse

from pyspark.sql import functions as F

import common as C
from ledger import acquire, release

# 7 days, at least 5 snapshots. Raw is read-only and a rebuild takes about 15 min, so snapshots serve rollback and drill evidence, not audit
# (curated.corrections_applied serves Finance audit). Indefinite retention is rejected: every rebuild rewrites whole tables, so storage grows without
# bound. Expiry stays off on full tables until drill 1 is over. Record snapshot ids in each post-mortem before they expire.
SNAPSHOT_DAYS = 7
KEEP_SNAPSHOTS = 5  # [Assumption] never fewer than this per table
ORPHAN_DAYS = 3  # Iceberg's default; 1.11.0 refuses less than 24 hours
SMALL_FILE_BYTES = (
    384 * 1024 * 1024
)  # 75% of the 512 MB target, the size below which rewrite_data_files picks a file
MIN_INPUT_FILES = 5  # its default: a partition with fewer small files is left alone


def call(spark, proc, **args):
    """Literals, because bound parameters fail once the Iceberg extensions are loaded."""
    return spark.sql(
        f"CALL {C.CATALOG}.system.{proc}("
        + ", ".join(f"{k} => {v}" for k, v in args.items())
        + ")"
    ).collect()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument(
        "--table", choices=list(C.TABLES), help="one table, for example curated.events"
    )
    ap.add_argument(
        "--action",
        choices=["rewrite", "expire", "orphans"],
        help="default: report all three",
    )
    ap.add_argument("--older-than-days", type=int, default=SNAPSHOT_DAYS)
    ap.add_argument(
        "--apply",
        action="store_true",
        help="make the change; needs --table and --action",
    )
    a = ap.parse_args()
    if a.apply and (not a.table or a.action not in ("rewrite", "expire")):
        ap.error(
            "--apply needs --table and --action rewrite or expire; orphan files are only listed, see runbooks/recovery.md step 8"
        )
    run_id = C.new_run_id("maintenance")
    acquire(run_id)
    try:
        spark = C.get_spark("maintenance")
        cutoff = lambda days: (
            f"TIMESTAMP '{C.dt.datetime.now(C.dt.timezone.utc) - C.dt.timedelta(days=days):%Y-%m-%d %H:%M:%S}+00:00'"
        )
        print("   " + ("APPLY" if a.apply else "DRY RUN: nothing is changed"))
        print(
            "   table | data files | MB | partitions to merge | small files in them | snapshots | to expire | orphan files"
        )
        for name in [a.table] if a.table else C.TABLES:
            t = C.table(name)
            if not spark.catalog.tableExists(t):
                continue
            files = spark.table(f"{t}.files").where("content = 0")
            n, size = files.agg(F.count("*"), F.sum("file_size_in_bytes")).first()
            by = (
                files.where(F.col("file_size_in_bytes") < SMALL_FILE_BYTES)
                .groupBy(*(["partition"] if "partition" in files.columns else []))
                .count()
                .where(F.col("count") >= MIN_INPUT_FILES)
            )
            parts, small = by.agg(F.count("*"), F.sum("count")).first()
            snaps = (
                spark.table(f"{t}.snapshots")
                .orderBy(F.desc("committed_at"))
                .select("committed_at")
                .collect()
            )
            old = (
                spark.table(f"{t}.snapshots")
                .where(f"committed_at < {cutoff(a.older_than_days)}")
                .count()
            )
            orphans = (
                len(
                    call(
                        spark,
                        "remove_orphan_files",
                        table=f"'{t}'",
                        older_than=cutoff(ORPHAN_DAYS),
                        dry_run="true",
                    )
                )
                if a.action in (None, "orphans")
                else "-"
            )
            print(
                f"   {t} | {n} | {(size or 0) / 1e6:,.0f} | {parts} | {small or 0} | {len(snaps)} | {min(old, max(len(snaps) - KEEP_SNAPSHOTS, 0))} | {orphans}",
                flush=True,
            )
            if a.apply and a.action == "rewrite":
                print(
                    "   rewritten files, added files, bytes:",
                    *call(spark, "rewrite_data_files", table=f"'{t}'")[0][:3],
                )
            if a.apply and a.action == "expire":
                print(
                    "   deleted files:",
                    call(
                        spark,
                        "expire_snapshots",
                        table=f"'{t}'",
                        older_than=cutoff(a.older_than_days),
                        retain_last=KEEP_SNAPSHOTS,
                    )[0],
                )
    finally:
        release(run_id)


if __name__ == "__main__":
    main()

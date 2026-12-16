"""Run ledger (ops.run_ledger) and the single-writer guard.

The catalog is a file-system one and is not safe for two writers, so every job takes one lock file first and
fails at once if it is held. A killed job leaves its lock behind on purpose; after checking, release it with:
  spark-submit /home/jovyan/work/jobs/ledger.py --release-stale
"""

import argparse
import json
import os
import sys
import time
from contextlib import contextmanager

from pyspark.sql import functions as F

import common as C

LOCK = f"{C.LAKE_ROOT}/pipeline.lock"  # one lock for the whole catalog, test prefixes included


def lit(v):
    """SQL literal. Bound parameters (spark.sql(..., args=)) fail here with UNBOUND_SQL_PARAMETER once the Iceberg extensions are loaded."""
    return (
        "NULL"
        if v is None
        else str(v)
        if isinstance(v, int)
        else "'"
        + str(v).replace("\\", "\\\\").replace("'", "\\'").replace("\n", " ")
        + "'"
    )


class WriterBusy(Exception):
    pass


class PromoStale(Exception):
    """The curated tables were written but the promotion table was not refreshed. The job fails with this status in the ledger."""

    ledger_status = "PROMO_STALE"


def _start_ticks(pid):
    try:
        with open(f"/proc/{pid}/stat") as f:
            return f.read().rsplit(")", 1)[1].split()[19]
    except (FileNotFoundError, ProcessLookupError):
        return None


def lock_state():
    """None, or (details, alive)."""
    try:
        with open(LOCK) as f:
            d = json.load(f)
    except FileNotFoundError:
        return None
    return d, _start_ticks(d["pid"]) == d["start_ticks"]


def acquire(run_id):
    """True if this call took the lock, False if this same process already holds it (a job inside rebuild.py)."""
    st = lock_state()
    if st and st[1] and st[0]["pid"] == os.getpid():
        return False
    me = {
        "run_id": run_id,
        "pid": os.getpid(),
        "start_ticks": _start_ticks(os.getpid()),
        "since": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }
    tmp = f"{LOCK}.{os.getpid()}"
    with open(tmp, "w") as f:
        json.dump(me, f)
    try:
        os.link(
            tmp, LOCK
        )  # atomic: fails if the lock exists, and is never seen half-written
    except FileExistsError:
        d, alive = lock_state() or ({}, False)
        raise WriterBusy(
            f"lock held by {d} ({'running' if alive else 'process gone: check the tables, then ledger.py --release-stale'})"
        ) from None
    finally:
        os.unlink(tmp)
    return True


def release(run_id):
    st = lock_state()
    if st and st[0]["run_id"] == run_id:
        os.unlink(LOCK)


class Run:
    def __init__(self, spark, run_id):
        self.spark, self.run_id = spark, run_id
        self.rows_in = self.rows_out = self.rows_quarantined = 0
        self.snapshots = {}

    def wrote(self, name, result, kind="out"):
        sid, n = result
        self.snapshots[name] = sid
        if kind == "out":
            self.rows_out += n
        elif kind == "quarantine":
            self.rows_quarantined += n


@contextmanager
def job(name, args=""):
    """Lock, session, ledger row, and a FAILED (or PROMO_STALE) row with the error if anything raises."""
    run_id = C.new_run_id(name)
    outer = acquire(run_id)
    t0 = time.time()
    try:
        spark = C.get_spark(name)
        C.ensure_table(spark, "ops.run_ledger")
        led = C.table("ops.run_ledger")
        spark.sql(
            f"INSERT INTO {led} VALUES ({lit(run_id)}, {lit(name)}, {lit(args)}, current_timestamp(), NULL, 'RUNNING', NULL, NULL, NULL, NULL, NULL)"
        )
        run = Run(spark, run_id)

        def close(status, err=None):
            spark.sql(
                f"UPDATE {led} SET ended_at = current_timestamp(), status = {lit(status)}, rows_in = {run.rows_in}, rows_out = {run.rows_out}, "
                f"rows_quarantined = {run.rows_quarantined}, snapshot_ids = {lit(json.dumps(run.snapshots))}, error = {lit(err)} WHERE run_id = {lit(run_id)}"
            )

        t1 = time.time()
        try:
            yield run
        except BaseException as e:
            close(
                getattr(e, "ledger_status", "FAILED"),
                f"{type(e).__name__}: {str(e)[:500]}",
            )
            raise
        print(
            f"[TIME] {'outer' if outer else 'inner'} {name} work_seconds={time.time() - t1:.1f}",
            flush=True,
        )
        close("SUCCEEDED")
        print(
            f"[DONE] {name} {args} run_id={run_id} rows_in={run.rows_in:,} rows_out={run.rows_out:,} "
            f"rows_quarantined={run.rows_quarantined:,} seconds={time.time() - t0:.1f}",
            flush=True,
        )
    finally:
        if outer:
            release(run_id)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--release-stale", action="store_true")
    a = ap.parse_args()
    st = lock_state()
    print("lock:", st or "free")
    if a.release_stale and st:
        if st[1]:
            sys.exit("refused: the process holding the lock is still running")
        os.unlink(LOCK)
        print("released")
    s = C.get_spark("ledger")
    if s.catalog.tableExists(C.table("ops.run_ledger")):
        if a.release_stale and st:
            s.sql(
                f"UPDATE {C.table('ops.run_ledger')} SET status = 'INTERRUPTED', ended_at = current_timestamp() WHERE status = 'RUNNING' AND run_id = {lit(st[0]['run_id'])}"
            )
        s.table(C.table("ops.run_ledger")).orderBy(F.desc("started_at")).drop(
            "snapshot_ids"
        ).show(20, False)
    s.stop()

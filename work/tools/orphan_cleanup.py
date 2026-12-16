#!/usr/bin/env python3
"""Controlled orphan-file cleanup for ONE Iceberg table (runbooks/recovery.md, Section 4, Step 8).

Modes (no default):
  discover  List orphan candidates older than the cutoff WITHOUT deleting anything,
            and write a manifest.
  remove    Delete ONLY the candidates in a manifest that a person has approved
            (set "approved_by" in the manifest after reviewing it).

Run inside the spark container with no other Spark application running:
  spark-submit orphan_cleanup.py --mode discover --table lake.<ns>.<table> \
      --cutoff-utc 2026-12-14T15:09:47Z --expected-snapshot <id> --manifest <file.json>
  (review the manifest, set "approved_by", then the same command with --mode remove)

Exit codes: 0 success, 2 refused, 1 unexpected error.
"""

import argparse
import json
import os
import re
import sys
from datetime import datetime, timezone
from threading import Lock
from urllib.parse import urlparse


class Refused(Exception):
    pass


def utc_now():
    return datetime.now(timezone.utc)


def stamp(label):
    print(f"{utc_now().strftime('%Y-%m-%dT%H:%M:%SZ')} {label}", flush=True)


def canon(path):
    return os.path.normpath(urlparse(str(path)).path)


def inside(path, location):
    return path.startswith(location.rstrip("/") + "/")


def parse_cutoff(text):
    try:
        cutoff = datetime.strptime(text, "%Y-%m-%dT%H:%M:%SZ").replace(
            tzinfo=timezone.utc
        )
    except ValueError:
        raise Refused("cutoff must look like 2026-12-14T15:09:47Z (UTC)")
    if cutoff > utc_now():
        raise Refused(
            "cutoff is in the future; use a time just after the failed writer stopped"
        )
    return cutoff


class Collector:
    """Records candidate paths; deletes nothing."""

    def __init__(self):
        self.paths = set()
        self.lock = Lock()

    def accept(self, path):
        with self.lock:
            self.paths.add(canon(path))

    class Java:
        implements = ["java.util.function.Consumer"]


class Deleter:
    """Deletes only approved, unreferenced paths inside the table location."""

    def __init__(self, file_io, approved, referenced, location):
        self.file_io = file_io
        self.approved = approved
        self.referenced = referenced
        self.location = location
        self.deleted = set()
        self.blocked = set()
        self.lock = Lock()

    def accept(self, path):
        raw = str(path)
        p = canon(raw)
        with self.lock:
            if (
                p not in self.approved
                or p in self.referenced
                or not inside(p, self.location)
            ):
                self.blocked.add(p)
                return
            self.file_io.deleteFile(raw)
            self.deleted.add(p)
            print("REMOVED:", p, flush=True)

    class Java:
        implements = ["java.util.function.Consumer"]


def current_snapshot(table):
    table.refresh()
    snap = table.currentSnapshot()
    if snap is None:
        raise Refused("table has no current snapshot")
    return snap.snapshotId()


def referenced_files(spark, name):
    rows = spark.sql(f"SELECT file_path FROM {name}.all_files").collect()
    return {canon(r["file_path"]) for r in rows}


def action(spark, jvm, table, cutoff_ms, callback):
    (
        jvm.org.apache.iceberg.spark.actions.SparkActions.get(spark._jsparkSession)
        .deleteOrphanFiles(table)
        .olderThan(cutoff_ms)
        .deleteWith(callback)
        .execute()
    )


def discover_paths(spark, jvm, table, cutoff_ms):
    collector = Collector()
    action(spark, jvm, table, cutoff_ms, collector)
    return collector.paths


def size_of(path):
    try:
        return os.path.getsize(path)
    except OSError:
        return None


def run(args, spark):
    from pyspark.java_gateway import ensure_callback_server_started

    cutoff = parse_cutoff(args.cutoff_utc)
    cutoff_ms = int(cutoff.timestamp() * 1000)
    jvm = spark._jvm
    ensure_callback_server_started(spark.sparkContext._gateway)

    table = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(
        spark._jsparkSession, args.table
    )
    location = canon(table.location())
    snapshot = current_snapshot(table)
    if snapshot != args.expected_snapshot:
        raise Refused(
            f"current snapshot {snapshot} != expected {args.expected_snapshot}"
        )

    referenced = referenced_files(spark, args.table)

    if args.mode == "discover":
        if os.path.exists(args.manifest):
            raise Refused(f"manifest already exists: {args.manifest}")
        found = discover_paths(spark, jvm, table, cutoff_ms)
        outside = sorted(p for p in found if not inside(p, location))
        if outside:
            raise Refused(f"candidates outside the table location: {outside}")
        overlap = sorted(found & referenced)
        if overlap:
            raise Refused(f"candidates are referenced by table metadata: {overlap}")
        candidates = [{"path": p, "size": size_of(p)} for p in sorted(found)]
        manifest = {
            "table": args.table,
            "table_location": location,
            "snapshot_id": snapshot,
            "cutoff_utc": args.cutoff_utc,
            "created_utc": utc_now().strftime("%Y-%m-%dT%H:%M:%SZ"),
            "approved_by": None,
            "candidates": candidates,
        }
        with open(args.manifest, "x") as f:
            json.dump(manifest, f, indent=2)
        total = sum(c["size"] or 0 for c in candidates)
        print("Candidates:", len(candidates))
        print("Candidate bytes:", total)
        print("Manifest written:", args.manifest)
        print(
            "Nothing was deleted. Review the manifest and set approved_by before using --mode remove."
        )
        return

    # remove
    with open(args.manifest) as f:
        manifest = json.load(f)
    if manifest.get("table") != args.table:
        raise Refused("manifest table does not match --table")
    if manifest.get("snapshot_id") != args.expected_snapshot:
        raise Refused("manifest snapshot does not match --expected-snapshot")
    if manifest.get("cutoff_utc") != args.cutoff_utc:
        raise Refused("manifest cutoff does not match --cutoff-utc")
    if not manifest.get("approved_by"):
        raise Refused(
            "manifest is not approved: set approved_by after reviewing the candidates"
        )
    approved = {canon(c["path"]) for c in manifest.get("candidates", [])}
    if not approved:
        raise Refused("manifest has no candidates")
    outside = sorted(p for p in approved if not inside(p, location))
    if outside:
        raise Refused(f"approved paths outside the table location: {outside}")
    overlap = sorted(approved & referenced)
    if overlap:
        raise Refused(f"approved paths are referenced by table metadata: {overlap}")

    rows_before = spark.table(args.table).count()
    found = discover_paths(spark, jvm, table, cutoff_ms)
    if found != approved:
        raise Refused(
            f"rediscovery differs from manifest: {len(approved - found)} missing, "
            f"{len(found - approved)} unexpected"
        )
    if current_snapshot(table) != args.expected_snapshot:
        raise Refused("snapshot changed during discovery")

    deleter = Deleter(table.io(), approved, referenced, location)
    action(spark, jvm, table, cutoff_ms, deleter)
    if deleter.blocked:
        raise Refused(
            f"blocked paths: {sorted(deleter.blocked)}; {len(deleter.deleted)} already removed; inspect before any rerun"
        )
    if deleter.deleted != approved:
        raise Refused(
            f"incomplete deletion: {len(deleter.deleted)} of {len(approved)} removed; inspect before any rerun"
        )

    if current_snapshot(table) != args.expected_snapshot:
        raise Refused("snapshot changed after cleanup")
    rows_after = spark.table(args.table).count()
    if rows_after != rows_before:
        raise Refused(f"visible row count changed: {rows_before} -> {rows_after}")
    remaining = discover_paths(spark, jvm, table, cutoff_ms)
    if remaining:
        raise Refused(f"candidates remain after cleanup: {sorted(remaining)}")

    reclaimed = sum(c["size"] or 0 for c in manifest["candidates"])
    print("Files removed:", len(deleter.deleted))
    print("Bytes reclaimed (from manifest):", reclaimed)
    print("Remaining candidates:", len(remaining))
    print("Snapshot unchanged:", args.expected_snapshot)
    print("Visible rows before/after:", rows_before, rows_after)
    print("Controlled orphan cleanup: PASS")


def main():
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("--mode", required=True, choices=["discover", "remove"])
    ap.add_argument(
        "--table", required=True, help="three-part name, e.g. lake.kk.curated_orders"
    )
    ap.add_argument("--cutoff-utc", required=True)
    ap.add_argument("--expected-snapshot", required=True, type=int)
    ap.add_argument("--manifest", required=True)
    args = ap.parse_args()

    code = 0
    spark = None
    try:
        if not re.fullmatch(r"[A-Za-z0-9_]+\.[A-Za-z0-9_]+\.[A-Za-z0-9_]+", args.table):
            raise Refused("table must be a three-part name: catalog.namespace.table")
        from pyspark.sql import SparkSession

        spark = SparkSession.builder.appName("orphan_cleanup").getOrCreate()
        spark.sparkContext.setLogLevel("WARN")
        stamp(f"started mode={args.mode} table={args.table}")
        run(args, spark)
        stamp("finished")
    except Refused as e:
        print("ORPHAN_CLEANUP_REFUSED:", e, file=sys.stderr, flush=True)
        stamp("finished (refused)")
        code = 2
    except Exception as e:
        print("ORPHAN_CLEANUP_ERROR:", repr(e), file=sys.stderr, flush=True)
        code = 1
    finally:
        if spark is not None:
            spark.stop()
    sys.exit(code)


if __name__ == "__main__":
    main()

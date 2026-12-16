"""Copy the data files of named Iceberg snapshots to a plain folder, so a report can run on a laptop without Spark or Iceberg.

  spark-submit /home/jovyan/work/jobs/export_curated.py --show
  spark-submit /home/jovyan/work/jobs/export_curated.py --out /home/jovyan/work/exports/NAME --snapshot curated.events=ID --snapshot curated.order_lines=ID ...

--show lists the current snapshot ids. An export copies ONLY the files the snapshot lists: the table folders also hold files of older snapshots, and
reading those too gives wrong totals. It stops (exit 4) if the asked or the current snapshot has delete files, because a plain Parquet reader would
return the deleted rows. DIR/manifest.json holds snapshot ids, files, sizes, rows and sha256; it has no timestamp, so the same export gives the same bytes.
Run again on the same folder: every file is hashed again at both ends and nothing is written; any difference is an error (exit 5).
Takes the single-writer lock, so no job can change or expire files during the copy. Writes nothing to the lake, not even a ledger row."""

import argparse
import hashlib
import json
import os
import shutil
import sys
from concurrent.futures import ThreadPoolExecutor

import pyarrow as pa
import pyarrow.parquet as pq

import common as C
from ledger import acquire, release

TABLES = (
    "curated.events",
    "curated.order_lines",
    "curated.promotions",
    "curated.products",
)  # what work/laptop_report.py reads
DELETE_FILES, DIFFERENT = 4, 5
CHUNK = 8 * 1024 * 1024


def stop(code, text):
    print(f"[STOPPED] {text}", flush=True)
    sys.exit(code)


def listed_files(spark, name, snapshot_id):
    """[(path, rows, bytes)] of one snapshot. Stops if it has position or equality delete files."""
    got = spark.sql(
        f"SELECT content, file_path, record_count, file_size_in_bytes FROM {C.table(name)}.files VERSION AS OF {snapshot_id}"
    ).collect()
    deletes = [r for r in got if r[0] != 0]
    if deletes:
        stop(
            DELETE_FILES,
            f"{C.table(name)} snapshot {snapshot_id} has {len(deletes)} delete file(s) covering {sum(r[2] for r in deletes)} row(s). "
            "Plain Parquet would return the deleted rows. Rewrite the data files first, then export the new snapshot. Nothing was exported.",
        )
    return sorted((r[1].replace("file:", ""), r[2], r[3]) for r in got)


def sha256(path, copy_to=None):
    h = hashlib.sha256()
    with open(path, "rb") as f, open(copy_to or os.devnull, "wb") as out:
        while b := f.read(CHUNK):
            h.update(b)
            if copy_to:
                out.write(b)
    return h.hexdigest()


class Damaged(Exception):
    """A data file that is unreadable or is not the file the snapshot lists."""


def take(job):
    """Hash one source file, copy it unless it is already there, and prove the copy equals the source."""
    src, dst, rel, rows, size = job
    new = not os.path.exists(dst)
    if new:
        os.makedirs(os.path.dirname(dst), exist_ok=True)
    h = sha256(src, dst if new else None)
    try:
        same = (
            sha256(dst) == h
            and os.path.getsize(dst) == size
            and pq.ParquetFile(dst).metadata.num_rows == rows
        )
    except (
        OSError,
        pa.ArrowException,
    ) as e:  # no permission, disk read error, truncated or broken Parquet
        raise Damaged(f"{dst} cannot be read ({type(e).__name__})") from e
    if not same:
        raise Damaged(f"{dst} is not the file the snapshot lists")
    return {"path": rel, "bytes": size, "rows": rows, "sha256": h}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument(
        "--show", action="store_true", help="print the current snapshot ids and stop"
    )
    ap.add_argument("--snapshot", action="append", default=[], metavar="TABLE=ID")
    ap.add_argument("--out")
    a = ap.parse_args()
    if not a.show and not (a.out and a.snapshot):
        ap.error("give --show, or --out with at least one --snapshot TABLE=ID")
    ask = {k: int(v) for k, v in (s.split("=") for s in a.snapshot)}
    out = os.path.realpath(a.out) if a.out else None
    for root in (C.LAKE_ROOT, "/home/jovyan/data"):
        if out and os.path.commonpath(
            [out, os.path.realpath(root)]
        ) == os.path.realpath(root):
            ap.error(f"--out must be outside {root}")
    run_id = C.new_run_id("export_curated")
    acquire(run_id)
    try:
        spark = C.get_spark("export_curated")
        if a.show:
            print(
                "\n".join(f"--snapshot {t}={C.snapshot(spark, t)[0]}" for t in TABLES)
            )
            return
        lists = {}
        for name, sid in ask.items():
            now = C.snapshot(spark, name)[0]
            lists[name] = listed_files(spark, name, sid)
            if now != sid:
                listed_files(spark, name, now)
            print(
                f"   {name} snapshot {sid} ({'current' if sid == now else f'NOT current, which is {now}'}): {len(lists[name])} data files, 0 delete files",
                flush=True,
            )
        spark.stop()  # the copy needs no Spark; the lock stays
        again = os.path.exists(out)
        target = out if again else out + ".partial"
        old = None
        if again:
            if not os.path.exists(f"{out}/manifest.json"):
                stop(
                    DIFFERENT, f"{out} exists and has no manifest. Choose a new folder."
                )
            old = open(f"{out}/manifest.json", "rb").read()
        elif os.path.exists(target):
            shutil.rmtree(target)  # left by an export that was killed
        jobs, tables = {}, {}
        for name, files in lists.items():
            rels = [f"{name}/{p.split('/data/', 1)[1]}" for p, _, _ in files]
            jobs[name] = [
                (p, f"{target}/{rel}", rel, n, size)
                for (p, n, size), rel in zip(files, rels)
            ]
        want = {j[2] for js in jobs.values() for j in js}
        if again:
            have = {
                os.path.relpath(os.path.join(d, f), out)
                for d, _, fs in os.walk(out)
                for f in fs
            } - {"manifest.json"}
            if have != want:
                stop(
                    DIFFERENT,
                    f"{out} holds other files than the snapshots list ({len(have - want)} extra, {len(want - have)} missing). Nothing was changed.",
                )
        with ThreadPoolExecutor(4) as pool:
            for name, js in jobs.items():
                try:
                    done = list(pool.map(take, js))
                except Damaged as e:
                    stop(DIFFERENT, f"{e}. Export refused.")
                tables[name] = {
                    "snapshot_id": str(ask[name]),
                    "files": len(done),
                    "rows": sum(d["rows"] for d in done),
                    "bytes": sum(d["bytes"] for d in done),
                    "data_files": done,
                }
        text = json.dumps(
            {
                "tables": tables,
                "files": len(want),
                "bytes": sum(t["bytes"] for t in tables.values()),
            },
            indent=1,
            sort_keys=True,
        ).encode()
        if again and text != old:
            stop(
                DIFFERENT,
                f"{out}/manifest.json does not match these snapshots. Nothing was changed. Choose a new folder.",
            )
        if not again:
            with open(f"{target}/manifest.json", "wb") as f:
                f.write(text)
            os.rename(target, out)  # the folder appears only when it is complete
        for name, t in tables.items():
            print(
                f"   {name}: {t['files']} files, {t['rows']:,} rows, {t['bytes']:,} bytes"
            )
        print(
            f"[{'UNCHANGED' if again else 'EXPORTED'}] {out}: {len(want)} files, {sum(t['bytes'] for t in tables.values()):,} bytes, manifest sha256 {hashlib.sha256(text).hexdigest()}",
            flush=True,
        )
    finally:
        release(run_id)


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""Spill and GC per Spark stage of finished applications, from the history server's REST API. Run on the host from the repo root.

  docker compose --profile history up -d --no-deps spark-history
  python3 work/bench/history_stages.py --out work/bench/out/rebuild_warm_stages.csv local-1797334405223 local-1797335217131 local-1797336025566

gc_task_s adds up task GC time. In local mode every running task counts the same JVM pause, so with 4 cores it is up to 4 times the real pause:
read gc_pct (GC share of task time), not the sum, as the cost.
"""

import argparse
import csv
import datetime as dt
import json
import re
import glob
import urllib.request

URL = "http://127.0.0.1:18080/api/v1/applications"
MIN_WALL_S = 5  # shorter stages go to the CSV only, unless they spilled
COLS = [
    "run",
    "app_id",
    "step",
    "stage",
    "name",
    "wall_s",
    "tasks",
    "task_s",
    "gc_task_s",
    "gc_pct",
    "spill_disk_mb",
    "spill_memory_mb",
    "shuffle_write_mb",
    "attempts",
]

PEAKS = [
    "JVMHeapMemory",
    "JVMOffHeapMemory",
    "OnHeapExecutionMemory",
    "OnHeapStorageMemory",
    "DirectPoolMemory",
    "MappedPoolMemory",
]


def get(path):
    return json.load(urllib.request.urlopen(f"{URL}/{path}"))


def when(s):
    return dt.datetime.strptime(s.replace("GMT", ""), "%Y-%m-%dT%H:%M:%S.%f")


def steps(start):
    """Pipeline steps and their start times, read from the run ids in the benchmark log that belongs to this application."""
    for p in glob.glob("work/bench/out/logs/*.log"):
        t = dt.datetime.strptime(
            p[:-4].rsplit("-", 3)[-3][-4:] + "-" + "-".join(p[:-4].rsplit("-", 2)[-2:]),
            "%Y-%m-%dT%H%M%SZ",
        )
        if 0 <= (start - t).total_seconds() < 20:
            found = re.findall(r"run_id=(\w+?)-(\d{8}T\d{6}Z)-", open(p).read())
            return sorted(
                (dt.datetime.strptime(s, "%Y%m%dT%H%M%SZ"), n)
                for n, s in found
                if n != "rebuild"
            )
    return []


ap = argparse.ArgumentParser()
ap.add_argument("--out", required=True)
ap.add_argument("apps", nargs="+")
a = ap.parse_args()
rows = []
for n, app in enumerate(a.apps, 1):
    info = get(app)
    st = steps(when(info["attempts"][0]["startTime"]))
    for s in get(f"{app}/stages"):
        if s["status"] != "COMPLETE" or "submissionTime" not in s:
            continue
        t0 = when(s["submissionTime"])
        step = (
            [k for t, k in st if t <= t0 + dt.timedelta(seconds=1)] or [info["name"]]
        )[-1]
        run, gc = s["executorRunTime"] / 1000, s["jvmGcTime"] / 1000
        rows.append(
            [
                n,
                app,
                step,
                s["stageId"],
                s["name"][:60],
                round((when(s["completionTime"]) - t0).total_seconds(), 1),
                s["numCompleteTasks"],
                round(run, 1),
                round(gc, 1),
                round(100 * gc / run, 1) if run else 0,
                round(s["diskBytesSpilled"] / 1e6, 1),
                round(s["memoryBytesSpilled"] / 1e6, 1),
                round(s["shuffleWriteBytes"] / 1e6, 1),
                s["attemptId"] + 1,
            ]
        )
    for e in get(f"{app}/allexecutors"):
        m = e.get("peakMemoryMetrics") or {}
        print(
            f"run {n} peaks from Spark's own samples, MiB: "
            + ", ".join(f"{k}={m[k] / 1048576:,.0f}" for k in PEAKS if k in m)
            + f"; JVM GC time {e['totalGCTime'] / 1000:.1f} s"
        )
rows.sort(key=lambda r: (r[0], r[3]))
with open(a.out, "w", newline="") as f:
    csv.writer(f).writerows([COLS] + rows)
print(" | ".join(COLS[2:]))
for r in rows:
    if r[5] >= MIN_WALL_S or r[10]:
        print(f"run {r[0]}: " + " | ".join(map(str, r[2:])))
print(
    "\nPER STEP: run | step | stages | task_s | gc_task_s | gc_pct | spill_disk_mb | spill_memory_mb"
)
for n in sorted({r[0] for r in rows}):
    for k in list(dict.fromkeys(r[2] for r in rows if r[0] == n)) + ["TOTAL"]:
        x = [r for r in rows if r[0] == n and k in (r[2], "TOTAL")]
        t, g = sum(r[7] for r in x), sum(r[8] for r in x)
        print(
            f"{n} | {k} | {len(x)} | {t:,.0f} | {g:,.1f} | {100 * g / t:.1f} | {sum(r[10] for r in x):,.1f} | {sum(r[11] for r in x):,.1f}"
        )

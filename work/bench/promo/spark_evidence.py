"""Spark UI numbers for the promotion benchmark, from the event logs: stages, shuffle, spill and skew. Run inside the spark container with plain python.
Newest run of each case. skew = longest task / median task of a stage."""

import glob
import os
import statistics
import sys

sys.path.insert(0, "/home/jovyan/work/bench")
from stage_report import events, name_of  # noqa: E402

WANT = [
    f"promo_bench_{s}_{d}"
    for s in ("1", "3", "6", "12", "24", "full", "3x")
    for d in ("plain", "dedupe")
]
logs = {}
for p in sorted(glob.glob("/home/jovyan/lake/spark-events/*"), key=os.path.getmtime):
    n = name_of(p)
    if n in WANT:
        logs[n] = p
print(
    "case | app | stages | tasks | shuffle_write_MB | spill_disk_MB | gc_pct_of_task_time | longest stage: wall_s, tasks, median_task_s, longest_task_s, skew, input_rows"
)
for n in WANT:
    if n not in logs:
        continue
    st, wall = {}, {}
    for e in events(logs[n]):
        if e["Event"] == "SparkListenerTaskEnd":
            m = e.get("Task Metrics") or {}
            st.setdefault(e["Stage ID"], []).append(
                (
                    m.get("Executor Run Time", 0) / 1000,
                    m.get("JVM GC Time", 0) / 1000,
                    m.get("Shuffle Write Metrics", {}).get("Shuffle Bytes Written", 0),
                    m.get("Disk Bytes Spilled", 0),
                    m.get("Input Metrics", {}).get("Records Read", 0),
                )
            )
        elif e["Event"] == "SparkListenerStageCompleted":
            i = e["Stage Info"]
            wall[i["Stage ID"]] = (
                i.get("Completion Time", 0) - i.get("Submission Time", 0)
            ) / 1000
    t = [x for v in st.values() for x in v]
    big = max(wall, key=wall.get)
    r = [x[0] for x in st[big]]
    med = statistics.median(r)
    print(
        f"{n} | {os.path.basename(logs[n])} | {len(st)} | {len(t)} | {sum(x[2] for x in t) / 2**20:.1f} | {sum(x[3] for x in t) / 2**20:.1f} | {100 * sum(x[1] for x in t) / sum(x[0] for x in t):.1f} | "
        f"{wall[big]:.1f}, {len(r)}, {med:.2f}, {max(r):.2f}, {max(r) / med if med else 0:.1f}x, {sum(x[4] for x in st[big]):,}"
    )

"""Spark UI numbers (from the event logs) for the newest N chk_distinct runs. Plain python inside the spark container."""

import glob, os, statistics, sys

sys.path.insert(0, "/home/jovyan/work/bench")
from stage_report import events, name_of

logs = [
    p
    for p in sorted(glob.glob("/home/jovyan/lake/spark-events/*"), key=os.path.getmtime)
    if name_of(p) == "chk_distinct"
][-int(sys.argv[1]) :]
for p in logs:
    st, wall = {}, {}
    for e in events(p):
        if e["Event"] == "SparkListenerTaskEnd":
            m = e.get("Task Metrics") or {}
            st.setdefault(e["Stage ID"], []).append(
                (
                    m.get("Executor Run Time", 0) / 1000,
                    m.get("JVM GC Time", 0) / 1000,
                    m.get("Shuffle Write Metrics", {}).get("Shuffle Bytes Written", 0),
                    m.get("Disk Bytes Spilled", 0),
                    m.get("Input Metrics", {}).get("Records Read", 0),
                    m.get("Input Metrics", {}).get("Bytes Read", 0),
                )
            )
        elif e["Event"] == "SparkListenerStageCompleted":
            i = e["Stage Info"]
            wall[i["Stage ID"]] = (
                i.get("Completion Time", 0) - i.get("Submission Time", 0)
            ) / 1000
    t = [x for v in st.values() for x in v]
    print(
        f"[UI] {os.path.basename(p)} stages={len(st)} tasks={len(t)} input_rows={sum(x[4] for x in t):,} input_MB={sum(x[5] for x in t) / 1e6:.0f} shuffle_write_MB={sum(x[2] for x in t) / 1e6:.0f} spill_disk_MB={sum(x[3] for x in t) / 1e6:.0f} gc_pct={100 * sum(x[1] for x in t) / sum(x[0] for x in t):.1f}"
    )
    for k in sorted(st):
        r = [x[0] for x in st[k]]
        med = statistics.median(r)
        print(
            f"   stage {k}: wall_s={wall.get(k, 0):.1f} tasks={len(r)} median_task_s={med:.2f} longest_task_s={max(r):.2f} skew={max(r) / med if med else 0:.1f}x"
        )

"""Stages, shuffle, spill, GC and physical plan of one Spark application, from its event log. Run inside the spark container with plain python.

python /home/jovyan/work/bench/stage_report.py --app ingest_events [--nth 0] [--plan]      nth 0 = newest run of that name
"""

import argparse
import glob
import json
import os

import pyarrow as pa


def events(log):
    for p in (
        sorted(
            glob.glob(f"{log}/events_*"),
            key=lambda x: int(os.path.basename(x).split("_")[1]),
        )
        if os.path.isdir(log)
        else [log]
    ):
        codec = "zstd" if ".zst" in os.path.basename(p) else None
        f, rest = pa.input_stream(p, compression=codec), b""
        while True:
            try:
                chunk = f.read(1 << 20)
            except OSError:  # log of a job that was killed: use what is there
                break
            if not chunk:
                break
            *lines, rest = (rest + chunk).split(b"\n")
            yield from (json.loads(x) for x in lines if x)


def name_of(log):
    for e in events(log):
        if e["Event"] == "SparkListenerApplicationStart":
            return e["App Name"]


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--app", required=True)
    ap.add_argument("--nth", type=int, default=0)
    ap.add_argument("--plan", action="store_true")
    a = ap.parse_args()
    logs = sorted(
        glob.glob("/home/jovyan/lake/spark-events/*"),
        key=os.path.getmtime,
        reverse=True,
    )
    log = [x for x in logs if name_of(x) == a.app][a.nth]
    print("log", os.path.basename(log))
    st, plans = {}, {}
    for e in events(log):
        k = e["Event"]
        if k == "SparkListenerTaskEnd":
            s = st.setdefault(
                e["Stage ID"],
                dict.fromkeys(
                    (
                        "tasks",
                        "run_ms",
                        "gc_ms",
                        "sh_read",
                        "sh_write",
                        "spill_disk",
                        "spill_mem",
                        "out",
                        "peak",
                        "max_ms",
                    ),
                    0,
                ),
            )
            m = e.get("Task Metrics") or {}
            s["tasks"] += 1
            s["run_ms"] += m.get("Executor Run Time", 0)
            s["max_ms"] = max(s["max_ms"], m.get("Executor Run Time", 0))
            s["gc_ms"] += m.get("JVM GC Time", 0)
            s["sh_write"] += m.get("Shuffle Write Metrics", {}).get(
                "Shuffle Bytes Written", 0
            )
            r = m.get("Shuffle Read Metrics", {})
            s["sh_read"] += r.get("Local Bytes Read", 0) + r.get("Remote Bytes Read", 0)
            s["spill_disk"] += m.get("Disk Bytes Spilled", 0)
            s["spill_mem"] += m.get("Memory Bytes Spilled", 0)
            s["out"] += m.get("Output Metrics", {}).get("Bytes Written", 0)
            s["peak"] = max(s["peak"], m.get("Peak Execution Memory", 0))
        elif k == "SparkListenerStageCompleted":
            i = e["Stage Info"]
            st.setdefault(i["Stage ID"], {}).update(
                name=i["Stage Name"][:60],
                wall=(i.get("Completion Time", 0) - i.get("Submission Time", 0)) / 1000,
            )
        elif k.endswith("SparkListenerSQLExecutionStart"):
            plans[e["executionId"]] = e["physicalPlanDescription"]
        elif k.endswith("SparkListenerSQLAdaptiveExecutionUpdate"):
            plans[e["executionId"]] = e["physicalPlanDescription"]
    mb = lambda x: f"{x / 1048576:,.0f}"
    print(
        "stage | wall_s | tasks | task_s | longest_task_s | gc_s | shuffle_read_MB | shuffle_write_MB | spill_disk_MB | spill_mem_MB | out_MB | peak_exec_MB | name"
    )
    for i, s in sorted(st.items()):
        if s.get("wall", 0) >= 3:
            print(
                f"{i} | {s['wall']:.0f} | {s.get('tasks', 0)} | {s.get('run_ms', 0) / 1000:.0f} | {s.get('max_ms', 0) / 1000:.0f} | {s.get('gc_ms', 0) / 1000:.0f} | {mb(s.get('sh_read', 0))} | {mb(s.get('sh_write', 0))} | "
                f"{mb(s.get('spill_disk', 0))} | {mb(s.get('spill_mem', 0))} | {mb(s.get('out', 0))} | {mb(s.get('peak', 0))} | {s.get('name')}"
            )
    if a.plan:
        big = max(plans.values(), key=len)
        print(big.split("\n\n\n")[0][:5000])

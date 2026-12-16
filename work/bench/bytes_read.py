"""Input bytes and shuffle/spill of the newest Spark application, from its event log. Run inside the spark container with plain python."""

import glob
import json
import os
import sys

import pyarrow as pa

logs = sorted(glob.glob("/home/jovyan/lake/spark-events/*"), key=os.path.getmtime)
newest = logs[-1]
parts = sorted(glob.glob(f"{newest}/events_*")) if os.path.isdir(newest) else [newest]
t = dict.fromkeys(("read", "written", "shuffle_write", "disk_spill"), 0)
for p in parts:
    codec = "zstd" if p.rstrip(".inprogress").endswith((".zstd", ".zst")) else None
    for line in (
        pa.input_stream(p, compression=codec)
        .read()
        .decode("utf-8", "replace")
        .splitlines()
    ):
        if '"SparkListenerTaskEnd"' not in line[:60]:
            continue
        m = json.loads(line).get("Task Metrics") or {}
        t["read"] += m.get("Input Metrics", {}).get("Bytes Read", 0)
        t["written"] += m.get("Output Metrics", {}).get("Bytes Written", 0)
        t["shuffle_write"] += m.get("Shuffle Write Metrics", {}).get(
            "Shuffle Bytes Written", 0
        )
        t["disk_spill"] += m.get("Disk Bytes Spilled", 0)
json.dump({"app": os.path.basename(newest), **t}, sys.stdout)

#!/usr/bin/env python3
"""Run a job in the spark container and record time, data read, CPU and memory. Run on the host from the repo root.

  python3 work/bench/measure.py --case one_month --cold 1 --warm 3 -- jobs/reprocess_month.py --month 2025-11

Each run is a new Spark process. Cold = raw and lake files evicted from the OS page cache first. Warm = the runs straight after it.
CPU and memory come from `docker stats` about every 2 s (100% = one core; memory is for the whole container, limit 6 GiB).
Appends one row per run to work/bench/out/runs.csv.
"""
import argparse
import csv
import json
import os
import re
import statistics
import subprocess
import threading
import time

COMPOSE = ["docker", "compose", "exec", "-T", "spark"]
OUT = "work/bench/out"
FIELDS = ["case", "kind", "started_utc", "seconds", "exit", "rows_in", "rows_out", "rows_quarantined", "bytes_read", "bytes_written",
          "shuffle_write", "disk_spill", "cpu_mean_pct", "cpu_peak_pct", "mem_peak_mib", "samples", "command"]
UNIT = {"B": 1 / 1048576, "KiB": 1 / 1024, "MiB": 1, "GiB": 1024}


def sampler(cid, stop, cpu, mem):
    while not stop.is_set():
        r = subprocess.run(["docker", "stats", "--no-stream", "--format", "{{.CPUPerc}};{{.MemUsage}}", cid], capture_output=True, text=True).stdout
        m = re.match(r"([\d.]+)%;([\d.]+)(\w+)", r)
        if m:
            cpu.append(float(m[1]))
            mem.append(float(m[2]) * UNIT[m[3]])


def one(case, kind, cmd, cid):
    if kind == "cold":
        subprocess.run(COMPOSE + ["python", "/home/jovyan/work/bench/drop_cache.py"], check=True)
    cpu, mem, stop = [], [], threading.Event()
    th = threading.Thread(target=sampler, args=(cid, stop, cpu, mem))
    th.start()
    started, t0 = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), time.time()
    os.makedirs(f"{OUT}/logs", exist_ok=True)
    log = f"{OUT}/logs/{case}-{started.replace(':', '')}.log"
    with open(log, "w") as f:
        code = subprocess.run(COMPOSE + ["spark-submit", f"/home/jovyan/work/{cmd[0]}", *cmd[1:]], stdout=f, stderr=subprocess.STDOUT).returncode
    secs = time.time() - t0
    stop.set()
    th.join()
    text = open(log).read()
    d = re.search(r"\[DONE\].*rows_in=([\d,]+) rows_out=([\d,]+) rows_quarantined=([\d,]+)", text)
    n = [int(x.replace(",", "")) for x in d.groups()] if d else ["", "", ""]
    b = json.loads(subprocess.run(COMPOSE + ["python", "/home/jovyan/work/bench/bytes_read.py"], capture_output=True, text=True).stdout or "{}")
    row = [case, kind, started, round(secs, 1), code, *n, b.get("read"), b.get("written"), b.get("shuffle_write"), b.get("disk_spill"),
           round(statistics.mean(cpu)) if cpu else "", round(max(cpu)) if cpu else "", round(max(mem)) if mem else "", len(cpu), " ".join(cmd)]
    new = not os.path.exists(f"{OUT}/runs.csv")
    with open(f"{OUT}/runs.csv", "a", newline="") as f:
        w = csv.writer(f)
        if new:
            w.writerow(FIELDS)
        w.writerow(row)
    print(" | ".join(f"{k}={v}" for k, v in zip(FIELDS[:-1], row)), flush=True)
    if code:
        print("\n".join(text.splitlines()[-15:]))
        raise SystemExit(code)
    return secs


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--case", required=True)
    ap.add_argument("--cold", type=int, default=1)
    ap.add_argument("--warm", type=int, default=3)
    ap.add_argument("cmd", nargs="+")
    a = ap.parse_args()
    busy = subprocess.run("docker compose top spark | grep -c SparkSubmit", shell=True, capture_output=True, text=True).stdout.strip()
    if busy != "0":
        raise SystemExit("another Spark job is running")
    cid = subprocess.run(["docker", "compose", "ps", "-q", "spark"], capture_output=True, text=True).stdout.strip()
    for _ in range(a.cold):
        one(a.case, "cold", a.cmd, cid)
    warm = [one(a.case, "warm", a.cmd, cid) for _ in range(a.warm)]
    if warm:
        print(f"MEDIAN {a.case} warm of {len(warm)}: {statistics.median(warm):.1f} s")

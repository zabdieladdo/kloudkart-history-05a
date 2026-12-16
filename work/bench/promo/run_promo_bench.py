#!/usr/bin/env python3
"""Promotion report benchmark: lean pandas at 2 CPU / 2 GB and 4 CPU / 6 GB, Spark at 4 CPU / 6 GB. Run on the host from the repo root.

  python3 work/bench/promo/run_promo_bench.py            # resumes: runs already in promo_runs.csv are skipped

One run at a time, never two. Per case 1 cold run (raw files evicted from the page cache first) and 3 warm runs straight after.
pandas_2cpu_2gb is the supplied `pandas` service. The 4 CPU / 6 GB runs use the supplied `spark` container with no Spark job running. No limit is changed.
other_cpu_pct = CPU used outside the container during the run (100% = one core), to show whether anything else was busy. Windows itself is not visible."""

import csv
import hashlib
import json
import os
import subprocess
import time

OUT, IN = "work/bench/out", "/home/jovyan/work/bench/promo"
SIZES = ("1", "3", "6", "12", "24", "full", "3x")
SPARK = ["docker", "compose", "exec", "-T", "spark"]
PANDAS = [
    "docker",
    "compose",
    "--profile",
    "baseline",
    "run",
    "--rm",
    "-T",
    "--entrypoint",
    "python",
    "pandas",
]
CONFIGS = {
    "pandas_2cpu_2gb": (PANDAS, ["python", f"{IN}/lean_pandas.py"]),
    "pandas_4cpu_6gb": (SPARK, ["python", f"{IN}/lean_pandas.py"]),
    "spark_4cpu_6gb": (SPARK, ["spark-submit", f"{IN}/spark_report.py"]),
}
FIELDS = [
    "config",
    "size",
    "dedupe",
    "kind",
    "run",
    "started_utc",
    "seconds",
    "work_s",
    "exit",
    "oom_kill",
    "cpu_mean_pct",
    "anon_peak_mib",
    "mem_peak_mib",
    "mem_idle_mib",
    "rss_peak_mib",
    "other_cpu_pct",
    "samples",
    "report_sha",
]
HZ = os.sysconf("SC_CLK_TCK")


def sh(cmd):
    return subprocess.run(cmd, capture_output=True, text=True).stdout


def busy():
    v = [int(x) for x in open("/proc/stat").readline().split()[1:9]]
    return (sum(v) - v[3] - v[4]) / HZ


def quiet():
    names = sh(["docker", "ps", "--format", "{{.Names}}"]).split()
    if len(names) != 1 or "SparkSubmit" in sh(["docker", "compose", "top", "spark"]):
        raise SystemExit(f"not quiet: {names}")


os.makedirs(f"{OUT}/promo_results", exist_ok=True)
path = f"{OUT}/promo_runs.csv"
done = (
    {tuple(r[k] for k in FIELDS[:5]) for r in csv.DictReader(open(path))}
    if os.path.exists(path)
    else set()
)
if not done:
    csv.writer(open(path, "w", newline="")).writerow(FIELDS)
for size in SIZES:
    for dedupe in ("no", "yes"):
        for config, (where, cmd) in CONFIGS.items():
            todo = [("cold", 1), ("warm", 1), ("warm", 2), ("warm", 3)]
            if all((config, size, dedupe, k, str(n)) in done for k, n in todo):
                continue
            for (
                kind,
                n,
            ) in (
                todo
            ):  # a half-finished case is run again whole, so warm always follows cold
                quiet()
                if kind == "cold":
                    subprocess.run(
                        SPARK + ["python", "/home/jovyan/work/bench/drop_cache.py"],
                        check=True,
                        stdout=subprocess.DEVNULL,
                    )
                rel = f"bench/out/promo_results/{config}_{size}_{'dedupe' if dedupe == 'yes' else 'plain'}"
                for f in (f"work/{rel}.csv", f"work/{rel}.json"):
                    if os.path.exists(f):
                        os.remove(f)
                started, b0, t0 = (
                    time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                    busy(),
                    time.time(),
                )
                inner = [
                    f"{IN}/sampler.py",
                    "--json",
                    f"/home/jovyan/work/{rel}.json",
                    "--",
                    *cmd,
                    "--size",
                    size,
                    "--out",
                    f"/home/jovyan/work/{rel}.csv",
                ]
                p = subprocess.run(
                    where
                    + (["python"] if where is SPARK else [])
                    + inner
                    + (["--dedupe"] if dedupe == "yes" else []),
                    capture_output=True,
                    text=True,
                )
                used, wall = busy() - b0, time.time() - t0
                m = (
                    json.load(open(f"work/{rel}.json"))
                    if os.path.exists(f"work/{rel}.json")
                    else {"exit": p.returncode}
                )
                work = (
                    p.stdout.rsplit("work_seconds=", 1)[-1].split()[0]
                    if "work_seconds=" in p.stdout
                    else ""
                )
                sha = (
                    hashlib.sha1(open(f"work/{rel}.csv", "rb").read()).hexdigest()[:10]
                    if os.path.exists(f"work/{rel}.csv")
                    else ""
                )
                row = {
                    **m,
                    "config": config,
                    "size": size,
                    "dedupe": dedupe,
                    "kind": kind,
                    "run": n,
                    "started_utc": started,
                    "work_s": work,
                    "report_sha": sha,
                    "other_cpu_pct": round(
                        100 * used / wall
                        - m.get("cpu_mean_pct", 0) * m.get("seconds", 0) / wall
                    ),
                }
                with open(path, "a", newline="") as f:
                    csv.DictWriter(f, FIELDS, extrasaction="ignore").writerow(row)
                print(row, flush=True)
                if p.returncode not in (0, 137):
                    raise SystemExit(p.stdout[-1500:] + p.stderr[-1500:])
                if os.path.exists(f"work/{rel}.json"):
                    os.remove(f"work/{rel}.json")
print("ALL DONE")

"""Run a command inside a container and record its wall time, CPU and memory from the container's own cgroup. Standard library only.

  python sampler.py --json out.json -- <command>

mem_peak: highest (memory.current - inactive_file), sampled every 0.1 s: what `docker stats` shows, for the whole container, so it includes whatever
else lives there (Jupyter in the Spark container) and recently used cached files.
anon_peak: the part that cannot be dropped (process memory only), the fairer number between containers. rss_peak: largest single process, from the kernel. cpu_mean: container CPU time / wall time, 100% = one core."""

import json
import resource
import subprocess
import sys
import time

CG = "/sys/fs/cgroup/"


def stat(name, key):
    return next(int(x.split()[1]) for x in open(CG + name) if x.startswith(key + " "))


def used():
    return int(open(CG + "memory.current").read()) - stat(
        "memory.stat", "inactive_file"
    )


i = sys.argv.index("--")
out, cmd = sys.argv[sys.argv.index("--json") + 1], sys.argv[i + 1 :]
idle, peak, anon, n, oom = used(), 0, 0, 0, stat("memory.events", "oom_kill")
cpu, t0 = stat("cpu.stat", "usage_usec"), time.time()
p = subprocess.Popen(cmd)
while p.poll() is None:
    peak, anon, n = max(peak, used()), max(anon, stat("memory.stat", "anon")), n + 1
    time.sleep(0.1)
wall = time.time() - t0
code = p.returncode if p.returncode >= 0 else 128 - p.returncode
json.dump(
    {
        "seconds": round(wall, 1),
        "exit": code,
        "oom_kill": stat("memory.events", "oom_kill") - oom,
        "cpu_mean_pct": round((stat("cpu.stat", "usage_usec") - cpu) / wall / 1e4),
        "mem_peak_mib": round(peak / 2**20),
        "anon_peak_mib": round(anon / 2**20),
        "mem_idle_mib": round(idle / 2**20),
        "rss_peak_mib": round(
            resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss / 1024
        ),
        "samples": n,
    },
    open(out, "w"),
)
sys.exit(code)

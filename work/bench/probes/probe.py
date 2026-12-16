"""Run lean_pandas unchanged with one thing patched from outside. mode: readid | unsalted | io"""

import sys, time, collections
import lean_pandas as L

mode = sys.argv.pop(1)
orig = L.read
if mode == "readid":
    L.read = lambda f, cols, **k: orig(
        f, cols + (["event_id"] if "event_ts" in cols else []), **k
    )
if mode == "unsalted":
    h = L.hashed
    L.hashed = lambda ids, copy: h(ids, 0)
if mode == "io":
    T = collections.defaultdict(lambda: [0, 0.0, 0, 0])
    io = lambda: sum(
        int(y[7:])
        for y in open("/sys/fs/cgroup/io.stat").read().split()
        if y.startswith("rbytes=")
    )

    def psi():
        return int(open("/sys/fs/cgroup/io.pressure").readline().rsplit("total=", 1)[1])

    def read(f, cols, **k):
        b, t = io(), time.perf_counter()
        r = orig(f, cols, **k)
        x = T["orders" if "/orders/" in f else "new" if "ingest_date=" in f else "old"]
        x[0] += 1
        x[1] += time.perf_counter() - t
        x[2] += r.num_rows
        x[3] += io() - b
        return r

    L.read = read
    p0 = psi()
    t0 = time.perf_counter()
    c0 = time.process_time()
L.main()
if mode == "io":
    w = time.perf_counter() - t0
    print(
        f"wall={w:.2f}s cpu={time.process_time() - c0:.2f}s io_stall={(psi() - p0) / 1e6:.2f}s | "
        + " | ".join(
            f"{k}: files={v[0]} rows={v[2]:,} read_s={v[1]:.2f} ms_per_file={1000 * v[1] / v[0]:.2f} disk_MB={v[3] / 1e6:.0f}"
            for k, v in T.items()
        )
        + f" | everything else={w - sum(v[1] for v in T.values()):.2f}s"
    )

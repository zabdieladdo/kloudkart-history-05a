"""Global distinct event_id over ALL events in pandas/numpy. Hash partition p of --parts is handled per pass, so memory stays bounded."""

import argparse, os, time
import numpy as np, pyarrow as pa
import inputs as I, lean_pandas as L

ap = argparse.ArgumentParser()
ap.add_argument("--size")
ap.add_argument("--parts", type=int, default=1)
ap.add_argument("--who", action="store_true")
a = ap.parse_args()
t0 = time.time()
pa.set_cpu_count(2)
fs, _, copies = I.files(a.size)
import pyarrow.parquet as pq

n = sum(pq.ParquetFile(f).metadata.num_rows for f in fs) * copies
rows = distinct = within = nulls = 0
dup = []
for p in range(a.parts):
    buf = np.empty(int(n / a.parts * 1.01) + 1000, "uint64")
    k = 0
    for c in range(copies):
        for f in fs:
            col = L.read(f, ["event_id"])["event_id"]
            nulls += col.null_count if p == 0 else 0
            h = L.hashed(col.to_pandas(), c)
            if a.parts > 1:
                h = h[h % a.parts == p]
            within += len(np.unique(h))
            buf[k : k + len(h)] = h
            k += len(h)
    v = buf[:k]
    v.sort()
    same = v[1:] == v[:-1]
    rows += k
    distinct += k - int(same.sum())
    dup.append(np.unique(v[1:][same]))
    del buf, v, same
print(
    f"size={a.size} parts={a.parts} rows={rows:,} nulls={nulls} distinct={distinct:,} removed={rows - distinct:,} duplicates_inside_one_file={rows - within:,} duplicates_across_files={within - distinct:,} seconds={time.time() - t0:.0f}",
    flush=True,
)
if a.who:
    d = np.concatenate(dup)
    import pandas as pd

    for f in fs:
        m = np.isin(L.hashed(L.read(f, ["event_id"])["event_id"].to_pandas(), 0), d)
        if m.any():
            ts = L.read(f, ["event_ts", "event_type"]).to_pandas()[m]
            print(
                "  ",
                f.split("clickstream/")[1],
                "rows with a twin:",
                int(m.sum()),
                "event_ts",
                ts.event_ts.min(),
                "to",
                ts.event_ts.max(),
                flush=True,
            )

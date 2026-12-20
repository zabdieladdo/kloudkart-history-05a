import csv, glob, os
from collections import defaultdict
import pyarrow.parquet as pq

BASE = os.environ.get("KK_DATA", "/home/jovyan/data/history")
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "out")
os.makedirs(OUT, exist_ok=True)


def nrows(path):
    return pq.ParquetFile(path).metadata.num_rows


orders = [
    (os.path.relpath(p, BASE), nrows(p), os.path.getsize(p))
    for p in sorted(glob.glob(f"{BASE}/orders/**/*.parquet", recursive=True))
]
with open(f"{OUT}/raw_counts_orders.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["file", "rows", "bytes"])
    w.writerows(orders)
print("ORDERS rows per export file")
for name, rows, size in orders:
    print(f"  {name.split('/')[1]:24s} rows={rows:>8,}  bytes={size:>10,}")
print("  TOTAL order rows:", f"{sum(r for _, r, _ in orders):,}")

agg = defaultdict(lambda: [0, 0, 0])
for p in glob.glob(f"{BASE}/clickstream/**/*.parquet", recursive=True):
    parts = os.path.relpath(p, f"{BASE}/clickstream").split(os.sep)
    key = parts[0] if parts[0].startswith("ingest_date") else "/".join(parts[:2])
    a = agg[key]
    a[0] += 1
    a[1] += nrows(p)
    a[2] += os.path.getsize(p)
with open(f"{OUT}/raw_counts_clickstream.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["partition", "files", "rows", "bytes"])
    for k in sorted(agg):
        w.writerow([k, *agg[k]])
old = {k: v for k, v in agg.items() if not k.startswith("ingest_date")}
new = {k: v for k, v in agg.items() if k.startswith("ingest_date")}
print("\nCLICKSTREAM")
print(
    "  old layout:",
    sum(v[0] for v in old.values()),
    "files,",
    f"{sum(v[1] for v in old.values()):,}",
    "rows",
)
print(
    "  new layout:",
    sum(v[0] for v in new.values()),
    "files,",
    f"{sum(v[1] for v in new.values()):,}",
    "rows",
)
print("  TOTAL clickstream rows:", f"{sum(v[1] for v in agg.values()):,}")

for name in ["corrections/finance_corrections.csv", "reference/promotions.csv"]:
    with open(f"{BASE}/{name}", newline="") as f:
        print(f"\n{name}: {sum(1 for _ in f) - 1:,} data rows (header excluded)")

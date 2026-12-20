import glob
import os
from collections import defaultdict
import pyarrow.parquet as pq

BASE = os.environ.get("KK_DATA", "/home/jovyan/data/history")


def variants(pattern):
    groups = defaultdict(list)
    for path in sorted(glob.glob(pattern, recursive=True)):
        schema = pq.read_schema(path)
        key = "; ".join(f"{f.name}:{f.type}" for f in schema)
        groups[key].append(path)
    return groups


for name in ["orders", "clickstream"]:
    groups = variants(f"{BASE}/{name}/**/*.parquet")
    print(
        f"\n===== {name}: {sum(len(v) for v in groups.values())} files, {len(groups)} schema variant(s)"
    )
    for i, (key, paths) in enumerate(groups.items(), 1):
        print(f"\n-- variant {i}: {len(paths)} files")
        print("   first:", paths[0].replace(BASE + "/", ""))
        print("   last: ", paths[-1].replace(BASE + "/", ""))
        print("   columns:", key)

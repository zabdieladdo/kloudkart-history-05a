"""Run the analyst's script unchanged and print how many events it had read so far, so a killed run still shows how far it got."""

import os, runpy, sys, pandas as pd

real, n = pd.read_parquet, [0]


def counted(f, *a, **k):
    d = real(f, *a, **k)
    if "/clickstream/" in str(f):
        n[0] += len(d)
        os.write(1, f"events read {n[0]:,}\n".encode())
    return d


pd.read_parquet = counted
sys.argv = sys.argv[1:]
runpy.run_path(sys.argv[0], run_name="__main__")

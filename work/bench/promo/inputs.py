"""Which raw files a benchmark size means. Shared by the pandas and the Spark version, so both read the same list.

N months = event folders dated from the start of the history up to month N (old layout: folder month; new layout: ingest_date month), and the
order exports that were on disk one month later (export for month M is dated M+1). Folder choice only picks the input size: neither engine
filters rows by month, as the analyst's script does not. `full` = every file. `3x` = the full list three times (SYNTHETIC)."""

import glob
import os

DATA = os.environ.get("KK_DATA", "/home/jovyan/data/history")
FIRST = 2024 * 12 + 9  # 2024-10 as a month number
SIZES = ("1", "3", "6", "12", "24", "full", "3x")


def _month(text):
    return int(text[:4]) * 12 + int(text[5:7]) - 1


def files(size):
    """(event files, order files, copies)"""
    last = 10**6 if size in ("full", "3x") else FIRST + int(size) - 1
    ev, od = [], []
    for f in sorted(glob.glob(f"{DATA}/clickstream/**/*.parquet", recursive=True)):
        if "ingest_date=" in f:
            m = _month(f.split("ingest_date=")[1])
        else:
            y, mo = f.split("year=")[1][:4], f.split("month=")[1][:2]
            m = _month(f"{y}-{mo}")
        if m <= last:
            ev.append(f)
    for f in sorted(glob.glob(f"{DATA}/orders/**/*.parquet", recursive=True)):
        if _month(f.split("export_date=")[1]) <= last + 1:
            od.append(f)
    return ev, od, 3 if size == "3x" else 1


def write_report(path, promos, counts, orders):
    """Same columns as the analyst's report. counts: code -> (views, carts, buys); orders: code -> (distinct orders, revenue in pesewas)."""
    with open(path, "w") as out:
        out.write(
            "promo_code,category,starts_at,views,cart_adds,purchases,orders,revenue_ghs,view_to_buy\n"
        )
        for code, cat, start in promos:
            v, c, b = counts.get(code, (0, 0, 0))
            n, p = orders.get(code, (0, 0))
            out.write(
                f"{code},{cat},{start},{v},{c},{b},{n},{p / 100:.2f},{round(b / v, 4) if v else ''}\n"
            )

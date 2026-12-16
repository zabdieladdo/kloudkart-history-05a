"""The promotion report from an exported copy of the curated tables. Plain pandas, no Spark, made for 2 CPU / 2 GB.

  python laptop_report.py --export exports/NAME --out promo_report_laptop.csv

--export is a folder made by jobs/export_curated.py. Only the files in its manifest.json are read, and the row counts must match it.
Columns: views, cart adds, purchases, orders and revenue per promotion, as in curated.promo_report, and view-to-buy. NOT here: baseline, lift, gift value
and suspected missing discounts. The curated tables hold each event and order line once, so nothing is deduplicated again.
One file at a time, only the needed columns; a file is reduced to the rows inside a promotion before the next is opened."""

import argparse
import csv
import json
import os
import sys
import time
from decimal import Decimal

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

KINDS = {"views": "page_view", "cart_adds": "cart_add", "purchases": "purchase"}
REVENUE = {
    "revenue_ghs_provisional": lambda o: o.status == o.status,
    "revenue_delivered_only": lambda o: o.status == "delivered",
    "revenue_excl_returned": lambda o: o.status != "returned",
}
CPUS, BATCH_ROWS = 2, 1 << 20

ap = argparse.ArgumentParser()
ap.add_argument("--export", required=True)
ap.add_argument("--out", required=True)
a = ap.parse_args()
t0 = time.time()
pa.set_cpu_count(CPUS)
with open(f"{a.export}/manifest.json") as fh:
    tables = json.load(fh)["tables"]
for t in tables.values():
    for f in t["data_files"]:
        if (
            not os.path.exists(f"{a.export}/{f['path']}")
            or os.path.getsize(f"{a.export}/{f['path']}") != f["bytes"]
        ):
            sys.exit(f"missing or incomplete file: {f['path']}. Copy the export again.")


def batches(table, columns=None):
    rows = 0
    for f in tables[table]["data_files"]:
        for b in pq.ParquetFile(f"{a.export}/{f['path']}").iter_batches(
            batch_size=BATCH_ROWS, columns=columns
        ):
            rows += b.num_rows
            yield pa.Table.from_batches([b])
    if rows != tables[table]["rows"]:
        sys.exit(
            f"{table}: {rows:,} rows read, the manifest says {tables[table]['rows']:,}"
        )


def micros(col):
    return col.cast(pa.timestamp("us", tz=col.type.tz)).cast(pa.int64()).to_numpy()


products = pa.concat_tables(
    batches("curated.products", ["product_id", "category"])
).to_pandas()
categories = sorted(products.category.unique())
category_of = np.full(
    int(products.product_id.max()) + 2, -1, "int8"
)  # last slot = no product or an unknown one
category_of[products.product_id] = products.category.map(
    {c: i for i, c in enumerate(categories)}
)
p = pa.concat_tables(
    batches("curated.promotions", ["promo_code", "category", "starts_at", "ends_at"])
)
promos = sorted(
    zip(
        p["promo_code"].to_pylist(),
        [-1 if c == "ALL" else categories.index(c) for c in p["category"].to_pylist()],
        micros(p["starts_at"]),
        micros(p["ends_at"]),
    )
)


def inside(b, ts):
    """(promotion, its rows) for every promotion this batch touches"""
    when, pid = micros(b[ts]), b["product_id"].fill_null(-1).to_numpy()
    cat = category_of[
        np.where((pid < 0) | (pid >= len(category_of)), len(category_of) - 1, pid)
    ]
    for code, want, start, end in promos:
        if len(when) and start <= when.max() and end > when.min():
            hit = np.flatnonzero(
                (when >= start)
                & (when < end)
                & (cat == want if want >= 0 else cat >= 0)
            )
            if len(hit):
                yield code, b.take(pa.array(hit))


out = {
    code: dict.fromkeys([f"{k}_{x}" for k in KINDS for x in ("all", "paid")], 0)
    for code, *_ in promos
}
for b in batches(
    "curated.events", ["event_ts", "product_id", "event_type", "price_ghs"]
):
    for code, rows in inside(b, "event_ts"):
        paid = pc.fill_null(pc.greater(rows["price_ghs"].cast(pa.float64()), 0), False)
        for k, name in KINDS.items():
            is_k = pc.equal(rows["event_type"], name)
            out[code][f"{k}_all"] += pc.sum(is_k).as_py() or 0
            out[code][f"{k}_paid"] += pc.sum(pc.and_(is_k, paid)).as_py() or 0

parts = {code: [] for code in out}
for b in batches(
    "curated.order_lines",
    [
        "order_ts",
        "product_id",
        "order_id",
        "status",
        "revenue_ghs",
        "is_gift_line",
        "is_bulk_customer",
    ],
):
    for code, rows in inside(b, "order_ts"):
        d = rows.drop(["order_ts", "product_id", "revenue_ghs"]).to_pandas()
        d["pesewas"] = np.rint(
            rows["revenue_ghs"].cast(pa.float64()).to_numpy() * 100
        ).astype("int64")  # whole numbers, so sums are exact
        parts[code].append(d[d.status != "cancelled"])
for code, r in out.items():
    o = pd.concat(parts[code])
    r["orders"], r["orders_paid"] = (
        o.order_id.nunique(),
        o[~o.is_gift_line].order_id.nunique(),
    )
    for m, rule in REVENUE.items():
        r[m] = Decimal(int(o[rule(o)].pesewas.sum())) / 100
        r[f"{m}_ex_bulk"] = (
            Decimal(int(o[rule(o) & ~o.is_bulk_customer].pesewas.sum())) / 100
        )
    for x in ("all", "paid"):
        r[f"view_to_buy_{x}"] = (
            round(r[f"purchases_{x}"] / r[f"views_{x}"], 4) if r[f"views_{x}"] else ""
        )

with open(a.out, "w", newline="") as fh:
    w = csv.DictWriter(fh, ["promo_code", *next(iter(out.values()))])
    w.writeheader()
    w.writerows({"promo_code": code, **r} for code, r in out.items())
print(
    f"wrote {len(out)} promotions to {a.out} in {time.time() - t0:.1f}s | "
    + "; ".join(
        f"{n} snapshot {t['snapshot_id']}, {t['rows']:,} rows"
        for n, t in tables.items()
    )
)

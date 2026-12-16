"""Lean pandas on the live curated parquet files, with dedupe, for the count and revenue columns of curated.promo_report."""

import json, time, csv, sys
from decimal import Decimal
import numpy as np, pandas as pd, pyarrow as pa, pyarrow.parquet as pq, pyarrow.compute as pc
import lean_pandas as L

t0 = time.time()
pa.set_cpu_count(2)
J = json.load(open("/chk/out/live.json"))
fs = lambda t: [x[1] for x in J[t] if x[0] == 0]
dels = {t: [x[1] for x in J[t] if x[0] != 0] for t in J}
if any(dels.values()):
    print("position deletes present:", {k: len(v) for k, v in dels.items() if v})
gone = {}
for t in dels:
    for f in dels[t]:
        for p, n in (
            pq.read_table(f, partitioning=None, columns=["file_path", "pos"])
            .to_pandas()
            .itertuples(index=False)
        ):
            gone.setdefault(p.replace("file:", ""), []).append(n)
prod = pd.concat(
    pd.read_parquet(f, columns=["product_id", "category"], partitioning=None)
    for f in fs("curated.products")
)
cats = sorted(prod.category.unique())
cat_of = np.full(int(prod.product_id.max()) + 2, -1, "int8")
cat_of[prod.product_id] = prod.category.map({c: i for i, c in enumerate(cats)})
pr = pd.concat(pd.read_parquet(f, partitioning=None) for f in fs("curated.promotions"))
us = lambda s: pd.DatetimeIndex(s).as_unit("us").asi8
P = list(
    zip(
        pr.promo_code,
        [-1 if c == "ALL" else cats.index(c) for c in pr.category],
        us(pr.starts_at),
        us(pr.ends_at),
    )
)


def batches(t, cols):
    for f in fs(t):
        at = 0
        g = np.array(gone.get(f, []), "int64")
        for b in pq.ParquetFile(f).iter_batches(batch_size=1 << 20, columns=cols):
            b = pa.Table.from_batches([b])
            n = b.num_rows
            if len(g):
                keep = np.ones(n, bool)
                x = g[(g >= at) & (g < at + n)] - at
                keep[x] = False
                b = b.filter(pa.array(keep))
            at += n
            yield b


def hits(b, ts):
    v = L.micros(b[ts])
    c = b["product_id"].fill_null(-1).to_numpy()
    c = cat_of[np.where((c < 0) | (c >= len(cat_of)), len(cat_of) - 1, c)]
    for code, w, s, e in P:
        if len(v) and s <= v.max() and e > v.min():
            m = (v >= s) & (v < e) & ((c == w) if w >= 0 else (c >= 0))
            p = np.flatnonzero(m)
            if len(p):
                yield code, p


ids = {}
nev = nol = 0
for b in batches(
    "curated.events", ["event_ts", "product_id", "event_type", "event_id", "price_ghs"]
):
    nev += b.num_rows
    for code, p in hits(b, "event_ts"):
        s = b.take(pa.array(p))
        k = pd.Categorical(s["event_type"].to_pandas(), categories=L.TYPES).codes
        paid = pc.fill_null(
            pc.greater(s["price_ghs"].cast(pa.float64()), 0), False
        ).to_numpy()
        h = L.hashed(s["event_id"].to_pandas(), 0)
        for i in range(3):
            for nm, c in (("all", k == i), ("paid", (k == i) & paid)):
                if c.any():
                    ids.setdefault((code, i, nm), []).append(h[c])
held = sum(len(x) for k, v in ids.items() for x in v)
parts = []
for b in batches(
    "curated.order_lines",
    [
        "order_ts",
        "product_id",
        "order_id",
        "line_no",
        "status",
        "revenue_ghs",
        "is_gift_line",
        "is_bulk_customer",
    ],
):
    nol += b.num_rows
    for code, p in hits(b, "order_ts"):
        s = b.take(pa.array(p))
        parts.append(
            pd.DataFrame(
                {
                    "promo": code,
                    "order": L.hashed(s["order_id"].to_pandas(), 0),
                    "line": s["line_no"].to_numpy(),
                    "st": s["status"].to_pandas(),
                    "rev": L.pesewas(s["revenue_ghs"]),
                    "gift": s["is_gift_line"].to_numpy(),
                    "bulk": s["is_bulk_customer"].to_numpy(),
                }
            )
        )
o = pd.concat(parts).drop_duplicates(["promo", "order", "line"])
o = o[o.st != "cancelled"]
R = {}
for code, *_ in P:
    d = {}
    for i, m in enumerate(("views", "cart_adds", "purchases")):
        for nm in ("all", "paid"):
            d[f"{m}_{nm}"] = len(
                np.unique(
                    np.concatenate(ids.get((code, i, nm), [np.empty(0, "uint64")]))
                )
            )
    q = o[o.promo == code]
    d["orders"] = q.order.nunique()
    d["orders_paid"] = q[~q.gift].order.nunique()
    for m, c in (
        ("revenue_ghs_provisional", q.st == q.st),
        ("revenue_delivered_only", q.st == "delivered"),
        ("revenue_excl_returned", q.st != "returned"),
    ):
        d[m] = Decimal(int(q[c].rev.sum())) / 100
        d[m + "_ex_bulk"] = Decimal(int(q[c & ~q.bulk].rev.sum())) / 100
    R[code] = d
w = time.time() - t0
bad = []
for r in csv.DictReader(open("/chk/out/promo_live.csv")):
    for c in r:
        if c != "promo_code" and Decimal(r[c]) != R[r["promo_code"]][c]:
            bad.append((r["promo_code"], c, r[c], str(R[r["promo_code"]][c])))
print(
    f"events={nev:,} order_lines={nol:,} ids_held={held:,} work_s={w:.1f} promos={len(R)} cells_compared={len(R) * 14} different={len(bad)} {bad[:5]}"
)

"""The analyst's promotion report in lean pandas: same logic as analyst_promo_report.py, far less memory.

  python lean_pandas.py --size 1|3|6|12|24|full|3x --out report.csv [--dedupe]

Lean means: only the columns the report uses, one file at a time, compact types, and each file is reduced to counts (or ids inside a
promotion window) before the next is opened. One process; only pyarrow's Parquet decoding uses more than one core.
--dedupe: count an event_id once, and keep the latest export of an order line. Ids are kept only for rows inside a promotion window, as 64-bit hashes.
3x: every file is read three times and event_id / order_id get a copy number, so the copies are different events and orders (SYNTHETIC)."""

import argparse
import os
import time

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

import inputs as I

TYPES = [
    "page_view",
    "cart_add",
    "purchase",
]  # the names the analyst's script counts, and no others
US = 1_000_000


def read(f, cols, **kw):
    return pq.read_table(f, columns=cols, partitioning=None, **kw)


def micros(col):
    return col.cast(pa.timestamp("us", tz=col.type.tz)).cast(pa.int64()).to_numpy()


def pesewas(col):
    return np.rint(col.cast(pa.float64()).to_numpy() * 100).astype("int64")


def hashed(ids, copy):
    return pd.util.hash_array(
        ("c%d-" % copy + ids.astype(object)).to_numpy(), categorize=False
    )


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--size", required=True, choices=I.SIZES)
    ap.add_argument("--out", required=True)
    ap.add_argument("--dedupe", action="store_true")
    a = ap.parse_args()
    t0 = time.time()
    quota = open("/sys/fs/cgroup/cpu.max").read().split()
    if quota[0] != "max":
        pa.set_cpu_count(
            max(1, int(quota[0]) // int(quota[1]))
        )  # pyarrow sees all host cores, not the container's share
    ev_files, od_files, copies = I.files(a.size)

    prod = pd.read_parquet(
        f"{I.DATA}/reference/products.parquet", columns=["product_id", "category"]
    )
    cats = sorted(prod["category"].unique())
    cat_of = np.full(
        int(prod["product_id"].max()) + 2, -1, dtype="int8"
    )  # last slot = unknown product
    cat_of[prod["product_id"]] = prod["category"].map(
        {c: i for i, c in enumerate(cats)}
    )
    promos = pd.read_csv(f"{I.DATA}/reference/promotions.csv")
    P = [
        (
            p.promo_code,
            -1 if p.category == "ALL" else cats.index(p.category),
            pd.Timestamp(p.starts_at_local).value // 1000,
            pd.Timestamp(p.ends_at_local).value // 1000,
        )
        for p in promos.itertuples()
    ]

    def category(pid):
        pid = pid.fill_null(-1).to_numpy()
        return cat_of[np.where((pid < 0) | (pid >= len(cat_of)), len(cat_of) - 1, pid)]

    def in_promos(ts, cat):
        """(promotion, positions of its rows) for the promotions this file can touch"""
        lo, hi = ts.min(), ts.max()
        for code, want, s, e in P:
            if s <= hi and e > lo:
                hit = (ts >= s) & (ts < e)
                if want >= 0:
                    hit &= cat == want
                pos = np.flatnonzero(hit)
                if len(pos):
                    yield code, pos

    counts, ids, lines, n_ev, n_od = {}, {}, [], 0, 0
    for copy in range(copies):
        for f in ev_files:
            t = read(
                f,
                ["event_ts", "product_id", "event_type"]
                + (["event_id"] if a.dedupe else []),
                read_dictionary=["event_type"],
            )
            n_ev += t.num_rows
            ts, cat = micros(t["event_ts"]), category(t["product_id"])
            kind = None
            for code, pos in in_promos(ts, cat):
                if kind is None:
                    kind = pd.Categorical(
                        t["event_type"].to_pandas(), categories=TYPES
                    ).codes
                k = kind[pos]
                if a.dedupe:
                    keep = k >= 0
                    df = pd.DataFrame(
                        {
                            "kind": k[keep],
                            "id": hashed(
                                t["event_id"].take(pa.array(pos[keep])).to_pandas(),
                                copy,
                            ),
                        }
                    )
                    for kk, g in df.groupby("kind"):
                        ids.setdefault((code, kk), []).append(g["id"].to_numpy())
                else:
                    counts[code] = counts.get(code, 0) + np.bincount(
                        k[k >= 0], minlength=3
                    )
            del t, ts, cat, kind
        for rank, f in enumerate(
            od_files
        ):  # sorted by export date, so a higher rank is a later export
            t = read(
                f,
                [
                    "order_ts",
                    "product_id",
                    "quantity",
                    "unit_price_ghs",
                    "discount_ghs",
                    "status",
                    "order_id",
                ]
                + (["line_no"] if a.dedupe else []),
                read_dictionary=["status"],
            )
            n_od += t.num_rows
            for code, pos in in_promos(
                micros(t["order_ts"]), category(t["product_id"])
            ):
                s = t.take(pa.array(pos))
                df = pd.DataFrame(
                    {
                        "promo": code,
                        "rank": np.int8(rank),
                        "order": hashed(s["order_id"].to_pandas(), copy),
                        "rev": s["quantity"].to_numpy().astype("int64")
                        * pesewas(s["unit_price_ghs"])
                        - pesewas(s["discount_ghs"]),
                        "live": pc.not_equal(
                            s["status"].cast(pa.string()), "cancelled"
                        ).to_numpy(),
                    }
                )
                if a.dedupe:
                    df["line"] = s["line_no"].to_numpy()
                lines.append(df)

    if a.dedupe:
        for (code, k), parts in ids.items():
            counts.setdefault(code, np.zeros(3, "int64"))[k] = len(
                np.unique(np.concatenate(parts))
            )
    od = pd.concat(lines, ignore_index=True)
    if a.dedupe:
        od = od.sort_values("rank", kind="stable").drop_duplicates(
            ["promo", "order", "line"], keep="last"
        )
    g = od[od["live"]].groupby("promo").agg(n=("order", "nunique"), rev=("rev", "sum"))
    I.write_report(
        a.out,
        [(p.promo_code, p.category, p.starts_at_local) for p in promos.itertuples()],
        counts,
        {r.Index: (r.n, r.rev) for r in g.itertuples()},
    )
    size = copies * sum(map(os.path.getsize, ev_files + od_files))
    print(
        f"[DONE] events={n_ev} order_lines={n_od} files={copies * len(ev_files + od_files)} file_bytes={size} work_seconds={time.time() - t0:.1f}",
        flush=True,
    )


if __name__ == "__main__":
    main()

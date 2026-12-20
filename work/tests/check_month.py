"""Check one curated month against the raw FILES and the Stage 2 results, not against the pipeline's own tables.

  spark-submit /home/jovyan/work/tests/check_month.py --month 2025-11
Writes work/out/check_month_<month>.txt.
"""

import argparse
import csv
import os
import sys

from pyspark.sql import functions as F

sys.path.insert(
    0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "jobs")
)
import common as C
from ingest_events import read_new, read_old

ap = argparse.ArgumentParser()
ap.add_argument("--month", required=True)
month = ap.parse_args().month
lo, hi = C.month_bounds(month)
spark = C.get_spark("check_month")
lines, ok = [], True


def check(label, got, want):
    global ok
    good = got == want
    ok &= good
    lines.append(f"{'PASS' if good else 'FAIL'} {label}: got {got}, expected {want}")


inm = C.between("event_ts", lo, hi)
ce = spark.table(C.table("curated.events"))
ol = spark.table(C.table("curated.order_lines"))
m = ce.where(inm)
files = (
    read_old(spark).unionByName(read_new(spark)).where(inm)
)  # every folder, no read-range filter
f = files.agg(F.count("*"), F.countDistinct("event_id")).first()
got = m.agg(F.count("*"), F.countDistinct("event_id")).first()
check("curated events = distinct event_id in the raw files", got[0], f[1])
check("event_id unique in curated", got[1], got[0])
check(
    "repeats quarantined",
    spark.table(C.table("quarantine.events"))
    .where(inm & (F.col("reason") == "duplicate_event_id"))
    .count(),
    f[0] - f[1],
)
s = {
    r[0]: r[1]
    for r in files.dropDuplicates(["event_id"]).groupBy("event_type").count().collect()
}
want = {}
for k, v in s.items():
    want[C.EVENT_TYPE_MAP[k]] = want.get(C.EVENT_TYPE_MAP[k], 0) + v
check(
    "events per canonical type",
    dict(sorted((r[0], r[1]) for r in m.groupBy("event_type").count().collect())),
    dict(sorted(want.items())),
)

o = ol.where(C.between("order_ts", lo, hi))
r = o.agg(
    F.count("*"),
    F.countDistinct("order_id", "line_no"),
    F.sum(F.col("clock_unverified").cast("int")),
).first()
check("(order_id, line_no) unique in curated", r[1], r[0])
check("orders without a purchase event", r[2], 0)
buys = (
    files.where("order_id IS NOT NULL")
    .groupBy("order_id")
    .agg(F.min("event_ts").alias("ets"))
)
off = (
    o.groupBy("order_id")
    .agg(
        F.min("order_ts").alias("ots"),
        F.max("clock_corrected").alias("cc"),
        F.first("channel").alias("ch"),
        F.max("clock_unverified").alias("u"),
    )
    .join(buys, "order_id")
    .select((F.unix_seconds("ots") - F.unix_seconds("ets")).alias("s"), "cc", "ch")
)
x = off.agg(
    F.count("*"),
    F.sum((~F.col("s").between(C.NORMAL_MIN_S, C.NORMAL_MAX_S)).cast("int")),
    F.sum(F.col("cc").cast("int")),
    F.sum((F.col("cc") != (F.col("ch") == "app")).cast("int")),
).first()
check("orders still outside 5 to 59 s after the clock fix", x[1], 0)
lines.append(
    f"INFO orders compared {x[0]:,} of {o.select('order_id').distinct().count():,}; clock corrected {x[2]:,}; corrected but not app, or app but not corrected {x[3]:,}"
)

# Promotion numbers against Stage 2 D3, variant a-f (written by read_tests7.py with separate logic).
with open(
    os.path.join(
        os.path.dirname(os.path.abspath(__file__)),
        "..",
        "diagnosis",
        "out",
        "d3_report_impact.csv",
    )
) as fh:
    d3 = {
        d["promo_code"]: d
        for d in csv.DictReader(fh)
        if d["starts_at"].startswith(month)
    }
prod = F.broadcast(
    spark.table(C.table("curated.products")).select(
        "product_id", F.col("category").alias("pc")
    )
)
pr = F.broadcast(spark.table(C.table("curated.promotions")))


def inp(ts):
    return (
        (F.col(ts) >= F.col("starts_at"))
        & (F.col(ts) < F.col("ends_at"))
        & ((F.col("category") == "ALL") | (F.col("category") == F.col("pc")))
    )


def cnt(c):
    return F.sum(F.when(c & ~F.col("is_gift_event"), 1).otherwise(0))


e = {
    r["promo_code"]: r
    for r in m.join(prod, "product_id")
    .join(pr, inp("event_ts"))
    .groupBy("promo_code")
    .agg(
        cnt(F.col("event_type") == "page_view").alias("views"),
        cnt(F.col("event_type") == "cart_add").alias("cart_adds"),
        cnt(F.col("event_type") == "purchase").alias("purchases"),
    )
    .collect()
}
od = {
    r["pcode"]: r
    for r in o.where("status <> 'cancelled' AND NOT is_gift_line")
    .withColumnRenamed("promo_code", "line_code")
    .join(prod, "product_id")
    .join(pr, inp("order_ts"))
    .groupBy(F.col("promo_code").alias("pcode"))
    .agg(
        F.countDistinct("order_id").alias("orders"),
        F.sum("revenue_ghs").alias("revenue_ghs"),
    )
    .collect()
}
for code, d in d3.items():
    g = {
        **{k: e[code][k] for k in ("views", "cart_adds", "purchases")},
        "orders": od[code]["orders"],
        "revenue_ghs": f"{od[code]['revenue_ghs']:.2f}",
    }
    w = {
        k: (
            f"{float(d['all_fixed_abcdef__' + k]):.2f}"
            if k == "revenue_ghs"
            else int(d["all_fixed_abcdef__" + k])
        )
        for k in g
    }
    check(f"{code} vs Stage 2 D3", g, w)

fl = o.agg(
    *[
        F.sum(F.col(c).cast("int")).alias(c)
        for c in (
            "clock_corrected",
            "is_gift_line",
            "is_bulk_customer",
            "before_launch",
            "suspect_unrecorded_discount",
        )
    ],
    F.sum("suspect_unrecorded_discount_ghs").alias("suspect_ghs"),
    F.countDistinct(F.when(F.col("is_bulk_customer"), F.col("customer_id"))).alias(
        "bulk_customers"
    ),
).first()
lines.append(
    "INFO lines flagged: " + ", ".join(f"{k}={v:,}" for k, v in fl.asDict().items())
)
for q in ("orders", "events", "corrections"):
    lines.append(
        f"INFO quarantine.{q}: "
        + str(
            {
                r[0]: r[1]
                for r in spark.table(C.table(f"quarantine.{q}"))
                .groupBy("reason")
                .count()
                .collect()
            }
        )
    )
months = [f"{lo:%Y-%m}", f"{hi:%Y-%m}"]
sz = spark.sql(
    f"SELECT count(*), sum(file_size_in_bytes), sum(record_count) FROM {C.table('raw.events')}.files WHERE partition.src_month IN ('{months[0]}', '{months[1]}')"
).first()
so = spark.sql(
    f"SELECT count(*), sum(file_size_in_bytes), sum(record_count) FROM {C.table('raw.orders')}.files"
).first()
lines.append(
    f"INFO raw data size for this month: raw.events partitions {months} = {sz[0]} files, {sz[1]:,} bytes, {sz[2]:,} rows; raw.orders = {so[0]} files, {so[1]:,} bytes, {so[2]:,} rows (pruned further by order_ts)"
)
lines.append("RESULT " + ("PASS" if ok else "FAIL"))
with open(f"{C.OUT}/check_month_{month}.txt", "w") as fh:
    fh.write("\n".join(lines) + "\n")
print("\n".join(lines))
spark.stop()
sys.exit(0 if ok else 1)

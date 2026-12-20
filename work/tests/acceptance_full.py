"""Stage 3 acceptance on the full rebuild: expected beside observed, with the table named in every line.

  spark-submit /home/jovyan/work/tests/acceptance_full.py
Writes work/out/acceptance_stage3.txt and work/out/reconciliation.csv. Expected values are the locked Stage 2 figures.
"""

import csv
import os
import sys

from pyspark.sql import functions as F

sys.path.insert(
    0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "jobs")
)
import common as C
from curate import KEY, apply_corrections, corrections, find_bulk

spark = C.get_spark("acceptance_full")
T = {
    n: spark.table(C.table(n))
    for n in C.TABLES
    if spark.catalog.tableExists(C.table(n))
}
L = {n: C.table(n) for n in C.TABLES}
lines, bad = [], 0


def check(tag, where, what, got, want, ok=None):
    global bad
    ok = got == want if ok is None else ok
    bad += not ok

    def f(v):
        return f"{v:,}" if isinstance(v, int) else str(v)

    lines.append(
        f"{'PASS' if ok else 'FAIL'} | {tag} | {where} | {what} | expected {f(want)} | observed {f(got)}"
    )
    print(lines[-1], flush=True)


def info(s):
    lines.append("INFO | " + s)
    print(lines[-1], flush=True)


ce, ol, re_, ro = (
    T["curated.events"],
    T["curated.order_lines"],
    T["raw.events"],
    T["raw.orders"],
)
qe, qo, qc, rc = (
    T["quarantine.events"],
    T["quarantine.orders"],
    T["quarantine.corrections"],
    T["raw.corrections"],
)
ca = T["curated.corrections_applied"]

# ---------- row counts ----------
n = {
    k: T[k].count()
    for k in (
        "raw.events",
        "raw.orders",
        "raw.corrections",
        "curated.events",
        "curated.order_lines",
        "curated.corrections_applied",
    )
}
check("raw", L["raw.events"], "rows", n["raw.events"], 107_923_388)
check("raw", L["raw.orders"], "rows", n["raw.orders"], 5_310_290)
lay = {r[0]: r[1] for r in ce.groupBy("layout").count().collect()}
check("A1", L["curated.events"], "rows", n["curated.events"], 107_493_310)
check("A1", L["curated.events"], "rows, old layout", lay["old"], 35_338_131)
check("A1", L["curated.events"], "rows, new layout", lay["new"], 72_155_179)
check("A2", L["curated.order_lines"], "rows", n["curated.order_lines"], 5_089_479)
q = {}
for k, d in (
    ("quarantine.events", qe),
    ("quarantine.orders", qo),
    ("quarantine.corrections", qc),
):
    q[k] = {r[0]: r[1] for r in d.groupBy("reason").count().collect()}
for k, reason, want in (
    ("quarantine.events", "outside_window", 583),
    ("quarantine.events", "duplicate_event_id", 429_495),
    ("quarantine.events", "unknown_event_type", 0),
    ("quarantine.orders", "superseded_export", 220_811),
    ("quarantine.orders", "order_ts_inconsistent", 0),
    ("quarantine.orders", "customer_id_mismatch", 0),
    ("quarantine.orders", "outside_window", 0),
    ("quarantine.corrections", "duplicate_correction_key", 2),
    ("quarantine.corrections", "no_matching_order_line", 5),
):
    check("A3", L[k], reason, q[k].get(reason, 0), want)
side = {
    r[0]: r[1]
    for r in qe.where("reason = 'outside_window'").groupBy("layout").count().collect()
}
check(
    "A3",
    L["quarantine.events"],
    "outside_window old / new",
    (side.get("old", 0), side.get("new", 0)),
    (113, 470),
)
known = {
    "outside_window",
    "duplicate_event_id",
    "superseded_export",
    "duplicate_correction_key",
    "no_matching_order_line",
}
check(
    "A3",
    "all three quarantine tables",
    "reasons not on the expected list",
    sorted({r for v in q.values() for r in v} - known),
    [],
)

# ---------- corrections ----------
check(
    "A4",
    L["curated.corrections_applied"],
    "corrections applied",
    n["curated.corrections_applied"],
    1_884,
)
one, _ = corrections(spark)
twice = (
    apply_corrections(ol.select(*KEY, "discount_ghs"), one)
    .join(ol.select(*KEY, F.col("discount_ghs").alias("d")), KEY)
    .where("discount_ghs <> d")
    .count()
)
check(
    "A4",
    L["curated.order_lines"],
    "lines changed by applying corrections again",
    twice,
    0,
)
changed = ol.where("discount_ghs <> discount_ghs_original")
check(
    "A4",
    f"{L['curated.order_lines']} ANTI {L['curated.corrections_applied']}",
    "changed discounts without a correction",
    changed.join(ca, KEY, "left_anti").count(),
    0,
)

# ---------- clock, orders against events ----------
pe = (
    ce.where("order_id IS NOT NULL")
    .groupBy("order_id")
    .agg(
        F.min("event_ts").alias("ets"),
        F.min("customer_id").alias("c1"),
        F.max("customer_id").alias("c2"),
    )
    .cache()
)
oo = (
    ol.groupBy("order_id").agg(
        F.min("order_ts").alias("ots"),
        F.min("channel").alias("channel"),
        F.max("clock_corrected").alias("cc"),
        F.min("customer_id").alias("cust"),
        F.max("clock_unverified").alias("cu"),
    )
).cache()
cc = oo.where("cc")
check(
    "A5",
    L["curated.order_lines"],
    "distinct orders with clock_corrected",
    cc.count(),
    724_621,
)
j = oo.join(pe, "order_id").withColumn(
    "s", F.unix_seconds("ots") - F.unix_seconds("ets")
)
r = j.agg(
    F.count("*"),
    F.sum((~F.col("s").between(C.NORMAL_MIN_S, C.NORMAL_MAX_S)).cast("int")),
    F.sum(
        ((F.col("c1") == F.col("cust")) & (F.col("c2") == F.col("cust"))).cast("int")
    ),
).first()
check(
    "A5",
    f"{L['curated.order_lines']} JOIN {L['curated.events']}",
    "orders outside 5 to 59 s after the fix",
    r[1],
    0,
)
# Purchase time, between the first and last corrected purchase seen in the data (decided 2026-12-15). The bounds are observed, so the independent test is A5b.
A5_LO, A5_HI = "2025-03-01 00:01:36", "2026-04-30 23:58:08"
b5 = (
    j.where("cc")
    .agg(
        F.date_format(F.min("ets"), "yyyy-MM-dd HH:mm:ss"),
        F.date_format(F.max("ets"), "yyyy-MM-dd HH:mm:ss"),
    )
    .first()
)
check(
    "A5",
    f"{L['curated.order_lines']} JOIN {L['curated.events']}",
    "first and last purchase time of corrected orders",
    f"{b5[0]} to {b5[1]}",
    f"{A5_LO} to {A5_HI}",
)
app = j.where("channel = 'app'")
exp = app.where(
    F.col("ets").between(F.expr(f"timestamp'{A5_LO}Z'"), F.expr(f"timestamp'{A5_HI}Z'"))
).select("order_id")
check(
    "A5",
    f"{L['curated.order_lines']} ANTI app orders bought {A5_LO}..{A5_HI}",
    "corrected orders outside that set",
    cc.join(exp, "order_id", "left_anti").count(),
    0,
)
check(
    "A5",
    f"app orders bought {A5_LO}..{A5_HI} ANTI {L['curated.order_lines']}",
    "orders of that set not corrected",
    exp.join(cc, "order_id", "left_anti").count(),
    0,
)
for edge in (
    app.where(
        F.col("ets").between(
            F.expr(f"timestamp'{A5_HI}Z'"), F.expr("timestamp'2026-04-30T23:59:59Z'")
        )
        & ~F.col("cc")
    )
    .orderBy("ets")
    .collect()
):
    print(
        f"   A5 boundary case {edge['order_id']}: purchase {edge['ets']}, order {edge['ots']}, {edge['s']} s later, not corrected",
        flush=True,
    )
# The clock was repaired by order time, not purchase time: KK-3180031 was bought 2026-04-30 23:59:38 and stamped, correctly, 2026-05-01 00:00:19.
byt = (
    oo.where("channel = 'app'")
    .where(
        (F.col("ots") >= F.expr("timestamp'2025-03-01T00:00:00Z'"))
        & (F.col("ots") < F.expr("timestamp'2026-05-01T00:00:00Z'"))
    )
    .select("order_id")
)
check(
    "A5b",
    f"app orders by corrected order_ts 2025-03-01..2026-04-30 ANTI {L['curated.order_lines']}",
    "orders of that set not corrected",
    byt.join(cc, "order_id", "left_anti").count(),
    0,
)
check(
    "A5b",
    f"{L['curated.order_lines']} ANTI the same set",
    "corrected orders outside that set",
    cc.join(byt, "order_id", "left_anti").count(),
    0,
)
check(
    "A6",
    f"{L['curated.order_lines']} ANTI {L['curated.events']}",
    "orders without a purchase event",
    oo.join(pe, "order_id", "left_anti").count(),
    0,
)
check(
    "A6",
    f"{L['curated.events']} ANTI {L['curated.order_lines']}",
    "purchase events' orders without an order line",
    pe.join(oo, "order_id", "left_anti").count(),
    0,
)
check(
    "A9",
    f"{L['curated.order_lines']} JOIN {L['curated.events']}",
    "orders whose customer_id equals the event's",
    r[2],
    2_894_210,
)


def ym(c):
    return (
        F.from_unixtime(F.unix_seconds(c), "yyyy-MM")
        if C.SESSION_TZ == "Etc/UTC"
        else None
    )


a = {x[0]: x[1] for x in ol.groupBy(ym("order_ts")).count().collect()}
b = {
    x[0]: x[1]
    for x in ce.where("event_type = 'purchase'")
    .groupBy(ym("event_ts"))
    .count()
    .collect()
}
worst = max(abs(a.get(m, 0) - b.get(m, 0)) for m in set(a) | set(b))
check(
    "A7",
    f"{L['curated.order_lines']} vs {L['curated.events']}",
    f"largest monthly gap, lines minus purchases, {len(a)} months",
    worst,
    "3 or less",
    worst <= 3,
)

# ---------- reconciliation by left anti join ----------
src = ["src_file", "src_row"]
miss = (
    re_.select("event_id", *src)
    .join(ce.select("event_id"), "event_id", "left_anti")
    .cache()
)
check(
    "REC",
    f"{L['raw.events']} ANTI {L['curated.events']} on event_id",
    "raw rows whose event is not in curated",
    miss.count(),
    583,
)
check(
    "REC",
    f"that result ANTI {L['quarantine.events']} on src_file, src_row",
    "rows lost without a reason",
    miss.join(
        qe.where("reason = 'outside_window'").select(*src), src, "left_anti"
    ).count(),
    0,
)
check(
    "REC",
    f"{L['curated.events']} ANTI {L['raw.events']} on event_id",
    "curated events with no raw row",
    ce.select("event_id").join(re_.select("event_id"), "event_id", "left_anti").count(),
    0,
)
dq = qe.where("reason = 'duplicate_event_id'")
check(
    "REC",
    f"{L['quarantine.events']} duplicate_event_id ANTI {L['curated.events']}",
    "repeats without a surviving copy",
    dq.join(ce.select("event_id"), "event_id", "left_anti").count(),
    0,
)
check(
    "REC",
    L["quarantine.events"],
    "(src_file, src_row) repeated",
    qe.count() - qe.select(*src).distinct().count(),
    0,
)
check(
    "REC",
    f"{L['raw.events']} = {L['curated.events']} + {L['quarantine.events']}",
    "rows",
    n["curated.events"] + sum(q["quarantine.events"].values()),
    n["raw.events"],
)
mo = (
    ro.select(*KEY, *src)
    .join(ol.select(*KEY, "src_file"), KEY + ["src_file"], "left_anti")
    .cache()
)
check(
    "REC",
    f"{L['raw.orders']} ANTI {L['curated.order_lines']} on key + src_file",
    "raw lines not kept",
    mo.count(),
    220_811,
)
check(
    "REC",
    f"that result ANTI {L['quarantine.orders']} on src_file, src_row",
    "lines lost without a reason",
    mo.join(qo.select(*src), src, "left_anti").count(),
    0,
)
check(
    "REC",
    f"{L['raw.orders']} ANTI {L['curated.order_lines']} on order_id, line_no",
    "keys missing from curated",
    ro.join(ol, KEY, "left_anti").count(),
    0,
)
check(
    "REC",
    f"{L['curated.order_lines']} ANTI {L['raw.orders']} on order_id, line_no",
    "curated lines with no raw line",
    ol.join(ro, KEY, "left_anti").count(),
    0,
)
mc = rc.join(ca, KEY, "left_anti")
check(
    "REC",
    f"{L['raw.corrections']} ANTI {L['curated.corrections_applied']}",
    "corrections with no applied row",
    mc.count(),
    5,
)
check(
    "REC",
    f"that result ANTI {L['quarantine.corrections']}",
    "corrections lost without a reason",
    mc.join(qc, KEY, "left_anti").count(),
    0,
)
u = ce.agg(F.countDistinct("event_id")).first()[0]
check("A8", L["curated.events"], "distinct event_id = rows", u, n["curated.events"])
check(
    "A8",
    L["curated.order_lines"],
    "distinct (order_id, line_no) = rows",
    ol.select(*KEY).distinct().count(),
    n["curated.order_lines"],
)

rows = [
    ("orders: raw", n["raw.orders"], "", "25 export files"),
    (
        "orders: curated",
        n["curated.order_lines"],
        -q["quarantine.orders"].get("superseded_export", 0),
        "superseded_export",
    ),
    ("corrections: raw", n["raw.corrections"], "", "parsed rows"),
    (
        "corrections: deduped",
        n["raw.corrections"] - q["quarantine.corrections"]["duplicate_correction_key"],
        -q["quarantine.corrections"]["duplicate_correction_key"],
        "duplicate_correction_key",
    ),
    (
        "corrections: applied",
        n["curated.corrections_applied"],
        -q["quarantine.corrections"]["no_matching_order_line"],
        "no_matching_order_line",
    ),
]
for layout in ("old", "new"):
    raw_n = re_.where(F.col("layout") == layout).count()
    rows.append((f"clickstream {layout}: raw", raw_n, "", "source files"))
    for reason in ("outside_window", "duplicate_event_id"):
        k = qe.where((F.col("layout") == layout) & (F.col("reason") == reason)).count()
        raw_n -= k
        rows.append((f"clickstream {layout}: after {reason}", raw_n, -k, reason))
    check(
        "REC",
        L["curated.events"],
        f"rows, {layout} layout = raw minus quarantined",
        lay[layout],
        raw_n,
    )
for x in rows:
    info(
        "reconciliation | "
        + " | ".join(f"{v:,}" if isinstance(v, int) else v for v in x)
    )

# ---------- promotion totals, gifts excluded ----------
prod = F.broadcast(
    T["curated.products"].select("product_id", F.col("category").alias("pc"))
)
pr = F.broadcast(
    T["curated.promotions"].select(
        F.col("promo_code").alias("promo"), "category", "starts_at", "ends_at"
    )
)


def inp(ts):
    return (
        (F.col(ts) >= F.col("starts_at"))
        & (F.col(ts) < F.col("ends_at"))
        & ((F.col("category") == "ALL") | (F.col("category") == F.col("pc")))
    )


paid = F.col("price_ghs") > 0


def cnt(c):
    return F.sum(F.when(c & paid, 1).otherwise(0))


e = {
    x["promo"]: x
    for x in ce.join(prod, "product_id")
    .join(pr, inp("event_ts"))
    .groupBy("promo")
    .agg(
        cnt(F.col("event_type") == "page_view").alias("views_paid"),
        cnt(F.col("event_type") == "cart_add").alias("cart_adds_paid"),
        cnt(F.col("event_type") == "purchase").alias("purchases_paid"),
    )
    .collect()
}
o = {
    x["promo"]: x
    for x in ol.where("status <> 'cancelled'")
    .join(prod, "product_id")
    .join(pr, inp("order_ts"))
    .groupBy("promo")
    .agg(
        F.countDistinct(F.when(~F.col("is_gift_line"), F.col("order_id"))).alias(
            "orders_paid"
        ),
        F.sum("revenue_ghs").alias("revenue_ghs_provisional"),
        F.sum("suspect_unrecorded_discount_ghs").alias("suspect"),
    )
    .collect()
}
src_t = f"{L['curated.events']} in {L['curated.promotions']} windows"
for k, want in (
    ("views_paid", 5_539_653),
    ("cart_adds_paid", 758_195),
    ("purchases_paid", 368_588),
):
    check("A10", src_t, k, sum(x[k] for x in e.values()), want)
src_t = f"{L['curated.order_lines']} in {L['curated.promotions']} windows"
check("A10", src_t, "orders_paid", sum(x["orders_paid"] for x in o.values()), 201_860)
check(
    "A10",
    src_t,
    "revenue_ghs_provisional",
    f"{sum(x['revenue_ghs_provisional'] for x in o.values()):,.2f}",
    "462,415,401.78",
)
with open(
    os.path.join(
        os.path.dirname(os.path.abspath(__file__)),
        "..",
        "diagnosis",
        "out",
        "d3_report_impact.csv",
    )
) as f:
    d3 = {d["promo_code"]: d for d in csv.DictReader(f)}
p = "all_fixed_abcdef__"
diff = [
    c
    for c, d in d3.items()
    if (
        e[c]["views_paid"],
        e[c]["cart_adds_paid"],
        e[c]["purchases_paid"],
        o[c]["orders_paid"],
        f"{o[c]['revenue_ghs_provisional']:.2f}",
    )
    != (
        int(d[p + "views"]),
        int(d[p + "cart_adds"]),
        int(d[p + "purchases"]),
        int(d[p + "orders"]),
        f"{float(d[p + 'revenue_ghs']):.2f}",
    )
]
check(
    "A10",
    f"{L['curated.events']}, {L['curated.order_lines']} vs d3_report_impact.csv",
    f"promotions that differ, of {len(d3)}",
    len(diff),
    0,
)

# ---------- migration step ----------
days = {}
for d, k, v in (
    ce.where(C.between("event_ts", C.dt.date(2025, 7, 1), C.dt.date(2025, 7, 25)))
    .groupBy(F.from_unixtime(F.unix_seconds("event_ts"), "yyyy-MM-dd"), "event_type")
    .count()
    .collect()
):
    days.setdefault(k, {})[d] = v
for k in sorted(days):

    def m(ds):
        return sum(days[k].get(f"2025-07-{x:02d}", 0) for x in ds) / len(ds)

    quiet_b, quiet_a = (
        (1, 2, 3, 4, 7, 8, 10),
        (14, 15, 16, 17, 18, 21, 22),
    )  # weekdays without a promotion
    ratio = m(quiet_a) / m(quiet_b)
    check(
        "A11",
        L["curated.events"],
        f"{k}: mean per day after / before the migration, 7 promotion-free weekdays each side",
        f"{ratio:.3f}",
        "0.8 to 1.25 [Assumption]",
        0.8 <= ratio <= 1.25,
    )

# ---------- bulk and other flags ----------
st = [
    (x[0], x[1])
    for x in T["curated.bulk_customers"].select("customer_id", "bulk_lines").collect()
]
again = [
    (x[0], x[1]) for x in find_bulk(ol).select("customer_id", "bulk_lines").collect()
]
check("BULK", L["curated.bulk_customers"], "stored list", st, [(100001, 29668)])
check(
    "BULK",
    f"find_bulk({L['curated.order_lines']})",
    "recomputed from the finished table = stored",
    again,
    st,
)
fl = ol.agg(
    *[
        F.sum(F.col(c).cast("int")).alias(c)
        for c in (
            "is_gift_line",
            "is_bulk_customer",
            "before_launch",
            "suspect_unrecorded_discount",
            "clock_unverified",
        )
    ],
    F.sum("suspect_unrecorded_discount_ghs").alias("ghs"),
).first()
check("FLAG", L["curated.order_lines"], "is_gift_line", fl["is_gift_line"], 10_773)
info(
    f"{L['curated.order_lines']} flags: "
    + ", ".join(f"{k}={v:,}" for k, v in fl.asDict().items())
)
for k in C.TABLES:
    if k in T:
        info(f"rows {L[k]} = {T[k].count():,}")
lines.append(
    f"RESULT {'PASS' if not bad else 'FAIL'}: {sum(x.startswith('PASS') for x in lines)} passed, {bad} failed"
)
print(lines[-1])
with open(f"{C.OUT}/acceptance_stage3.txt", "w") as f:
    f.write("\n".join(lines) + "\n")
spark.stop()
sys.exit(bool(bad))

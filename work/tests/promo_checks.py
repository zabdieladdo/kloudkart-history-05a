"""Checks on curated.promo_report, ops.coverage_gaps and reconciliation.csv. Full data only for the fixed numbers. Writes work/out/promo_checks.txt.

spark-submit /home/jovyan/work/tests/promo_checks.py
"""

import csv
import datetime as dt
import os
import sys
from decimal import Decimal as D

sys.path.insert(
    0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "jobs")
)
import common as C
import promo_table as P
from pyspark.sql import functions as F

FULL = C.PREFIX == ""
spark = C.get_spark("promo_checks")
T = {k: C.table(k) for k in C.TABLES}
PR, OL, CE = T["curated.promo_report"], T["curated.order_lines"], T["curated.events"]
lines, bad = [], 0


def say(s):
    lines.append(s)
    print(s, flush=True)


def check(tag, where, what, got, want):
    global bad
    ok = got == want
    bad += not ok

    def f(v):
        return f"{v:,}" if isinstance(v, (int, D)) else str(v)

    say(
        f"{'PASS' if ok else 'FAIL'} | {tag} | {where} | {what} | expected {f(want)} | observed {f(got)}"
    )


rows = {r["promo_code"]: r.asDict() for r in spark.table(PR).collect()}


def tot(c):
    return sum(r[c] for r in rows.values())


live = spark.sql(
    f"SELECT count(*), sum(suspect_unrecorded_discount_ghs) FROM {OL} WHERE suspect_unrecorded_discount"
).first()

good, why = P.promo_is_current(spark)
check("CURRENT", PR, f"promo_is_current ({why})", good, True)

# ---------- totals ----------
check(
    "PROMO",
    PR,
    "rows, one per promotion",
    (len(rows), spark.table(PR).count()),
    (74, 74),
)
check(
    "TIE",
    f"{PR} vs {OL}",
    "suspect lines",
    tot("suspect_unrecorded_discount_lines"),
    live[0],
)
check(
    "TIE",
    f"{PR} vs {OL}",
    "suspect GHS",
    tot("suspect_unrecorded_discount_ghs"),
    live[1],
)
if FULL:
    check("TIE", PR, "suspect lines", tot("suspect_unrecorded_discount_lines"), 55_371)
    check(
        "TIE",
        PR,
        "suspect GHS",
        tot("suspect_unrecorded_discount_ghs"),
        D("20620030.26"),
    )
    for c, want in (
        ("views_paid", 5_539_653),
        ("cart_adds_paid", 758_195),
        ("purchases_paid", 368_588),
        ("orders_paid", 201_860),
        ("revenue_ghs_provisional", D("462415401.78")),
    ):
        check("A10", PR, f"sum of {c}", tot(c), want)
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
    check(
        "VAR",
        f"{PR} vs read_tests6.py X5",
        "sum of revenue_excl_returned",
        tot("revenue_excl_returned"),
        D("447717219.07"),
    )
    check(
        "VAR",
        f"{PR} vs read_tests6.py X5",
        "sum of revenue_ghs_provisional_ex_bulk",
        tot("revenue_ghs_provisional_ex_bulk"),
        D("300452082.13"),
    )
    a, m = (
        "all_fixed_abcdef__",
        {
            "views_paid": "views",
            "cart_adds_paid": "cart_adds",
            "purchases_paid": "purchases",
            "orders_paid": "orders",
            "revenue_ghs_provisional": "revenue_ghs",
        },
    )
    check(
        "A10",
        f"{PR} vs d3_report_impact.csv",
        "promotions that differ in any of five columns",
        sum(
            any(
                D(str(rows[c][k])) != D(str(round(float(d[a + v]), 2)))
                for k, v in m.items()
            )
            for c, d in d3.items()
        ),
        0,
    )
    check(
        "COVER",
        PR,
        "promotions with a comparison day in the gap",
        sorted(
            c for c, r in rows.items() if "comparison_day_in_gap" in r["coverage_flag"]
        ),
        ["FS2506B", "FS2506C", "FS2507A"],
    )
    check(
        "COVER",
        PR,
        "promotions with order lines exported twice",
        sorted(
            c for c, r in rows.items() if "orders_re_exported" in r["coverage_flag"]
        ),
        ["BLACKFRI25", "FS2511A", "FS2511B", "FS2511C"],
    )
    check(
        "CORR",
        PR,
        "promotions changed by the Finance corrections",
        [
            c
            for c, r in rows.items()
            if r["revenue_ghs_before_corrections"] != r["revenue_ghs_provisional"]
        ],
        ["FS2603A"],
    )

# ---------- overlaps ----------
pairs = spark.sql(f"""SELECT a.promo_code, b.promo_code FROM {T["curated.promotions"]} a JOIN {T["curated.promotions"]} b ON a.promo_code < b.promo_code
                      AND a.starts_at < b.ends_at AND b.starts_at < a.ends_at""").collect()
check(
    "OVERLAP",
    T["curated.promotions"],
    "pairs of promotions that share any time, whatever the category",
    len(pairs),
    0,
)
check(
    "OVERLAP",
    PR,
    "rows with overlapping_promotions above 0",
    sum(r["overlapping_promotions"] > 0 for r in rows.values()),
    0,
)
# The real calendar never uses the overlap rule, so it is tested on made-up rows: a 20% sale for ALL around a 25% sale for Fashion.
day = int(dt.datetime(2025, 5, 1, tzinfo=dt.timezone.utc).timestamp())
toy = [
    dict(promo_code="WIDE", category="ALL", discount_pct=20, s=day, e=day + 86400),
    dict(
        promo_code="NARROW",
        category="Fashion",
        discount_pct=25,
        s=day + 36000,
        e=day + 43200,
    ),
    dict(
        promo_code="WEEKLATER",
        category="Groceries",
        discount_pct=10,
        s=day + 7 * 86400 + 3600,
        e=day + 7 * 86400 + 7200,
    ),
]
days, shared = P.plan(toy, [])
check(
    "OVERLAP",
    "made-up calendar",
    "overlapping_promotions",
    shared,
    {"WIDE": 1, "NARROW": 1, "WEEKLATER": 0},
)
check(
    "OVERLAP",
    "made-up calendar",
    "comparison day +7 of WIDE, of NARROW (Groceries sale that day)",
    (days["WIDE"][7], days["NARROW"][7]),
    ("promotion", None),
)
slot = P.slots(spark, toy, days, ["Fashion", "Groceries"])
prod = spark.createDataFrame(
    [(1, "Fashion", D("100.00"))],
    "product_id int, pc string, list_price_ghs decimal(12,2)",
)
t = "timestamp_seconds(%d)"
ev = (
    spark.createDataFrame(
        [
            ("O1", 1, D("80.00")),
            ("O2", 1, D("75.00")),
            ("O3", 1, D("80.00")),
            ("O3", 1, D("75.00")),
            ("O4", 1, D("90.00")),
        ],
        "order_id string, product_id int, price_ghs decimal(12,2)",
    )
    .withColumn("event_type", F.lit("purchase"))
    .withColumn("event_ts", F.expr(t % (day + 36600)))
)
ol = spark.createDataFrame(
    [
        (o, 1, 1, 2, D("100.00"), D("0.00"), None, "delivered")
        for o in ("O1", "O2", "O3", "O4")
    ],
    "order_id string, line_no int, product_id int, quantity int, unit_price_ghs decimal(12,2), discount_ghs decimal(12,2), promo_code string, status string",
)
got = sorted(
    (r["order_id"], r["promo"], str(r["ghs"]))
    for r in P.suspect_lines(ol, ev, slot, prod).collect()
)
check(
    "OVERLAP",
    "made-up lines",
    "each suspect line lands in one promotion, by price",
    got,
    [("O1", "WIDE", "40.00"), ("O2", "NARROW", "50.00"), ("O3", "NARROW", "50.00")],
)

# ---------- baseline and lift, recomputed another way: plain time ranges, no hour slots ----------
TEST = [
    "FS2410A",
    "FS2412A",
    "BLACKFRI24",
    "FS2506C",
    "FS2507A",
    "BLACKFRI25",
    "FS2603A",
    "FS2609C",
]
spark.sql(f"""CREATE OR REPLACE TEMP VIEW w AS SELECT p.promo_code AS promo, p.category AS cat, o AS d, p.starts_at + make_dt_interval(o) AS s, p.ends_at + make_dt_interval(o) AS e
              FROM {T["curated.promotions"]} p LATERAL VIEW explode(array(-28,-21,-14,-7,0,7,14,21,28)) x AS o WHERE p.promo_code IN ({",".join(repr(x) for x in TEST)})""")
spark.sql(f"""CREATE OR REPLACE TEMP VIEW v AS SELECT * FROM w WHERE d = 0 OR (s >= timestamp'2024-10-01T00:00:00Z' AND e <= timestamp'2026-10-01T00:00:00Z'
              AND NOT EXISTS (SELECT 1 FROM {T["ops.coverage_gaps"]} g WHERE g.gap_start < w.e AND w.s < g.gap_end)
              AND NOT EXISTS (SELECT 1 FROM {T["curated.promotions"]} q WHERE q.starts_at < w.e AND w.s < q.ends_at AND (q.category = w.cat OR q.category = 'ALL' OR w.cat = 'ALL')))""")
spark.sql("CACHE TABLE v")
J = f"JOIN {T['curated.products']} p USING (product_id) JOIN v ON x.%s >= v.s AND x.%s < v.e AND (v.cat = 'ALL' OR v.cat = p.category) GROUP BY promo, d"
e = spark.sql(
    f"SELECT /*+ BROADCAST(v) */ promo, d, count_if(event_type = 'page_view' AND price_ghs > 0) AS views_paid, count_if(event_type = 'purchase' AND price_ghs > 0) AS purchases_paid, count_if(event_type = 'cart_add') AS cart_adds_all "
    f"FROM {CE} x " + J.replace("%s", "event_ts")
)
o = spark.sql(
    f"SELECT /*+ BROADCAST(v) */ promo, d, count(DISTINCT order_id) AS orders, sum(CASE WHEN NOT is_bulk_customer THEN revenue_ghs ELSE 0 END) AS revenue_ghs_provisional_ex_bulk, "
    f"sum(CASE WHEN status = 'delivered' THEN revenue_ghs ELSE 0 END) AS revenue_delivered_only FROM (SELECT * FROM {OL} WHERE status <> 'cancelled') x "
    + J.replace("%s", "order_ts")
)
res = {}
for df in (e, o):
    for r in df.collect():
        res.setdefault((r["promo"], r["d"]), {}).update(r.asDict())
valid = {
    p: [
        r["d"]
        for r in spark.sql(f"SELECT d FROM v WHERE promo = '{p}' AND d <> 0").collect()
    ]
    for p in TEST
}
check(
    "LIFT",
    f"{PR} vs time ranges on {T['curated.promotions']}, {T['ops.coverage_gaps']}",
    f"valid comparison days of {', '.join(TEST)}",
    [rows[p]["baseline_valid_days"] for p in TEST],
    [len(valid[p]) for p in TEST],
)
for m in (
    "views_paid",
    "cart_adds_all",
    "purchases_paid",
    "orders",
    "revenue_ghs_provisional_ex_bulk",
    "revenue_delivered_only",
):
    off = []
    for p in TEST:

        def g(d):
            return float(res.get((p, d), {}).get(m) or 0)

        base = (
            sum(g(d) for d in valid[p]) / len(valid[p])
            if len(valid[p]) >= C.BASELINE_MIN_DAYS
            else None
        )
        r = rows[p]
        same = abs(float(r[m]) - g(0)) < 0.005 and (
            (base is None and r["lift_" + m] is None)
            or (
                base is not None
                and abs(float(r["baseline_" + m]) - base) < 0.006
                and abs(r["lift_" + m] - (g(0) / base - 1)) < 1e-6
            )
        )
        off += [] if same else [p]
    check(
        "LIFT",
        f"{PR} vs {CE if m in ('views_paid', 'cart_adds_all', 'purchases_paid') else OL}",
        f"{m}: promotions of {len(TEST)} whose window, baseline or lift differs",
        off,
        [],
    )

# ---------- reconciliation.csv against the locked table ----------
if FULL:
    with open(f"{C.OUT}/reconciliation.csv") as f:
        rec = {
            r["Stage"]: (int(r["Rows"]), int(r["Delta"] or 0))
            for r in csv.DictReader(f)
        }
    want = {
        "orders: raw": (5_310_290, 0),
        "orders: deduped": (5_089_479, -220_811),
        "corrections: raw": (1_891, 0),
        "corrections: deduped": (1_889, -2),
        "corrections: valid": (1_884, -5),
        "clickstream old: in-window": (35_338_131, -113),
        "clickstream new: in-window": (72_584_674, -470),
        "clickstream new: deduped": (72_155_179, -429_495),
        "clickstream: curated total": (107_493_310, 0),
    }
    check(
        "REC",
        "work/out/reconciliation.csv vs locked decisions section 4",
        "stages that differ, of 9",
        [k for k, v in want.items() if rec.get(k) != v],
        [],
    )
ids = [
    r[0]
    for r in spark.sql(
        f"SELECT snapshot_id FROM {PR}.snapshots ORDER BY committed_at DESC LIMIT 4"
    ).collect()
]
hashes = {
    C.content_hash(spark.sql(f"SELECT * FROM {PR} VERSION AS OF {i}")) for i in ids
}
check(
    "RERUN",
    PR,
    f"different contents across the last {len(ids)} runs of promo_table.py",
    len(hashes),
    1,
)
say(f"INFO | {PR} content hash {C.content_hash(spark.table(PR))}")
say(
    f"RESULT {'PASS' if not bad else 'FAIL'}: {sum(x.startswith('PASS') for x in lines)} passed, {bad} failed"
)
if FULL:
    with open(f"{C.OUT}/promo_checks.txt", "w") as f:
        f.write("\n".join(lines) + "\n")
spark.stop()
sys.exit(bool(bad))

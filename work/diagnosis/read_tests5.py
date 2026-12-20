"""read_tests5.py - Lab 05A diagnosis, remaining issue hunt. READ-ONLY on raw data.
Run via docker compose exec -T spark spark-submit, grep filter on [OK]/[FAIL]/3-space lines.
EDIT the CONFIG block if a path or column name differs. Each test is independent:
one FAIL does not stop the others. [OK] means the test ran, not that the result is good.
"""

import os, glob, traceback, time
from functools import reduce
from pyspark.sql import SparkSession, functions as F

# ---------------- CONFIG ----------------
DATA = os.environ.get("KK_DATA") or os.environ.get("DATA", "/home/jovyan/data/history")
CLICK = f"{DATA}/clickstream"
ORDERS = f"{DATA}/orders"
PROMOS = (
    glob.glob(f"{DATA}/**/promotions.csv", recursive=True)
    or [f"{DATA}/reference/promotions.csv"]
)[0]
# ----------------------------------------

spark = (
    SparkSession.builder.appName("read_tests5")
    .config("spark.sql.session.timeZone", "Etc/UTC")
    .config("spark.sql.parquet.inferTimestampNTZ.enabled", "true")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")


def out(df, n=40):
    cols = df.columns
    print("   " + " | ".join(cols))
    for r in df.limit(n).collect():
        print("   " + " | ".join(str(r[c]) for c in cols))


def say(s):
    print("   " + str(s))


RESULTS = []


def run(name, fn):
    t0 = time.time()
    try:
        print(f"[OK]   {name}:")
        fn()
        RESULTS.append((name, "ok", time.time() - t0))
    except Exception as e:
        print(f"[FAIL] {name}: {type(e).__name__}: {str(e)[:300]}")
        traceback.print_exc()
        RESULTS.append((name, "FAIL", time.time() - t0))


# ---------- build frames ----------
old_dirs = sorted(d for d in glob.glob(f"{CLICK}/year=*/month=*") if os.path.isdir(d))
new_dirs = sorted(d for d in glob.glob(f"{CLICK}/ingest_date=*") if os.path.isdir(d))
print(f"   old folders={len(old_dirs)} new folders={len(new_dirs)}")
if not old_dirs or not new_dirs:
    print(f"[FAIL] path discovery: check CLICK={CLICK}")
    raise SystemExit(1)

old = spark.read.parquet(*old_dirs) if old_dirs else None
new = spark.read.parquet(*new_dirs) if new_dirs else None


def common(df, layout):
    price = F.col("price_ghs") if layout == "old" else F.col("price_pesewas") / 100.0
    return df.select(
        "event_id",
        F.col("event_ts").cast("timestamp").alias("event_ts"),
        F.col("customer_id").cast("long").alias("customer_id"),
        "product_id",
        "event_type",
        "order_id",
        price.alias("price_ghs"),
        F.lit(layout).alias("layout"),
    )


ev = common(old, "old").unionByName(common(new, "new"))

# orders: read file by file, cast customer_id AFTER read, tag era + source file
ofiles = sorted(d for d in glob.glob(f"{ORDERS}/export_date=*") if os.path.isdir(d))
parts = []
for f in ofiles:
    d = spark.read.parquet(f)
    era = dict(d.dtypes)["customer_id"]
    parts.append(
        d.withColumn("customer_id", F.col("customer_id").cast("string"))
        .withColumn("src", F.lit(os.path.basename(f)))
        .withColumn("era", F.lit(era))
    )
orders = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), parts)
OC = set(orders.columns)
print(f"   order files={len(ofiles)} order cols={sorted(OC)}")
print(f"   clickstream cols old={sorted(old.columns)} new={sorted(new.columns)}")
orders = orders.cache()


# ---------- T1 duplicates ----------
def t1():
    for nm, d in (("old", old), ("new", new)):
        r = d.agg(
            F.count("*").alias("n"), F.countDistinct("event_id").alias("nd")
        ).first()
        say(
            f"{nm}: rows={r['n']:,} distinct event_id={r['nd']:,} dup_rows={r['n'] - r['nd']:,}"
        )
    r = (
        old.select("event_id")
        .unionByName(new.select("event_id"))
        .agg(F.count("*").alias("n"), F.countDistinct("event_id").alias("nd"))
        .first()
    )
    say(f"old+new: rows={r['n']:,} distinct={r['nd']:,} dup_rows={r['n'] - r['nd']:,}")
    say("generator log said 107,493,893 events; raw total 107,923,388; gap 429,495")


# ---------- T2 purchases vs order lines by month ----------
purch = ev.where(F.col("order_id").isNotNull()).cache()


def t2():
    say("events carrying order_id, by layout and event_type:")
    out(purch.groupBy("layout", "event_type").count().orderBy("layout", "event_type"))
    a = purch.groupBy(F.date_format("event_ts", "yyyy-MM").alias("m")).agg(
        F.count("*").alias("purchase_events"),
        F.countDistinct("order_id").alias("ev_orders"),
    )
    b = orders.groupBy(F.date_format("order_ts", "yyyy-MM").alias("m")).agg(
        F.count("*").alias("order_lines"), F.countDistinct("order_id").alias("orders")
    )
    out(
        a.join(b, "m", "full")
        .orderBy("m")
        .withColumn(
            "lines_minus_events", F.col("order_lines") - F.col("purchase_events")
        ),
        40,
    )


# ---------- T3 migration-gap window ----------
def t3():
    lo, hi = "2025-07-08", "2025-07-17"
    a = (
        purch.where(F.to_date("event_ts").between(lo, hi))
        .groupBy(F.to_date("event_ts").alias("d"))
        .agg(F.count("*").alias("purchase_events"))
    )
    b = (
        orders.where(F.to_date("order_ts").between(lo, hi))
        .groupBy(F.to_date("order_ts").alias("d"))
        .agg(F.countDistinct("order_id").alias("orders"))
    )
    c = (
        ev.where(F.to_date("event_ts").between(lo, hi))
        .groupBy(F.to_date("event_ts").alias("d"))
        .agg(F.count("*").alias("all_events"))
    )
    out(c.join(a, "d", "full").join(b, "d", "full").orderBy("d"))


# ---------- T4 orders vs clickstream both directions + customer_id mapping ----------
def t4():
    o = orders.select("order_id", "customer_id", "era").distinct()
    e = purch.select("order_id", F.col("customer_id").alias("cs_cust")).distinct()
    say(
        f"orders distinct order_id={orders.select('order_id').distinct().count():,}; "
        f"purchase-side distinct order_id={e.select('order_id').distinct().count():,}"
    )
    say(
        f"orders with NO clickstream order_id: {o.join(e, 'order_id', 'left_anti').count():,}"
    )
    say(
        f"clickstream order_id with NO order: {e.join(o, 'order_id', 'left_anti').count():,}"
    )
    mapped = F.when(
        F.col("customer_id").startswith("C"),
        F.regexp_replace("customer_id", "^C0*", "").cast("long"),
    ).otherwise(F.col("customer_id").cast("long"))
    j = o.join(e, "order_id").withColumn("mapped", mapped)
    out(
        j.groupBy("era").agg(
            F.count("*").alias("joined"),
            F.sum(F.when(F.col("mapped") == F.col("cs_cust"), 1).otherwise(0)).alias(
                "match_strip_C_zeros"
            ),
            F.sum(F.when(F.col("cs_cust").isNull(), 1).otherwise(0)).alias("cs_null"),
            F.sum(F.when(F.col("cs_cust") == 0, 1).otherwise(0)).alias("cs_zero"),
        )
    )
    say("examples where mapping rule does not match:")
    out(
        j.where(F.col("mapped") != F.col("cs_cust")).select(
            "order_id", "customer_id", "mapped", "cs_cust"
        ),
        8,
    )
    say("anonymous encoding in clickstream (null vs 0) by layout:")
    out(
        ev.groupBy("layout").agg(
            F.sum(F.when(F.col("customer_id").isNull(), 1).otherwise(0)).alias(
                "null_cust"
            ),
            F.sum(F.when(F.col("customer_id") == 0, 1).otherwise(0)).alias("zero_cust"),
            F.count("*").alias("rows"),
        )
    )


# ---------- T5 zero prices ----------
def t5():
    say("orders lines with unit_price_ghs == 0, by promo_code/status:")
    zc = [c for c in ("promo_code", "status") if c in OC]
    z = orders.where(F.col("unit_price_ghs") == 0)
    say(f"zero-priced order lines: {z.count():,} of {orders.count():,}")
    out(z.groupBy(*zc).count().orderBy(F.desc("count")), 15)
    zev = ev.where((F.col("price_ghs") == 0))
    out(
        zev.groupBy("layout", "event_type").agg(
            F.count("*").alias("zero_price_events"),
            F.sum(F.when(F.col("order_id").isNotNull(), 1).otherwise(0)).alias(
                "with_order_id"
            ),
        ),
        15,
    )
    j = (
        zev.where(F.col("order_id").isNotNull())
        .select("order_id", "product_id")
        .join(
            orders.select(
                "order_id",
                "product_id",
                "unit_price_ghs",
                *[c for c in ("promo_code",) if c in OC],
            ),
            ["order_id", "product_id"],
            "left",
        )
    )
    say("zero-price purchase events joined to order line (unit_price, promo_code):")
    out(
        j.groupBy(*[c for c in ("unit_price_ghs", "promo_code") if c in j.columns])
        .count()
        .orderBy(F.desc("count")),
        10,
    )


# ---------- T6 event_type vocab and what the report counts ----------
def t6():
    out(ev.groupBy("layout", "event_type").count().orderBy("layout", "event_type"), 60)
    rep = ev.where(F.col("event_type").isin("page_view", "cart_add", "purchase"))
    out(
        ev.groupBy("layout")
        .count()
        .join(
            rep.groupBy("layout").agg(F.count("*").alias("counted_by_report")), "layout"
        )
    )


# ---------- T7 orders export duplicates ----------
def t7():
    key = ["order_id", "line_no"] if "line_no" in OC else ["order_id", "product_id"]
    say(f"duplicate key = {key}")
    g = orders.groupBy(*key).agg(
        F.count("*").alias("n"), F.collect_set("src").alias("srcs")
    )
    d = g.where("n > 1")
    say(
        f"keys with n>1: {d.count():,}; extra rows: {d.agg(F.sum(F.col('n') - 1)).first()[0]}"
    )
    out(
        d.groupBy(F.array_join(F.sort_array("srcs"), " + ").alias("src_set"))
        .count()
        .orderBy(F.desc("count")),
        15,
    )
    vals = [
        c for c in ("quantity", "unit_price_ghs", "discount_ghs", "status") if c in OC
    ]
    dv = (
        orders.groupBy(*key)
        .agg(
            F.count("*").alias("n"), *[F.countDistinct(c).alias("d_" + c) for c in vals]
        )
        .where("n > 1")
    )
    out(
        dv.agg(
            F.count("*").alias("dup_keys"),
            *[
                F.sum(F.when(F.col("d_" + c) > 1, 1).otherwise(0)).alias("differs_" + c)
                for c in vals
            ],
        )
    )
    say("rows per export file (+ exported_at range if present):")
    aggs = [
        F.count("*").alias("rows"),
        F.min("order_ts").alias("min_order_ts"),
        F.max("order_ts").alias("max_order_ts"),
    ]
    if "exported_at" in OC:
        aggs += [
            F.min("exported_at").alias("min_exp"),
            F.max("exported_at").alias("max_exp"),
        ]
    out(orders.groupBy("src").agg(*aggs).orderBy("src"), 30)
    a, b = "2025-12-02", "2026-01-05"
    fa = orders.where(F.col("src").contains(a)).select(*key).distinct()
    fb = orders.where(F.col("src").contains(b)).select(*key).distinct()
    say(
        f"{a} vs {b}: only_in_first={fa.join(fb, key, 'left_anti').count():,} "
        f"only_in_second={fb.join(fa, key, 'left_anti').count():,} shared={fa.join(fb, key).count():,}"
    )


# ---------- T8 value vocab across orders migration boundary ----------
def t8():
    for c in ("status", "channel", "city", "payment_method"):
        if c in OC:
            say(f"{c} by era:")
            out(orders.groupBy("era", c).count().orderBy("era", F.desc("count")), 30)
    num = [c for c in ("quantity", "unit_price_ghs", "discount_ghs") if c in OC]
    out(
        orders.groupBy("era").agg(
            *[
                x
                for c in num
                for x in (
                    F.min(c).alias("min_" + c),
                    F.max(c).alias("max_" + c),
                    F.round(F.avg(c), 2).alias("avg_" + c),
                )
            ]
        )
    )
    if "status" in OC:
        rev = orders.withColumn(
            "rev", F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs")
        )
        out(
            rev.groupBy("status").agg(
                F.count("*").alias("lines"),
                F.round(F.sum("rev"), 2).alias("revenue_ghs"),
            )
        )
        say("discount larger than line value (discount per line vs per unit?):")
        say(rev.where(F.col("rev") < 0).count())


# ---------- T9 window, late folders, promo windows ----------
def t9():
    late = [
        os.path.basename(d)
        for d in new_dirs
        if os.path.basename(d) > "ingest_date=2026-09-30"
    ]
    say(f"new ingest folders after 2026-09-30: {late}")
    for nm in ("min", "max"):
        pass
    r = ev.agg(
        F.min("event_ts").alias("min_ts"), F.max("event_ts").alias("max_ts")
    ).first()
    say(f"event_ts min={r['min_ts']} max={r['max_ts']}")
    out(
        ev.where(
            (F.col("event_ts") < "2024-10-01") | (F.col("event_ts") >= "2026-10-01")
        )
        .groupBy(
            "layout",
            F.when(F.col("event_ts") < "2024-10-01", "before_window")
            .otherwise("after_window")
            .alias("side"),
        )
        .count()
    )
    p = spark.read.option("header", True).option("inferSchema", True).csv(PROMOS)
    say(f"promo columns: {p.columns}")
    out(
        p.agg(
            F.count("*").alias("promos"),
            F.min("starts_at_local").alias("first_start"),
            F.max("ends_at_local").alias("last_end"),
        )
    )
    say("promos starting before 2024-10-04 or ending after 2026-09-28 (edge exposure):")
    out(
        p.where(
            (F.col("starts_at_local") < "2024-10-04")
            | (F.col("ends_at_local") > "2026-09-28")
        ),
        10,
    )
    say("promos with ends <= starts, or duplicate promo_code:")
    out(p.where(F.col("ends_at_local") <= F.col("starts_at_local")), 10)
    out(p.groupBy("promo_code").count().where("count > 1"), 10)


for name, fn in (
    ("T1 duplicates event_id (old, new, combined)", t1),
    ("T2 purchase events vs order lines by month", t2),
    ("T3 migration gap: events/orders per day 07-08..07-17", t3),
    ("T4 orders<->clickstream both directions + customer_id mapping", t4),
    ("T5 zero prices: orders side and event side", t5),
    ("T6 event_type vocab per layout, report-counted rows", t6),
    ("T7 orders export duplicates and Dec/Jan relation", t7),
    ("T8 orders value vocab/ranges across int->string boundary", t8),
    ("T9 window edges, late folders, promo exposure", t9),
):
    run(name, fn)

print("   summary: " + "; ".join(f"{n.split()[0]}={s} {t:.0f}s" for n, s, t in RESULTS))

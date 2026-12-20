"""read_tests6.py - Lab 05A diagnosis: corrections, reference data, reconciliation. READ-ONLY on raw data.
Run: docker compose exec -T spark spark-submit /home/jovyan/work/diagnosis/read_tests6.py
Optional: pass test ids to run a subset, e.g. read_tests6.py C1 C2
C*, P*, R* are the tests in the stage 2 brief. X* are extra tests for leads raised by read_tests5.
[OK] means the test ran, not that the result is good. Each test is independent.
Writes one derived file: out/reconciliation_draft.csv (test R2).
"""

import csv, glob, os, sys, time, traceback
from pyspark.sql import SparkSession, Window, functions as F

# ---------------- CONFIG ----------------
DATA = os.environ.get("KK_DATA") or os.environ.get("DATA", "/home/jovyan/data/history")
CLICK, ORDERS = f"{DATA}/clickstream", f"{DATA}/orders"
CORR = f"{DATA}/corrections/finance_corrections.csv"
PRODUCTS, PROMOS = (
    f"{DATA}/reference/products.parquet",
    f"{DATA}/reference/promotions.csv",
)
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "out")
WIN_LO, WIN_HI = "2024-10-01", "2026-10-01"  # half-open, UTC
GEN_EVENTS = 107_493_893  # quoted in the brief; the log itself is not on disk
KEY = ["order_id", "line_no"]
OLD_SCHEMA = (
    "event_id string, session_id string, customer_id long, product_id int, event_type string, "
    "event_ts timestamp_ntz, price_ghs double, device string, city string, referrer string, order_id string"
)
NEW_SCHEMA = (
    "event_id string, session_id string, customer_id long, product_id int, event_type string, "
    "event_ts timestamp, price_pesewas long, device string, city string, referrer string, "
    "order_id string, app_version string"
)
ORD_SCHEMA = (
    "order_id string, line_no int, customer_id {cid}, product_id int, quantity int, "
    "unit_price_ghs decimal(12,2), discount_ghs decimal(12,2), promo_code string, order_ts timestamp_ntz, "
    "channel string, city string, status string, exported_at timestamp_ntz"
)
V1_LAST_EXPORT = "2025-07-02"  # customer_id is int64 up to here, string after (T4)
KNOWN_TYPES = [
    "page_view",
    "view",
    "cart_add",
    "add_to_cart",
    "purchase",
    "search",
    "wishlist",
]
# ----------------------------------------

spark = (
    SparkSession.builder.appName("read_tests6")
    .config("spark.sql.session.timeZone", "Etc/UTC")
    .config("spark.sql.parquet.inferTimestampNTZ.enabled", "true")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")


def say(s):
    print("   " + str(s), flush=True)


def out(df, n=40):
    say(" | ".join(df.columns))
    for r in df.limit(n).collect():
        say(" | ".join(str(v) for v in r))


def cid(c):
    """v1 '245195' and v2 'C0245195' -> 245195 (mapping proven in T4)."""
    return F.regexp_replace(F.col(c), "^C0*", "").cast("long")


def cnt(cond):
    return F.sum(F.when(cond, 1).otherwise(0))


RESULTS = []


def run(name, fn):
    t0 = time.time()
    print(f"[OK]   {name}:", flush=True)
    try:
        fn()
        RESULTS.append((name, "ok", time.time() - t0))
    except Exception as e:
        print(f"[FAIL] {name}: {type(e).__name__}: {str(e)[:300]}", flush=True)
        traceback.print_exc()
        RESULTS.append((name, "FAIL", time.time() - t0))


# ---------- frames ----------
old = (
    spark.read.schema(OLD_SCHEMA + ", year int, month int")
    .option("basePath", CLICK)
    .parquet(f"{CLICK}/year=*/month=*")
)
new = (
    spark.read.schema(NEW_SCHEMA + ", ingest_date date")
    .option("basePath", CLICK)
    .parquet(f"{CLICK}/ingest_date=*")
)
COMMON = [
    "event_id",
    "session_id",
    "customer_id",
    "product_id",
    "event_type",
    "device",
    "city",
    "order_id",
]
ev = old.select(
    *COMMON,
    F.col("event_ts").cast("timestamp").alias("event_ts"),
    "price_ghs",
    F.lit("old").alias("layout"),
).unionByName(
    new.select(
        *COMMON,
        "event_ts",
        (F.col("price_pesewas") / 100).alias("price_ghs"),
        F.lit("new").alias("layout"),
    )
)

v1, v2 = [], []
for d in sorted(glob.glob(f"{ORDERS}/export_date=*")):
    (v1 if d.split("=")[-1] <= V1_LAST_EXPORT else v2).append(d)
orders = (
    spark.read.schema(ORD_SCHEMA.format(cid="long"))
    .parquet(*v1)
    .withColumn("customer_id", F.col("customer_id").cast("string"))
    .unionByName(spark.read.schema(ORD_SCHEMA.format(cid="string")).parquet(*v2))
    .withColumn("order_ts", F.col("order_ts").cast("timestamp"))
).cache()
# one row per order line: the latest export wins (only the Nov 2025 re-export is affected, T7)
dedup = (
    orders.withColumn(
        "rn",
        F.row_number().over(Window.partitionBy(*KEY).orderBy(F.desc("exported_at"))),
    )
    .where("rn = 1")
    .drop("rn")
).cache()

corr = (
    spark.read.option("header", True)
    .option("multiLine", True)
    .option("quote", '"')
    .option("escape", '"')
    .option("mode", "PERMISSIVE")
    .option("columnNameOfCorruptRecord", "_bad")
    .schema(
        "order_id string, line_no int, correct_discount_ghs decimal(12,2), reason string, "
        "raised_on date, _bad string"
    )
    .csv(CORR)
).cache()
products = spark.read.parquet(PRODUCTS).cache()
promos = (
    spark.read.option("header", True)
    .schema(
        "promo_code string, promo_name string, category string, hero_product_id int, discount_pct int, "
        "starts_at_local string, ends_at_local string"
    )
    .csv(PROMOS)
    .withColumn("s", F.to_timestamp("starts_at_local", "yyyy-MM-dd HH:mm"))
    .withColumn("e", F.to_timestamp("ends_at_local", "yyyy-MM-dd HH:mm"))
).cache()


# ---------- corrections ----------
def c1():
    with open(CORR, newline="") as f:
        raw = f.read()
    n_lines = raw.count("\n")
    n_py = sum(1 for _ in csv.reader(raw.splitlines(True))) - 1
    n = corr.count()
    say(
        f"physical lines incl. header={n_lines:,}; csv-module data rows={n_py:,}; Spark parsed rows={n:,}; expected 1,891"
    )
    say(f"header: {raw.splitlines()[0]}")
    say(
        f"malformed rows (_bad not null): {corr.where(F.col('_bad').isNotNull()).count()}"
    )
    out(
        corr.agg(
            *[
                cnt(F.col(c).isNull()).alias("null_" + c)
                for c in (
                    "order_id",
                    "line_no",
                    "correct_discount_ghs",
                    "reason",
                    "raised_on",
                )
            ]
        )
    )
    g = corr.groupBy(*KEY).agg(
        F.count("*").alias("n"),
        F.countDistinct("correct_discount_ghs").alias("nv"),
        F.countDistinct("raised_on").alias("nd"),
    )
    say(f"distinct keys={g.count():,}")
    out(
        g.where("n > 1").agg(
            F.count("*").alias("dup_keys"),
            F.sum(F.col("n") - 1).alias("extra_rows"),
            cnt(F.col("nv") > 1).alias("keys_with_conflicting_value"),
            cnt(F.col("nd") > 1).alias("keys_with_different_raised_on"),
        )
    )
    say("sample duplicate keys:")
    out(
        corr.join(g.where("n > 1").select(*KEY), KEY)
        .orderBy(*KEY, "raised_on")
        .drop("_bad"),
        12,
    )
    out(
        corr.groupBy("reason", "raised_on")
        .agg(
            F.count("*").alias("rows"),
            F.min("correct_discount_ghs").alias("min_v"),
            F.max("correct_discount_ghs").alias("max_v"),
            F.sum("correct_discount_ghs").alias("sum_v"),
        )
        .orderBy("raised_on"),
        20,
    )


def c2():
    say("unmatched corrections (left anti on order_id, line_no), by raised_on month:")
    un = corr.join(dedup, KEY, "left_anti")
    say(f"unmatched rows={un.count():,}")
    out(
        un.groupBy(F.date_format("raised_on", "yyyy-MM").alias("raised_month")).count(),
        20,
    )
    out(un.drop("_bad"), 10)
    say(
        f"unmatched on order_id alone={corr.join(dedup, 'order_id', 'left_anti').count():,}"
    )
    j = corr.join(dedup, KEY).withColumn(
        "gross", F.col("quantity") * F.col("unit_price_ghs")
    )
    say("matched corrections by order month, channel, status:")
    out(
        j.groupBy(
            F.date_format("order_ts", "yyyy-MM").alias("order_month"),
            "channel",
            "status",
        )
        .count()
        .orderBy("order_month", "channel", "status"),
        40,
    )
    say(
        "matched corrections by promo_code on the order line and by window of the promotion:"
    )
    out(
        j.groupBy("promo_code")
        .agg(
            F.count("*").alias("rows"),
            F.min("order_ts").alias("min_ts"),
            F.max("order_ts").alias("max_ts"),
        )
        .orderBy("promo_code"),
        20,
    )
    say("replacement or delta? exported discount vs correct_discount_ghs:")
    out(
        j.agg(
            F.count("*").alias("matched"),
            cnt(F.col("discount_ghs") == 0).alias("exported_discount_is_0"),
            cnt(F.col("discount_ghs") == F.col("correct_discount_ghs")).alias(
                "already_equal"
            ),
            cnt(F.col("correct_discount_ghs") > F.col("gross")).alias(
                "correct_gt_line_value"
            ),
        )
    )
    out(
        j.select(
            *KEY,
            "channel",
            "promo_code",
            "quantity",
            "unit_price_ghs",
            "gross",
            "discount_ghs",
            "correct_discount_ghs",
            F.round(100 * F.col("correct_discount_ghs") / F.col("gross"), 2).alias(
                "pct_of_gross"
            ),
            "order_ts",
        ).orderBy(*KEY),
        10,
    )
    say("correct_discount as % of line gross (rounded):")
    out(
        j.groupBy(
            "promo_code",
            F.round(100 * F.col("correct_discount_ghs") / F.col("gross"), 0).alias(
                "pct"
            ),
        )
        .count()
        .orderBy("promo_code", F.desc("count")),
        20,
    )


def c3():
    one = corr.dropDuplicates(KEY).select(*KEY, "correct_discount_ghs")
    base = dedup.join(one, KEY, "left_semi").select(*KEY, "discount_ghs")

    def dec(c):
        return c.cast("decimal(12,2)")

    def rep(d):
        return (
            d.join(one, KEY, "left")
            .withColumn(
                "discount_ghs", dec(F.coalesce("correct_discount_ghs", "discount_ghs"))
            )
            .drop("correct_discount_ghs")
        )

    def add(d):
        return (
            d.join(one, KEY, "left")
            .withColumn(
                "discount_ghs",
                dec(
                    F.col("discount_ghs") + F.coalesce("correct_discount_ghs", F.lit(0))
                ),
            )
            .drop("correct_discount_ghs")
        )

    say(
        "applied for real, one row per key: variant | lines | total discount_ghs | lines changed vs previous pass"
    )
    for nm, f in (("replace", rep), ("add", add)):
        prev = base
        say(
            f"{nm} pass 0 | {base.count():,} | {base.agg(F.sum('discount_ghs')).first()[0]:,} | -"
        )
        for i in (1, 2):
            cur = f(prev)
            ch = (
                cur.join(prev.withColumnRenamed("discount_ghs", "p"), KEY)
                .where("discount_ghs <> p")
                .count()
            )
            say(
                f"{nm} pass {i} | {cur.count():,} | {cur.agg(F.sum('discount_ghs')).first()[0]:,} | {ch:,}"
            )
            prev = cur
    say(
        f"plain join of all correction rows to deduped orders={corr.join(dedup, KEY).count():,} rows for {base.count():,} lines "
        "(repeated keys fan out, so dedupe corrections first)"
    )


# ---------- reference ----------
def p1():
    ids = products.select("product_id")
    say(
        f"products rows={products.count():,} distinct={ids.distinct().count():,} "
        f"null category={products.where(F.col('category').isNull()).count()}"
    )
    out(products.groupBy("category").count().orderBy("category"))
    o = orders.groupBy("product_id").agg(F.count("*").alias("rows"))
    un = o.where(F.col("product_id").isNotNull()).join(ids, "product_id", "left_anti")
    say(
        f"orders: distinct product_id={o.count():,}, unmatched ids={un.count()}, "
        f"null product_id rows={orders.where(F.col('product_id').isNull()).count()}"
    )
    out(un.orderBy(F.desc("rows")), 10)
    e = (
        ev.groupBy("layout", "product_id", "event_type")
        .agg(F.count("*").alias("rows"))
        .cache()
    )
    say("clickstream null product_id by layout and event_type:")
    out(
        e.where(F.col("product_id").isNull())
        .groupBy("layout", "event_type")
        .agg(F.sum("rows").alias("rows"))
        .orderBy("layout", "event_type"),
        20,
    )
    ue = (
        e.where(F.col("product_id").isNotNull())
        .join(ids, "product_id", "left_anti")
        .cache()
    )
    for lay in ("old", "new"):
        u = (
            ue.where(F.col("layout") == lay)
            .groupBy("product_id")
            .agg(F.sum("rows").alias("rows"))
        )
        say(
            f"clickstream {lay}: unmatched non-null ids={u.count()}, rows={u.agg(F.sum('rows')).first()[0]}"
        )
        out(u.orderBy(F.desc("rows")), 10)
    say("top products by event rows (skew):")
    tot = e.agg(F.sum("rows")).first()[0]
    out(
        e.groupBy("product_id")
        .agg(F.sum("rows").alias("rows"))
        .orderBy(F.desc("rows"))
        .withColumn("pct", F.round(100 * F.col("rows") / tot, 2)),
        5,
    )
    say("order lines dated before the product's launched_on:")
    out(
        orders.join(products, "product_id").agg(
            cnt(F.to_date("order_ts") < F.col("launched_on")).alias(
                "lines_before_launch"
            ),
            F.countDistinct(
                F.when(
                    F.to_date("order_ts") < F.col("launched_on"), F.col("product_id")
                )
            ).alias("products"),
        )
    )


def p2():
    say(
        f"rows={promos.count()}; distinct codes={promos.select('promo_code').distinct().count()}; unparsed timestamps="
        f"{promos.where('s is null or e is null').count()}; ends<=starts={promos.where('e <= s').count()}"
    )
    out(
        promos.groupBy(
            ((F.col("e").cast("long") - F.col("s").cast("long")) / 3600).alias("hours")
        ).count()
    )
    a, b = promos.alias("a"), promos.alias("b")
    for nm, c in (
        ("same category", F.col("a.category") == F.col("b.category")),
        ("ALL vs any", (F.col("a.category") == "ALL") | (F.col("b.category") == "ALL")),
    ):
        o = a.join(
            b,
            (F.col("a.promo_code") < F.col("b.promo_code"))
            & c
            & (F.col("a.s") < F.col("b.e"))
            & (F.col("b.s") < F.col("a.e")),
        )
        say(f"overlapping pairs, {nm}: {o.count()}")
    say("categories not in products:")
    out(
        promos.select("category")
        .distinct()
        .join(products.select("category").distinct(), "category", "left_anti")
    )
    say(
        "hero_product_id not in products: "
        f"{promos.join(products, promos.hero_product_id == products.product_id, 'left_anti').count()}; hero category differs: "
        f"{promos.join(products.select('product_id', F.col('category').alias('pc')), promos.hero_product_id == F.col('product_id')).where('pc <> category and category <> "ALL"').count()}"
    )
    w = promos.where(F.col("starts_at_local").rlike(r"(Z|[+-]\d\d:?\d\d)$"))
    say(
        f"promo times carrying an explicit UTC offset: {w.count()} (column names say local; no zone is stated)"
    )
    out(
        promos.select(
            *[
                F.from_utc_timestamp("s", z).cast("string").alias(z)
                for z in ("Africa/Accra", "Africa/Lagos", "Europe/London")
            ],
            F.col("starts_at_local"),
        ).orderBy("starts_at_local"),
        2,
    )
    say(
        f"promos within 3 days of a window edge: {promos.where((F.col('s') < F.lit('2024-10-04').cast('timestamp')) | (F.col('e') > F.lit('2026-09-28').cast('timestamp'))).count()}"
    )
    say("promo codes on orders that are not in the calendar:")
    out(
        orders.where("promo_code is not null")
        .join(promos, "promo_code", "left_anti")
        .groupBy("promo_code")
        .count()
    )


# ---------- reconciliation ----------
_dup = None


def dup_rows():
    global _dup
    if _dup is None:
        ids = new.groupBy("event_id").count().where("count > 1").select("event_id")
        _dup = new.join(F.broadcast(ids), "event_id", "left_semi").cache()
    return _dup


def r1():
    n_old, n_new = old.count(), new.count()
    raw = n_old + n_new
    gap = raw - GEN_EVENTS
    say(
        f"raw rows={raw:,} (old {n_old:,} + new {n_new:,}); quoted generator count={GEN_EVENTS:,}; gap={gap:,}"
    )
    hits = [
        p
        for p in glob.glob(f"{DATA}/**/*", recursive=True)
        if os.path.isfile(p) and not p.endswith((".parquet", ".csv"))
    ]
    say(
        f"log/manifest/truth files under {DATA}: {hits or 'none'} -> the quoted figure cannot be checked against its source"
    )
    d = dup_rows()
    n_d, n_ids = d.count(), d.select("event_id").distinct().count()
    data_cols = [c for c in d.columns if c != "ingest_date"]
    exact = n_d - d.dropDuplicates(data_cols).count()
    exact_f = n_d - d.dropDuplicates().count()
    r = ev.agg(
        cnt(F.col("event_id").isNull()).alias("nul"),
        cnt(F.col("event_ts") < WIN_LO).alias("bef"),
        cnt(F.col("event_ts") >= WIN_HI).alias("aft"),
        cnt(F.to_date("event_ts").isin("2025-07-12", "2025-07-13")).alias("gapd"),
    ).first()
    say("candidate | rows | pct_of_gap")
    for nm, v in (
        ("null event_id", r["nul"]),
        ("before window (old)", r["bef"]),
        ("after window (new)", r["aft"]),
        ("rows dated in migration gap 2025-07-12..13", r["gapd"]),
        ("extra rows on repeated event_id", n_d - n_ids),
        ("  of which identical in every data column", exact),
        ("  of which identical and in the same ingest folder", exact_f),
    ):
        say(f"{nm} | {v:,} | {100 * v / gap:.2f}")
    say(f"unexplained after duplicates={gap - (n_d - n_ids):,}")
    say("copies per repeated event_id:")
    out(d.groupBy("event_id").count().groupBy(F.col("count").alias("copies")).count())
    say("repeated rows by event date and ingest_date:")
    out(
        d.groupBy(F.to_date("event_ts").alias("event_date"), "ingest_date")
        .agg(F.count("*").alias("rows"), F.countDistinct("event_id").alias("ids"))
        .orderBy("event_date", "ingest_date"),
        40,
    )
    say("repeated rows by event_type:")
    out(
        d.groupBy("event_type")
        .agg(
            F.count("*").alias("rows"),
            (F.count("*") - F.countDistinct("event_id")).alias("extra"),
        )
        .orderBy("event_type")
    )


def r2():
    def inwin(c):
        return (F.col(c) >= WIN_LO) & (F.col(c) < WIN_HI)

    pid = F.broadcast(products.select("product_id"))
    rows = []

    def stages(nm, counts):
        prev = None
        for st, n in counts:
            rows.append(
                [
                    f"{nm}: {st}",
                    n,
                    0 if prev is None else n - prev,
                    "reasons: see work/out/reconciliation.csv",
                ]
            )
            prev = n

    o1 = orders.where(inwin("order_ts"))
    o2 = dedup.where(inwin("order_ts"))
    ok = (
        F.col("order_id").isNotNull()
        & F.col("line_no").isNotNull()
        & (F.col("quantity") > 0)
        & (F.col("unit_price_ghs") >= 0)
        & (F.col("discount_ghs") >= 0)
        & F.col("status").isin("delivered", "pending", "cancelled", "returned")
    )
    n_val = o2.where(ok).join(pid, "product_id", "left_semi").count()
    stages(
        "orders",
        [
            ("raw", orders.count()),
            ("in-window", o1.count()),
            ("deduped (order_id, line_no)", o2.count()),
            ("valid", n_val),
            ("curated", n_val),
        ],
    )
    c2_ = corr.dropDuplicates(KEY)
    c3_ = c2_.where(F.col("correct_discount_ghs") >= 0).join(dedup, KEY, "left_semi")
    c_in = corr.where((F.col("raised_on") >= WIN_LO) & (F.col("raised_on") < WIN_HI))
    stages(
        "corrections",
        [
            ("raw", corr.count()),
            ("in-window (raised_on)", c_in.count()),
            ("deduped (order_id, line_no)", c2_.count()),
            ("valid (matches an order line)", c3_.count()),
            ("curated", c3_.count()),
        ],
    )
    for nm, df in (("clickstream old", old), ("clickstream new", new)):
        w = df.where(inwin("event_ts"))
        dd = w.dropDuplicates(["event_id"])
        bad_pid = (
            dd.where(F.col("product_id").isNotNull())
            .join(pid, "product_id", "left_anti")
            .count()
        )
        n_dd = dd.count()
        bad = dd.where(
            F.col("event_id").isNull()
            | ~F.col("event_type").isin(KNOWN_TYPES)
            | F.col("event_ts").isNull()
        ).count()
        stages(
            nm,
            [
                ("raw", df.count()),
                ("in-window", w.count()),
                ("deduped (event_id)", n_dd),
                ("valid", n_dd - bad_pid - bad),
                ("curated", n_dd - bad_pid - bad),
            ],
        )
    with open(f"{OUT}/reconciliation_draft.csv", "w", newline="") as f:
        csv.writer(f).writerows([["Stage", "Rows", "Delta", "Reason"]] + rows)
    say("Stage | Rows | Delta | Reason")
    for r in rows:
        say(f"{r[0]} | {r[1]:,} | {r[2]:,} | {r[3]}")


# ---------- extra leads ----------
def paired():
    e = (
        ev.where("order_id is not null")
        .groupBy("order_id")
        .agg(F.min("event_ts").alias("ets"), F.first("layout").alias("layout"))
    )
    o = dedup.groupBy("order_id").agg(
        F.min("order_ts").alias("ots"),
        F.first("city").alias("city"),
        F.first("channel").alias("channel"),
    )
    return (
        o.join(e, "order_id")
        .withColumn("sec", F.col("ots").cast("long") - F.col("ets").cast("long"))
        .cache()
    )


def x1():
    p = paired()
    h = F.round(F.col("sec") / 3600).cast("int").alias("h")
    say("order_ts minus purchase event_ts, hours, by order month:")
    out(
        p.groupBy(F.date_format("ets", "yyyy-MM").alias("m"), h)
        .agg(
            F.count("*").alias("orders"),
            F.min("sec").alias("min_s"),
            F.max("sec").alias("max_s"),
        )
        .orderBy("m", "h"),
        80,
    )
    say("by city, orders shifted by about 1 hour:")
    out(
        p.groupBy("city")
        .agg(F.count("*").alias("orders"), cnt(F.col("sec") > 1800).alias("shifted"))
        .orderBy("city"),
        20,
    )
    say("by channel:")
    out(
        p.groupBy("channel")
        .agg(F.count("*").alias("orders"), cnt(F.col("sec") > 1800).alias("shifted"))
        .orderBy("channel")
    )
    s = (
        p.where("sec > 1800")
        .agg(
            F.min("ets").alias("first_shifted_event_ts"),
            F.max("ets").alias("last_shifted_event_ts"),
            F.count("*").alias("orders"),
        )
        .first()
    )
    say(f"shifted range by event_ts: {s}")
    say(
        f"order lines on shifted orders: {dedup.join(p.where('sec > 1800'), 'order_id', 'left_semi').count():,}"
    )
    say("orders inside that range by channel (is every app order shifted?):")
    out(
        p.where((F.col("ets") >= s[0]) & (F.col("ets") <= s[1]))
        .groupBy("channel")
        .agg(
            F.count("*").alias("orders"),
            cnt(F.col("sec") > 1800).alias("shifted"),
            cnt(F.col("sec") <= 1800).alias("unshifted"),
        )
        .orderBy("channel")
    )
    say(
        f"shifted orders whose order_ts falls in a different calendar month from the event: {p.where('sec > 1800').where(F.date_format('ots', 'yyyy-MM') != F.date_format('ets', 'yyyy-MM')).count():,}"
    )
    say(
        "which clock fits the calendar? promo-coded lines, share inside their own promo window:"
    )
    pc = dedup.join(
        F.broadcast(promos.select("promo_code", "s", "e")), "promo_code"
    ).join(p.select("order_id", "ets", "sec"), "order_id")
    out(
        pc.groupBy((F.col("sec") > 1800).alias("shifted")).agg(
            F.count("*").alias("promo_lines"),
            cnt(
                (F.col("order_ts") >= F.col("s")) & (F.col("order_ts") < F.col("e"))
            ).alias("order_ts_in_window"),
            cnt((F.col("ets") >= F.col("s")) & (F.col("ets") < F.col("e"))).alias(
                "event_ts_in_window"
            ),
        )
    )


def x2():
    pl = dedup.join(
        F.broadcast(promos.select("promo_code", "discount_pct")), "promo_code"
    ).withColumn("gross", F.col("quantity") * F.col("unit_price_ghs"))
    say("promo-coded lines with discount 0, by order month and channel:")
    out(
        pl.where("discount_ghs = 0")
        .groupBy(F.date_format("order_ts", "yyyy-MM").alias("m"), "channel")
        .agg(
            F.count("*").alias("lines"),
            F.min("order_ts").alias("min_ts"),
            F.max("order_ts").alias("max_ts"),
        )
        .orderBy("m", "channel"),
        40,
    )
    say(
        "recorded discount as % of line gross minus promised discount_pct, non-zero discounts:"
    )
    out(
        pl.where("discount_ghs > 0")
        .groupBy(
            F.round(
                100 * F.col("discount_ghs") / F.col("gross") - F.col("discount_pct"), 0
            ).alias("diff_pct")
        )
        .count()
        .orderBy(F.desc("count")),
        8,
    )
    z = pl.where("discount_ghs = 0 and gross > 0")
    say(
        f"zero-discount promo lines={z.count():,}; covered by a correction={z.join(corr, KEY, 'left_semi').count():,}; "
        f"NOT covered={z.join(corr, KEY, 'left_anti').count():,}; corrections on other lines={corr.join(z, KEY, 'left_anti').count():,}"
    )
    out(
        z.join(corr, KEY, "left_anti")
        .groupBy(
            "channel", F.date_format("order_ts", "yyyy-MM").alias("m"), "promo_code"
        )
        .count()
        .orderBy("m"),
        20,
    )
    say("discount > 0 with no promo_code, and FREEGIFT discounts:")
    out(
        dedup.where("discount_ghs > 0")
        .groupBy(F.coalesce("promo_code", F.lit("none")).isin("none").alias("no_code"))
        .count()
    )


def x3():
    say("order quantity distribution:")
    out(
        dedup.groupBy(
            F.when(F.col("quantity") <= 5, F.col("quantity").cast("string"))
            .when(F.col("quantity") < 20, "6-19")
            .when(F.col("quantity") < 50, "20-49")
            .otherwise("50+")
            .alias("qty")
        )
        .agg(
            F.count("*").alias("lines"),
            F.round(
                F.sum(
                    F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs")
                ),
                2,
            ).alias("revenue"),
        )
        .orderBy("qty"),
        20,
    )
    b = dedup.where("quantity >= 50")
    out(
        b.agg(
            F.count("*").alias("lines"),
            F.countDistinct("customer_id").alias("customers"),
            F.countDistinct("order_id").alias("orders"),
            cnt(F.col("promo_code").isNotNull()).alias("with_promo_code"),
            F.max("discount_ghs").alias("max_discount"),
        )
    )
    say("who places the 50+ lines (customer_id normalised: strip C and leading zeros):")
    out(
        b.groupBy(cid("customer_id").alias("cust"))
        .agg(
            F.count("*").alias("lines"),
            F.countDistinct("order_id").alias("orders"),
            F.countDistinct("product_id").alias("products"),
            F.countDistinct("channel").alias("channels"),
            F.min("order_ts").alias("first"),
            F.max("order_ts").alias("last"),
            F.sum(
                F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs")
            ).alias("revenue"),
        )
        .orderBy(F.desc("revenue"))
    )
    ids = b.select(cid("customer_id").alias("cust")).distinct()
    al = dedup.withColumn("cust", cid("customer_id")).join(F.broadcast(ids), "cust")
    say(
        "all lines of those customers: "
        + str(
            al.agg(
                F.count("*").alias("lines"),
                F.min("quantity").alias("min_qty"),
                F.expr("percentile_approx(quantity, 0.5)").alias("p50_qty"),
            ).first()
        )
    )
    say(
        "order_id sequence: "
        + str(
            dedup.select(F.substring("order_id", 4, 20).cast("long").alias("n"))
            .agg(
                F.min("n").alias("lo"),
                F.max("n").alias("hi"),
                F.countDistinct("n").alias("distinct"),
                (F.max("n") - F.min("n") + 1 - F.countDistinct("n")).alias(
                    "missing_in_sequence"
                ),
            )
            .first()
        )
    )
    say("busiest signed-in customers by events, per layout:")
    for lay, d in (("old", old), ("new", new)):
        g = (
            d.where("customer_id is not null and customer_id <> 0")
            .groupBy("customer_id")
            .count()
        )
        say(
            f"{lay}: "
            + ", ".join(
                f"{r[0]}={r[1]:,}"
                for r in g.orderBy(F.desc("count")).limit(5).collect()
            )
        )
        q = (
            d.groupBy("session_id")
            .count()
            .agg(
                F.max("count").alias("mx"),
                F.expr("percentile_approx(count, array(0.5,0.99,0.9999))").alias("q"),
            )
            .first()
        )
        say(f"{lay}: events per session p50/p99/p99.99={q['q']} max={q['mx']}")


def x4():
    say("old layout: folder month differs from event month:")
    out(
        old.agg(
            F.count("*").alias("rows"),
            cnt(
                (F.year("event_ts") != F.col("year"))
                | (F.month("event_ts") != F.col("month"))
            ).alias("folder_month_wrong"),
        )
    )
    say("new layout: ingest_date minus event date (days):")
    lag = F.datediff("ingest_date", F.to_date("event_ts"))
    out(new.groupBy(lag.alias("lag_days")).count().orderBy("lag_days"), 20)
    say(
        f"new layout: ingest month differs from event month: {new.where(F.date_format('ingest_date', 'yyyy-MM') != F.date_format('event_ts', 'yyyy-MM')).count():,}"
    )
    say(
        "purchase event price vs order line unit price (order_id, product_id), by layout:"
    )
    e = (
        ev.where("order_id is not null")
        .dropDuplicates(["event_id"])
        .select("order_id", "product_id", "price_ghs", "layout")
    )
    one = dedup.groupBy("order_id", "product_id").agg(
        F.min("unit_price_ghs").alias("lo"), F.max("unit_price_ghs").alias("hi")
    )
    j = e.join(one, ["order_id", "product_id"], "left")
    out(
        j.groupBy("layout").agg(
            F.count("*").alias("events"),
            cnt(F.col("lo").isNull()).alias("no_line"),
            cnt(
                (F.abs(F.col("price_ghs") - F.col("lo")) < 0.006)
                | (F.abs(F.col("price_ghs") - F.col("hi")) < 0.006)
            ).alias("price_matches"),
        )
    )
    say(
        "mismatching purchase events: is the line promo-coded, and does event price = unit price less discount_pct?"
    )
    pl = (
        dedup.join(
            F.broadcast(promos.select("promo_code", "discount_pct")),
            "promo_code",
            "left",
        )
        .groupBy("order_id", "product_id")
        .agg(F.max("discount_pct").alias("pct"), F.max("unit_price_ghs").alias("up"))
    )
    m = j.where(
        (F.abs(F.col("price_ghs") - F.col("lo")) >= 0.006)
        & (F.abs(F.col("price_ghs") - F.col("hi")) >= 0.006)
    ).join(pl, ["order_id", "product_id"])
    out(
        m.groupBy("layout", F.col("pct").isNotNull().alias("promo_line"))
        .agg(
            F.count("*").alias("events"),
            cnt(
                F.abs(F.col("price_ghs") - F.col("up") * (1 - F.col("pct") / 100))
                < 0.02
            ).alias("equals_discounted_price"),
            F.round(F.min(F.col("price_ghs") / F.col("up")), 3).alias("min_ratio"),
            F.round(F.max(F.col("price_ghs") / F.col("up")), 3).alias("max_ratio"),
        )
        .orderBy("layout", "promo_line")
    )
    out(
        m.select(
            "layout", "order_id", "product_id", "price_ghs", "lo", "hi", "pct"
        ).orderBy("order_id"),
        6,
    )
    say("device vocabulary by layout:")
    out(ev.groupBy("layout", "device").count().orderBy("layout", "device"), 20)


def x5():
    """Effect on the analyst report, summed over the 74 promotions. Same window and category rule as her script."""
    cat = F.broadcast(products.select("product_id", F.col("category").alias("pc")))
    pr = F.broadcast(
        promos.select("promo_code", "category", "s", "e").withColumnRenamed(
            "promo_code", "pcode"
        )
    )

    def hit(ts):
        return (
            (F.col(ts) >= F.col("s"))
            & (F.col(ts) < F.col("e"))
            & ((F.col("category") == "ALL") | (F.col("category") == F.col("pc")))
        )

    e = ev.join(cat, "product_id", "left").join(pr, hit("event_ts")).cache()
    say(
        "events inside promo windows, by layout: what the report counts vs what is there"
    )
    out(
        e.groupBy("layout").agg(
            F.count("*").alias("events"),
            cnt(F.col("event_type") == "page_view").alias("views_reported"),
            cnt(F.col("event_type").isin("page_view", "view")).alias("views_present"),
            cnt(F.col("event_type") == "cart_add").alias("carts_reported"),
            cnt(F.col("event_type").isin("cart_add", "add_to_cart")).alias(
                "carts_present"
            ),
            cnt(F.col("event_type") == "purchase").alias("purchases_reported"),
            F.countDistinct(
                F.when(F.col("event_type") == "purchase", F.col("event_id"))
            ).alias("purchases_distinct"),
            F.countDistinct("pcode").alias("promos_with_events"),
        )
    )
    say("promos where duplicate events fall inside the window:")
    out(
        e.groupBy("pcode")
        .agg(
            (F.count("*") - F.countDistinct("event_id")).alias("extra_events"),
            (
                cnt(F.col("event_type") == "purchase")
                - F.countDistinct(
                    F.when(F.col("event_type") == "purchase", F.col("event_id"))
                )
            ).alias("extra_purchases"),
        )
        .where("extra_events > 0")
        .orderBy("pcode"),
        10,
    )
    sh = (
        paired()
        .where("sec > 1800")
        .select("order_id")
        .withColumn("shifted", F.lit(True))
    )
    rev = F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs")

    def rpt(nm, o):
        r = (
            o.where("status <> 'cancelled'")
            .join(cat, "product_id", "left")
            .join(pr, hit("order_ts"))
            .agg(
                F.count("*").alias("lines"),
                F.countDistinct("pcode", "order_id").alias("orders"),
                F.sum(rev).alias("rev"),
            )
            .first()
        )
        say(f"{nm} | {r['lines']:,} | {r['orders']:,} | {r['rev']:,}")

    say("cumulative effect on the order side: step | lines | orders | revenue_ghs")
    rpt("as reported (raw)", orders)
    rpt("+ latest export per line", dedup)
    fx = dedup.join(sh, "order_id", "left").withColumn(
        "order_ts",
        F.when(
            F.col("shifted"), F.col("order_ts") - F.expr("INTERVAL 1 HOUR")
        ).otherwise(F.col("order_ts")),
    )
    rpt("+ 1 h shift removed", fx)
    c = corr.dropDuplicates(KEY).select(*KEY, "correct_discount_ghs")
    fc = fx.join(c, KEY, "left").withColumn(
        "discount_ghs", F.coalesce("correct_discount_ghs", "discount_ghs")
    )
    rpt("+ corrections replace discount", fc)
    rpt("+ returned excluded (what-if)", fc.where("status <> 'returned'"))
    rpt(
        "+ pending excluded too (what-if)",
        fc.where("status not in ('returned', 'pending')"),
    )
    bulk = (
        dedup.where("quantity >= 50")
        .select(cid("customer_id").alias("cust"))
        .distinct()
    )
    rpt(
        "corrected, bulk customers excluded (what-if)",
        fc.withColumn("cust", cid("customer_id")).join(
            F.broadcast(bulk), "cust", "left_anti"
        ),
    )


def x6():
    """Purchase events priced below the order line although the line carries no promo code."""
    e = (
        ev.where("event_type = 'purchase'")
        .dropDuplicates(["event_id"])
        .select("event_id", "order_id", "product_id", "price_ghs", "event_ts", "layout")
    )
    g = dedup.groupBy("order_id", "product_id").agg(
        F.max("promo_code").alias("code"),
        F.max("unit_price_ghs").alias("up"),
        F.sum("discount_ghs").alias("disc"),
        F.max("quantity").alias("qty"),
        F.first(cid("customer_id")).alias("cust"),
        F.first("channel").alias("channel"),
    )
    m = (
        e.join(g, ["order_id", "product_id"])
        .where((F.col("price_ghs") < F.col("up") - 0.006) & F.col("code").isNull())
        .cache()
    )
    cat = F.broadcast(products.select("product_id", F.col("category").alias("pc")))
    pr = F.broadcast(
        promos.select(
            F.col("promo_code").alias("pcode"), "category", "discount_pct", "s", "e"
        )
    )
    w = m.join(cat, "product_id").join(
        pr,
        (F.col("event_ts") >= F.col("s"))
        & (F.col("event_ts") < F.col("e"))
        & ((F.col("category") == "ALL") | (F.col("category") == F.col("pc"))),
        "left",
    )
    out(
        w.groupBy(
            "layout", F.col("pcode").isNotNull().alias("event_in_promo_window")
        ).agg(
            F.count("*").alias("events"),
            F.countDistinct("cust").alias("customers"),
            cnt(F.col("disc") > 0).alias("line_has_discount"),
            cnt(
                F.abs(
                    F.col("price_ghs") - F.col("up") * (1 - F.col("discount_pct") / 100)
                )
                < 0.02
            ).alias("price_fits_promo_pct"),
        )
    )
    out(w.groupBy("channel", "pcode").count().orderBy(F.desc("count")), 8)
    out(
        w.groupBy(
            (F.col("cust") == 100001).alias("bulk_customer"),
            (F.col("qty") >= 50).alias("qty_50_plus"),
        ).count()
    )
    out(
        w.groupBy(F.round(F.col("price_ghs") / F.col("up"), 2).alias("price_ratio"))
        .count()
        .orderBy(F.desc("count")),
        8,
    )


TESTS = (
    ("C1 corrections parse, keys, nulls", c1),
    ("C2 corrections vs orders, replacement or delta", c2),
    ("C3 corrections applied twice", c3),
    ("P1 product ids vs products.parquet", p1),
    ("P2 promotions calendar", p2),
    ("R1 clickstream row gap 429,495", r1),
    ("R2 reconciliation draft", r2),
    ("X1 order_ts vs purchase event_ts clock offset", x1),
    ("X2 promo discount recorded or missing", x2),
    ("X3 outliers: bulk orders, heavy customers, sessions", x3),
    ("X4 folder vs event date, price unit, device", x4),
    ("X5 exposure inside promo windows (report logic)", x5),
    ("X6 discounted event price, no promo code on the line", x6),
)
want = set(sys.argv[1:])
for name, fn in TESTS:
    if not want or name.split()[0] in want:
        run(name, fn)
print("   summary: " + "; ".join(f"{n.split()[0]}={s} {t:.0f}s" for n, s, t in RESULTS))

"""read_tests7.py - Lab 05A stage 2 addendum, D1 to D9. READ-ONLY on raw data.
Run: docker compose exec -T spark spark-submit /home/jovyan/work/diagnosis/read_tests7.py [D1 D3 ...]
[OK] means the test ran, not that the result is good. Each test is independent.
Writes one derived file: out/d3_report_impact.csv (test D3).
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
TAG = (
    "" if DATA.endswith("/history") else "_" + os.path.basename(DATA)
)  # test copies never overwrite the history files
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
    SparkSession.builder.appName("read_tests7")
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


# App orders carry order_ts 1 h late in these exports (proved against purchase events in X1, re-checked in D5).
SHIFT_FIRST, SHIFT_LAST = "2025-04-02", "2026-05-02"
orders = orders.withColumn("exp", F.to_date("exported_at").cast("string"))
dedup = dedup.withColumn("exp", F.to_date("exported_at").cast("string"))
shifted = (F.col("channel") == "app") & F.col("exp").between(SHIFT_FIRST, SHIFT_LAST)
fixed_ts = F.when(shifted, F.col("order_ts") - F.expr("INTERVAL 1 HOUR")).otherwise(
    F.col("order_ts")
)


def ym(c):
    return F.date_format(c, "yyyy-MM")


REEXPORT = {"2026-01-05": "2025-11"}


# ---------- D1 ----------
def d1():
    n2 = new.withColumn(
        "file", F.element_at(F.split(F.col("_metadata.file_path"), "/clickstream/"), -1)
    )
    ids = new.groupBy("event_id").count().where("count > 1").select("event_id")
    d = n2.join(F.broadcast(ids), "event_id", "left_semi")
    data = [c for c in new.columns if c != "ingest_date"]
    d = (
        d.withColumn(
            "h", F.sha2(F.to_json(F.struct(*data), {"ignoreNullFields": "false"}), 256)
        ).withColumn(
            "rn",
            F.row_number().over(
                Window.partitionBy("event_id").orderBy("ingest_date", "file")
            ),
        )
    ).cache()
    g = d.groupBy("event_id").agg(
        F.count("*").alias("copies"),
        F.countDistinct("h").alias("hashes"),
        F.countDistinct("ingest_date").alias("folders"),
        F.countDistinct("file").alias("files"),
        F.min("ingest_date").alias("first_ingest"),
        F.max("ingest_date").alias("last_ingest"),
        F.min("event_ts").alias("ts"),
        F.first("event_type").alias("event_type"),
    )
    say(
        "copies | distinct hashes (all columns but ingest_date) | distinct folders -> event_ids"
    )
    out(g.groupBy("copies", "hashes", "folders").count())
    say("ingest_date pair (first copy, second copy):")
    out(
        g.groupBy("first_ingest", "last_ingest")
        .count()
        .orderBy("first_ingest", "last_ingest"),
        40,
    )
    say("by event month:")
    out(g.groupBy(ym("ts").alias("month")).count())
    say("by event day, with the span of event_ts:")
    out(
        g.groupBy(F.to_date("ts").alias("day"))
        .agg(
            F.count("*").alias("ids"),
            F.min("ts").alias("first"),
            F.max("ts").alias("last"),
        )
        .orderBy("day")
    )
    say("by event_type:")
    out(g.groupBy("event_type").count().orderBy("event_type"))
    say("where the second copy sits: folder | file-name pattern | files | rows")
    sec = d.where("rn = 2")
    pat = F.regexp_replace(F.element_at(F.split("file", "/"), -1), "[0-9]+", "N").alias(
        "pattern"
    )
    out(
        sec.groupBy("ingest_date", pat).agg(
            F.countDistinct("file").alias("files"), F.count("*").alias("rows")
        )
    )
    f16 = n2.where(F.col("ingest_date") == F.lit("2026-02-16").cast("date"))
    a = (
        f16.groupBy("file")
        .agg(F.count("*").alias("rows"))
        .join(sec.groupBy("file").agg(F.count("*").alias("second")), "file", "left")
        .fillna(0)
    )
    say("folder 2026-02-16, files grouped by how much of each is a second copy:")
    out(
        a.groupBy(
            pat,
            F.when(F.col("second") == 0, "none")
            .when(F.col("second") == F.col("rows"), "all")
            .otherwise("some")
            .alias("second_copies"),
        ).agg(
            F.count("*").alias("files"),
            F.sum("rows").alias("rows"),
            F.sum("second").alias("second_rows"),
            F.min("file").alias("first_file"),
            F.max("file").alias("last_file"),
        )
    )
    lo, hi = sec.agg(F.min("event_ts"), F.max("event_ts")).first()
    span = new.where((F.col("event_ts") >= lo) & (F.col("event_ts") <= hi))
    once = span.join(F.broadcast(ids), "event_id", "left_anti")
    say(f"events in {lo} .. {hi} delivered only once: {once.count():,}")


# ---------- D2 ----------
def d2():
    a = orders.where("exp = '2025-12-02'").select(
        *KEY,
        F.col("status").alias("old_status"),
        "channel",
        "promo_code",
        (F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs")).alias(
            "rev"
        ),
    )
    b = orders.where("exp = '2026-01-05'").select(
        *KEY, F.col("status").alias("new_status")
    )
    j = a.join(b, KEY).cache()
    out(
        j.groupBy("old_status", "new_status")
        .agg(F.count("*").alias("lines"), F.sum("rev").alias("net_value_ghs"))
        .orderBy("old_status", "new_status"),
        20,
    )
    ch = j.where("old_status <> new_status")
    back = ch.where(
        "old_status in ('delivered','returned','cancelled') and new_status = 'pending' or old_status in ('returned','cancelled')"
    )
    say(
        f"changed={ch.count():,}; backward (final state -> pending, or out of returned/cancelled)={back.count():,}"
    )
    mixed = j.groupBy("order_id").agg(
        F.countDistinct("old_status").alias("o"),
        F.countDistinct("new_status").alias("n"),
    )
    say(
        f"orders whose lines disagree on status: first export={mixed.where('o > 1').count():,}, re-export={mixed.where('n > 1').count():,}"
    )
    say(
        f"shared keys also in the corrections file: {j.join(corr, KEY, 'left_semi').count():,}"
    )
    say("pending share by export (is pending only recent orders?):")
    out(
        orders.groupBy("exp")
        .agg(
            F.count("*").alias("lines"),
            cnt(F.col("status") == "pending").alias("pending"),
            F.round(100 * cnt(F.col("status") == "pending") / F.count("*"), 2).alias(
                "pending_pct"
            ),
        )
        .orderBy("exp"),
        30,
    )


# ---------- D3 ----------
def d3():
    cat = F.broadcast(products.select("product_id", F.col("category").alias("pc")))
    pr = F.broadcast(
        promos.select(F.col("promo_code").alias("pcode"), "category", "s", "e")
    )

    def inw(ts):
        return (ts >= F.col("s")) & (ts < F.col("e"))

    okc = (F.col("category") == "ALL") | (F.col("category") == F.col("pc"))
    e = (
        ev.where(
            F.col("event_type").isin(
                "page_view", "view", "cart_add", "add_to_cart", "purchase"
            )
        )
        .join(cat, "product_id", "left")
        .join(pr, inw(F.col("event_ts")) & okc)
        .withColumn("gift", F.coalesce(F.col("price_ghs") == 0, F.lit(False)))
        .withColumn(
            "rn",
            F.row_number().over(
                Window.partitionBy("pcode", "event_id").orderBy("layout")
            ),
        )
    )
    ocorr = corr.dropDuplicates(KEY).select(*KEY, "correct_discount_ghs")
    o = (
        orders.withColumn(
            "rn",
            F.row_number().over(
                Window.partitionBy(*KEY).orderBy(F.desc("exported_at"))
            ),
        )
        .join(ocorr, KEY, "left")
        .withColumn("ts2", fixed_ts)
        .where("status <> 'cancelled'")
        .join(cat, "product_id", "left")
        .join(pr, (inw(F.col("order_ts")) | inw(F.col("ts2"))) & okc)
        .withColumn("gift", F.coalesce(F.col("promo_code") == "FREEGIFT", F.lit(False)))
    )
    V = {
        "raw": "",
        "a_orders_dedup": "a",
        "b_events_dedup": "b",
        "c_vocab": "c",
        "d_no_gifts": "d",
        "e_clock": "e",
        "f_corrections": "f",
        "all_fixed_abcd": "abcd",
        "all_fixed_abcdef": "abcdef",
    }
    ea, oa = [], []
    for v, on in V.items():
        c = F.lit(True)
        if "b" in on:
            c = c & (F.col("rn") == 1)
        if "d" in on:
            c = c & ~F.col("gift")
        vw = ["page_view", "view"] if "c" in on else ["page_view"]
        ct = ["cart_add", "add_to_cart"] if "c" in on else ["cart_add"]
        ea += [
            cnt(c & F.col("event_type").isin(vw)).alias(f"{v}__views"),
            cnt(c & F.col("event_type").isin(ct)).alias(f"{v}__cart_adds"),
            cnt(c & (F.col("event_type") == "purchase")).alias(f"{v}__purchases"),
        ]
        c = inw(F.col("ts2")) if "e" in on else inw(F.col("order_ts"))
        if "a" in on:
            c = c & (F.col("rn") == 1)
        if "d" in on:
            c = c & ~F.col("gift")
        disc = (
            F.coalesce("correct_discount_ghs", "discount_ghs")
            if "f" in on
            else F.col("discount_ghs")
        )
        oa += [
            F.countDistinct(F.when(c, F.col("order_id"))).alias(f"{v}__orders"),
            F.sum(F.when(c, F.col("quantity") * F.col("unit_price_ghs") - disc)).alias(
                f"{v}__revenue_ghs"
            ),
        ]
    er = {r["pcode"]: r.asDict() for r in e.groupBy("pcode").agg(*ea).collect()}
    orr = {r["pcode"]: r.asDict() for r in o.groupBy("pcode").agg(*oa).collect()}
    M = ["views", "cart_adds", "purchases", "orders", "revenue_ghs", "view_to_buy"]
    rows, tot = [], {}
    for p in promos.orderBy("s").collect():
        code = p["promo_code"]
        src = {**er.get(code, {}), **orr.get(code, {})}
        day = p["starts_at_local"][:10]
        flag = (
            "NOV25"
            if day[:7] == "2025-11"
            else "FEB26"
            if day[:7] == "2026-02"
            else "GAP"
            if day in ("2025-07-12", "2025-07-13")
            else ""
        )
        r = {
            "promo_code": code,
            "category": p["category"],
            "starts_at": p["starts_at_local"],
            "flag": flag,
        }
        for v in V:
            for m in M[:5]:
                r[f"{v}__{m}"] = (
                    float(src.get(f"{v}__{m}") or 0)
                    if m == "revenue_ghs"
                    else int(src.get(f"{v}__{m}") or 0)
                )
            r[f"{v}__view_to_buy"] = (
                round(r[f"{v}__purchases"] / r[f"{v}__views"], 4)
                if r[f"{v}__views"]
                else None
            )
            for m in M[:5]:
                tot[(v, m)] = tot.get((v, m), 0) + r[f"{v}__{m}"]
            if v != "raw":
                for m in M:
                    x, y = r[f"{v}__{m}"], r[f"raw__{m}"]
                    r[f"{v}__d_{m}"] = (
                        None if x is None or y is None else round(x - y, 4)
                    )
        rows.append(r)
    with open(f"{OUT}/d3_report_impact{TAG}.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    say(
        f"promos={len(rows)}; full table in out/d3_report_impact{TAG}.csv; a-d as in the brief, e = app clock -1 h, f = Finance corrections"
    )
    say(
        "totals over 74 promos: variant | views | cart_adds | purchases | orders | revenue_ghs | promos with any change | sum of absolute revenue changes"
    )
    for v in V:
        ch = sum(any(r[f"{v}__{m}"] != r[f"raw__{m}"] for m in M) for r in rows)
        ab = sum(abs(r[f"{v}__revenue_ghs"] - r["raw__revenue_ghs"]) for r in rows)
        say(
            f"{v} | "
            + " | ".join(
                f"{tot[(v, m)]:,.2f}" if m == "revenue_ghs" else f"{tot[(v, m)]:,}"
                for m in M[:5]
            )
            + f" | {ch} | {ab:,.2f}"
        )
    say(
        "flagged promos: "
        + (
            ", ".join(f"{r['promo_code']}({r['flag']})" for r in rows if r["flag"])
            or "none"
        )
        + "; none flagged GAP means no promo window touches 2025-07-12..13"
    )
    say(
        "per promo: code | start | flag | views raw>abcd | carts raw>abcd | purchases raw>abcd | orders raw>abcd>abcdef | revenue raw>abcd>abcdef | view_to_buy raw>abcd"
    )
    for r in rows:

        def g(v, m):
            return r[f"{v}__{m}"]

        say(
            f"{r['promo_code']} | {r['starts_at']} | {r['flag'] or '-'} | "
            + " | ".join(f"{g('raw', m):,}>{g('all_fixed_abcd', m):,}" for m in M[:3])
            + f" | {g('raw', 'orders'):,}>{g('all_fixed_abcd', 'orders'):,}>{g('all_fixed_abcdef', 'orders'):,}"
            + f" | {g('raw', 'revenue_ghs'):,.2f}>{g('all_fixed_abcd', 'revenue_ghs'):,.2f}>{g('all_fixed_abcdef', 'revenue_ghs'):,.2f}"
            + f" | {g('raw', 'view_to_buy')}>{g('all_fixed_abcd', 'view_to_buy')}"
        )
    for v in list(V)[1:7]:
        top = sorted(rows, key=lambda r: -abs(r[f"{v}__d_revenue_ghs"]))[:4]
        say(
            f"largest revenue change, {v}: "
            + ", ".join(
                f"{r['promo_code']} {r[f'{v}__d_revenue_ghs']:+,.2f}"
                for r in top
                if r[f"{v}__d_revenue_ghs"]
            )
        )


# ---------- D4 ----------
def d4():
    era = (
        F.when(F.col("exp") <= V1_LAST_EXPORT, "1_int64")
        .otherwise("2_string")
        .alias("era")
    )
    bkt = (
        F.when(F.col("quantity") == 1, "1")
        .when(F.col("quantity") <= 5, "2-5")
        .when(F.col("quantity") < 50, "6-49")
        .otherwise("50+")
    ).alias("qty")
    j = dedup.join(
        F.broadcast(promos.select("promo_code", "discount_pct")), "promo_code"
    ).where("discount_ghs > 0")
    pct = F.col("discount_pct") / 100
    gross = F.col("quantity") * F.col("unit_price_ghs")
    say(
        "fits_line: |discount - pct*price*qty| <= 0.01; fits_unit: |discount - pct*price| <= 0.01"
    )
    out(
        j.groupBy(era, bkt)
        .agg(
            F.count("*").alias("lines"),
            cnt(F.abs(F.col("discount_ghs") - pct * gross) <= 0.0101).alias(
                "fits_line"
            ),
            cnt(
                F.abs(F.col("discount_ghs") - pct * F.col("unit_price_ghs")) <= 0.0101
            ).alias("fits_unit"),
            F.round(F.avg(F.col("discount_ghs") / gross), 4).alias(
                "avg_disc_over_line"
            ),
            F.round(F.avg(F.col("discount_ghs") / F.col("unit_price_ghs")), 4).alias(
                "avg_disc_over_unit"
            ),
            F.round(F.avg(pct), 4).alias("avg_pct"),
        )
        .orderBy("era", "qty"),
        12,
    )
    say(
        f"discount > 0 with null promo_code: {dedup.where('discount_ghs > 0 and promo_code is null').count():,}"
    )
    say("why does the mean discount per line rise across the boundary (Q4)?")
    bulk = cid("customer_id") == 100001
    promo = F.col("promo_code").isNotNull() & (F.col("promo_code") != "FREEGIFT")
    out(
        dedup.groupBy(era)
        .agg(
            F.count("*").alias("lines"),
            F.round(F.avg("discount_ghs"), 2).alias("mean_discount"),
            F.round(100 * cnt(promo) / F.count("*"), 2).alias("promo_line_pct"),
            F.round(F.avg(F.when(~bulk, F.col("discount_ghs"))), 2).alias(
                "mean_discount_no_100001"
            ),
            F.sum(F.when(bulk, F.col("discount_ghs"))).alias("discount_100001"),
            F.sum(F.when(~bulk, F.col("discount_ghs"))).alias("discount_others"),
        )
        .orderBy("era")
    )
    say("same, customer 100001 removed, promo-coded lines only:")
    out(
        dedup.where(~bulk & promo)
        .groupBy(era)
        .agg(
            F.count("*").alias("lines"),
            F.round(F.avg("discount_ghs"), 2).alias("mean_discount"),
            F.round(F.avg(gross), 2).alias("mean_line_value"),
        )
        .orderBy("era")
    )

    say(
        "same again by product category (is it the mix of what was promoted?), then mix-adjusted:"
    )
    q = (
        dedup.where(~bulk & promo)
        .join(F.broadcast(products.select("product_id", "category")), "product_id")
        .groupBy(era, "category")
        .agg(
            F.count("*").alias("lines"),
            F.avg("discount_ghs").alias("disc"),
            F.avg(gross).alias("value"),
            F.avg("unit_price_ghs").alias("price"),
        )
    ).collect()
    n = {
        k: sum(r["lines"] for r in q if r["era"] == k) for k in ("1_int64", "2_string")
    }
    say(
        "era | category | lines | share_pct | mean_discount | mean_line_value | mean_unit_price"
    )
    for r in sorted(q, key=lambda r: (r["era"], r["category"])):
        say(
            f"{r['era']} | {r['category']} | {r['lines']:,} | {100 * r['lines'] / n[r['era']]:.1f} | {r['disc']:.2f} | {r['value']:.2f} | {r['price']:.2f}"
        )
    sh = {r["category"]: r["lines"] / n["1_int64"] for r in q if r["era"] == "1_int64"}
    say(
        f"era 2 mean discount at era 1 category shares: {sum(sh[r['category']] * float(r['disc']) for r in q if r['era'] == '2_string'):.2f}"
    )


# ---------- D5 ----------
def d5():
    exp_m = F.date_format(F.add_months(F.col("exp").cast("date"), -1), "yyyy-MM")
    for k, m in REEXPORT.items():
        exp_m = F.when(F.col("exp") == k, m).otherwise(exp_m)
    o = orders.withColumn("exp_m", exp_m).withColumn("ts2", fixed_ts).cache()
    sp = o.where(ym("order_ts") != F.col("exp_m"))
    say("rows whose order_ts month is not the export's month:")
    out(
        sp.groupBy("exp", "exp_m")
        .agg(
            F.count("*").alias("lines"),
            F.countDistinct("order_id").alias("orders"),
            cnt(F.col("channel") == "app").alias("app_lines"),
            cnt(F.col("city") == "Lagos").alias("lagos_lines"),
            F.min("order_ts").alias("first"),
            F.max("order_ts").alias("last"),
        )
        .orderBy("exp"),
        30,
    )
    say(
        "spill by channel: "
        + str([tuple(r) for r in sp.groupBy("channel").count().collect()])
    )
    say(
        "spill by city: "
        + str(sorted(tuple(r) for r in sp.groupBy("city").count().collect()))
    )
    say(
        f"spill left after removing 1 h from app orders: {o.where(ym('ts2') != F.col('exp_m')).count():,}"
    )
    ids = o.select("order_id", F.col("exp_m").alias("other_m")).distinct()
    say(
        f"spilled orders also present in an export for another month: {sp.select('order_id', 'exp_m').distinct().join(ids, 'order_id').where('exp_m <> other_m').select('order_id').distinct().count():,}"
    )
    e = (
        ev.where("event_type = 'purchase'")
        .groupBy(ym("event_ts").alias("m"))
        .agg(
            F.count("*").alias("ev_raw"), F.countDistinct("event_id").alias("ev_dedup")
        )
    )
    d = dedup.withColumn("ts2", fixed_ts)
    a = d.groupBy(ym("order_ts").alias("m")).agg(F.count("*").alias("lines_order_ts"))
    b = d.groupBy(ym("ts2").alias("m")).agg(F.count("*").alias("lines_clock_fixed"))
    say(
        "deduped order lines vs deduped purchase events, before and after the clock fix:"
    )
    out(
        e.join(a, "m", "full")
        .join(b, "m", "full")
        .withColumn("diff_before", F.col("lines_order_ts") - F.col("ev_dedup"))
        .withColumn("diff_after", F.col("lines_clock_fixed") - F.col("ev_dedup"))
        .orderBy("m"),
        30,
    )


# ---------- D6 ----------
def d6():
    days = (
        ev.groupBy(F.to_date("event_ts").alias("d"))
        .agg(F.count("*").alias("events"))
        .cache()
    )
    pd_ = promos.select(
        F.to_date("s").alias("d"),
        "promo_code",
        "category",
        "starts_at_local",
        "ends_at_local",
    )
    say("2025-07-01..07-20 events and promotions:")
    out(
        days.join(pd_, "d", "left")
        .where("d between '2025-07-01' and '2025-07-20'")
        .orderBy("d"),
        25,
    )
    med = (
        days.join(pd_.select("d", F.lit(1).alias("p")).distinct(), "d", "left")
        .groupBy(F.col("p").isNotNull().alias("promo_day"))
        .agg(
            F.count("*").alias("days"),
            F.expr("percentile_approx(events, 0.5)").alias("median_events"),
            F.min("events").alias("min"),
            F.max("events").alias("max"),
        )
    )
    say("all days, promo vs not:")
    out(med)
    say(
        "comparison days that would land on the gap (promo day +/- 7, 14, 21, 28 days = 2025-07-12 or 13):"
    )
    k = F.explode(
        F.array(*[F.lit(x) for x in (-28, -21, -14, -7, 7, 14, 21, 28)])
    ).alias("offset_days")
    out(
        pd_.select("promo_code", "d", k)
        .withColumn("cmp", F.expr("date_add(d, offset_days)"))
        .where("cmp in ('2025-07-12', '2025-07-13')")
        .orderBy("offset_days")
    )


# ---------- D7 ----------
def d7():
    g = dedup.groupBy("order_id").agg(
        F.max("unit_price_ghs").alias("mx"),
        cnt(F.col("unit_price_ghs") == 0).alias("z"),
        F.count("*").alias("n"),
    )
    out(
        g.agg(
            F.count("*").alias("orders"),
            cnt(F.col("z") > 0).alias("orders_with_gift"),
            cnt(F.col("mx") == 0).alias("gift_only_orders"),
        )
    )
    gl = dedup.where("promo_code = 'FREEGIFT'")
    out(
        gl.agg(
            F.count("*").alias("gift_lines_deduped"),
            F.countDistinct("product_id").alias("products"),
            F.min("order_ts").alias("first"),
            F.max("order_ts").alias("last"),
            cnt(F.col("unit_price_ghs") != 0).alias("priced"),
            cnt(F.col("discount_ghs") != 0).alias("discounted"),
            F.max("quantity").alias("max_qty"),
        )
    )
    say("gift lines by month:")
    out(gl.groupBy(ym("order_ts").alias("m")).count().orderBy("m"), 30)
    z = ev.where("event_type = 'purchase' and price_ghs = 0").dropDuplicates(
        ["event_id"]
    )
    l = dedup.groupBy("order_id", "product_id").agg(
        F.min("unit_price_ghs").alias("lo"), F.max("unit_price_ghs").alias("hi")
    )
    j = z.join(l, ["order_id", "product_id"], "left")
    out(
        j.agg(
            F.count("*").alias("zero_price_purchase_events"),
            cnt(F.col("lo").isNull()).alias("no_line"),
            cnt(F.col("lo") > 0).alias("only_priced_lines"),
            cnt((F.col("lo") == 0) & (F.col("hi") > 0)).alias(
                "gift_and_priced_line_same_product"
            ),
        )
    )
    say(
        f"gift lines with no zero-price purchase event: {gl.join(z, ['order_id', 'product_id'], 'left_anti').count():,}"
    )
    say("zero-price events by type (repeats removed):")
    out(
        ev.where("price_ghs = 0")
        .dropDuplicates(["event_id"])
        .groupBy("layout", "event_type")
        .count()
        .orderBy("layout", "event_type")
    )
    say(
        f"products columns: {products.columns}; cost column present: {any('cost' in c.lower() for c in products.columns)}; zero list price: {products.where('list_price_ghs = 0').count()}"
    )
    say(
        f"gift lines at list price: {gl.join(products, 'product_id').agg(F.sum(F.col('quantity') * F.col('list_price_ghs'))).first()[0]:,} GHS (retail value, not cost)"
    )
    ids = products.select("product_id")
    say(
        f"unmatched product_id: orders={dedup.join(ids, 'product_id', 'left_anti').count()}, events (non-null)={ev.where('product_id is not null').join(F.broadcast(ids), 'product_id', 'left_anti').count()}"
    )


# ---------- D8 ----------
def d8():
    def hist(df, ts, label, by="city"):
        t = df.groupBy(by, F.hour(ts).alias("h")).count().collect()
        d = {}
        for r in t:
            d.setdefault(r[0], [0] * 24)[r["h"]] = r["count"]
        for k in sorted(d):
            n = sum(d[k])
            say(
                f"{label} | {k} | {n:,} | "
                + " ".join(f"{100 * x / n:.1f}" for x in d[k])
            )

    say("set | group | rows | percent of rows by hour 0..23 (UTC as stored)")
    non = dedup.where(~shifted)
    hist(non, "order_ts", "orders, unshifted")
    hist(dedup.where(shifted), "order_ts", "orders, app in shifted exports")
    for lay in ("old", "new"):
        hist(ev.where(F.col("layout") == lay), "event_ts", f"events {lay}")
    say(
        "direct test for Lagos: order_ts minus purchase event_ts after the app fix, by city (hours):"
    )
    p = (
        ev.where("order_id is not null")
        .groupBy("order_id")
        .agg(F.min("event_ts").alias("ets"))
        .join(
            dedup.withColumn("ts2", fixed_ts)
            .groupBy("order_id")
            .agg(F.min("ts2").alias("ots"), F.first("city").alias("city")),
            "order_id",
        )
    )
    s = F.col("ots").cast("long") - F.col("ets").cast("long")
    out(
        p.groupBy("city")
        .agg(
            F.count("*").alias("orders"),
            F.min(s).alias("min_s"),
            F.max(s).alias("max_s"),
        )
        .orderBy("city")
    )


# ---------- D9 ----------
def d9():
    lo, hi = "2025-07-11", "2025-07-15"

    def w(c):
        return (F.col(c) >= lo) & (F.col(c) < hi)

    def hr(c):
        return F.date_format(F.date_trunc("hour", c), "yyyy-MM-dd HH").alias("hour")

    d = dedup.withColumn("ts2", fixed_ts)
    a = (
        ev.where(w("event_ts"))
        .groupBy(hr("event_ts"))
        .agg(
            cnt(F.col("layout") == "old").alias("ev_old"),
            cnt(F.col("layout") == "new").alias("ev_new"),
        )
    )
    b = (
        d.where(w("order_ts"))
        .groupBy(hr("order_ts"))
        .agg(F.countDistinct("order_id").alias("orders_stored"))
    )
    c = (
        d.where(w("ts2"))
        .groupBy(hr("ts2"))
        .agg(F.countDistinct("order_id").alias("orders_clock_fixed"))
    )
    out(
        a.join(b, "hour", "full").join(c, "hour", "full").fillna(0).orderBy("hour"), 100
    )
    mid = F.lit("2025-07-13 00:00:00").cast("timestamp")
    for nm, df, c in (
        ("events old", ev.where("layout='old'"), "event_ts"),
        ("events new", ev.where("layout='new'"), "event_ts"),
        ("orders stored", d, "order_ts"),
        ("orders clock fixed", d, "ts2"),
    ):
        r = df.agg(
            F.max(F.when(F.col(c) < mid, F.col(c))).alias("l"),
            F.min(F.when(F.col(c) >= mid, F.col(c))).alias("f"),
        ).first()
        say(
            f"{nm}: last before 2025-07-13 00:00 = {r['l']}; first from then on = {r['f']}"
        )
    ses = ev.where(w("event_ts")).where(
        (F.col("event_ts") >= "2025-07-12") & (F.col("event_ts") < "2025-07-14")
    )
    say(
        "sessions seen on 07-12..13: "
        + str(
            [
                tuple(r)
                for r in ses.groupBy("layout")
                .agg(
                    F.count("*"),
                    F.countDistinct("session_id"),
                    F.min("event_ts").cast("string"),
                    F.max("event_ts").cast("string"),
                )
                .collect()
            ]
        )
    )
    n = d.select(
        F.substring("order_id", 4, 20).cast("long").alias("n"), "ts2"
    ).distinct()
    say(
        "order numbers either side of the gap: "
        + str(
            n.agg(
                F.max(F.when(F.col("ts2") < mid, F.col("n"))).alias("last_before"),
                F.min(F.when(F.col("ts2") >= mid, F.col("n"))).alias("first_after"),
            ).first()
        )
    )


TESTS = (
    ("D1 new-layout duplicates", d1),
    ("D2 status transitions, November exports", d2),
    ("D3 report impact per promotion", d3),
    ("D4 discount semantics by era", d4),
    ("D5 month spill and reconciliation", d5),
    ("D6 promos near the high-event days and the gap", d6),
    ("D7 gift checks", d7),
    ("D8 hour of day by city", d8),
    ("D9 hourly around the gap", d9),
)
want = set(sys.argv[1:])
for name, fn in TESTS:
    if not want or name.split()[0] in want:
        run(name, fn)
print("   summary: " + "; ".join(f"{n.split()[0]}={s} {t:.0f}s" for n, s, t in RESULTS))

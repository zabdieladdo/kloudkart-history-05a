"""raw.* -> curated.* and quarantine.*, full rebuild. reprocess_month.py calls the same functions for one month.

  spark-submit /home/jovyan/work/jobs/curate.py

Orders:  dedupe -> app clock -> window -> corrections -> revenue -> flags   (ADR-003, 004, 006, 005)
Events:  normalise -> known type -> window -> dedupe -> gift flag           (ADR-002, 005, 004, 003)
A row leaves the pipeline only through a quarantine table, with a reason.
"""

import datetime as dt

from pyspark.sql import Window, functions as F
from pyspark.storagelevel import StorageLevel

import common as C
from ledger import job

KEY = ["order_id", "line_no"]
DAY = dt.timedelta(days=1)


def quarantine_cols(df, run_id):
    return df.withColumn("run_id", F.lit(run_id)).withColumn(
        "quarantined_at", F.current_timestamp()
    )


# ---------- events ----------
def raw_events(spark, lo=None, hi=None):
    """All raw events, or the read range of one month: new layout by ingest folder to month end + 7 days, old layout the month folder and the next."""
    df = spark.table(C.table("raw.events"))
    if lo is None:
        return df
    months = [f"{lo:%Y-%m}", f"{hi:%Y-%m}"]
    new = (
        (F.col("layout") == "new")
        & F.col("src_month").isin(months)
        & (F.col("ingest_date") >= F.lit(lo))
        & (F.col("ingest_date") < F.lit(hi + C.LATE_DAYS * DAY))
    )
    old = (F.col("layout") == "old") & F.col("src_month").isin(months)
    return df.where((new | old) & C.between("event_ts", lo, hi))


def curate_events(run, lo=None, hi=None):
    spark = run.spark
    C.ensure_table(spark, "curated.events")
    if C.partition_fields(spark, "curated.events") != [
        "months(event_ts)"
    ]:  # events are written by month only, never by day
        raise RuntimeError(
            f"{C.table('curated.events')} is partitioned by {C.partition_fields(spark, 'curated.events')}: drop the extra field first"
        )
    raw = raw_events(spark, lo, hi).drop("run_id")
    mapping = F.create_map(*[F.lit(x) for kv in C.EVENT_TYPE_MAP.items() for x in kv])
    tagged = raw.withColumn("canonical", mapping[F.col("event_type")]).withColumn(
        "reason",
        F.when(F.col("canonical").isNull(), "unknown_event_type").when(
            ~F.coalesce(
                C.between("event_ts", C.WINDOW_START, C.WINDOW_END), F.lit(False)
            ),
            "outside_window",
        ),
    )
    good, bad = tagged.where("reason IS NULL"), tagged.where("reason IS NOT NULL")

    # Repeats: find the few repeated ids on a narrow scan, rank only those, then remove the losers by file and row number.
    ids = (
        good.groupBy("event_id")
        .agg(F.count("*").alias("n"))
        .where("n > 1")
        .select("event_id")
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    n_ids = ids.count()
    small = n_ids <= C.BROADCAST_MAX_ROWS
    hint = F.broadcast if small else (lambda d: d)
    keep_first = Window.partitionBy("event_id").orderBy(
        F.col("ingest_date").asc_nulls_first(), "src_file", "src_row"
    )
    losers = (
        good.join(hint(ids), "event_id", "left_semi")
        .withColumn("rn", F.row_number().over(keep_first))
        .where("rn > 1")
        .drop("rn")
        .withColumn("reason", F.lit("duplicate_event_id"))
    ).persist(StorageLevel.MEMORY_AND_DISK)
    unique = good.join(
        hint(losers.select("src_file", "src_row")), ["src_file", "src_row"], "left_anti"
    )

    price = F.coalesce(
        F.col("price_ghs").cast("decimal(12,2)"),
        (F.col("price_pesewas") / F.lit(C.PESEWAS_PER_CEDI)).cast("decimal(12,2)"),
    )
    out = (
        unique.withColumn("event_type", F.col("canonical"))
        .withColumn("price_ghs", price)
        .withColumn(
            "customer_id", F.when(F.col("customer_id") != 0, F.col("customer_id"))
        )
        .withColumn(
            "is_gift_event",
            F.coalesce(
                (F.col("price_ghs") == 0) & (F.col("event_type") != "search"),
                F.lit(False),
            ),
        )
        .select([c for c, _, _ in C.TABLES["curated.events"][0]])
    )
    where = None if lo is None else C.between("event_ts", lo, hi)
    n_in = raw.count()
    run.rows_in += n_in
    # raw.events files hold one folder month each, and a broadcast anti join leaves rows where they are, so a task meets one to three event
    # months. Sorting inside the task is enough; a shuffle by month moved 7.3 GB, spilled 5.4 GB and peaked at 5.95 of 6 GiB.
    a = C.write(
        spark,
        out.sortWithinPartitions("event_ts", "event_id") if small else out,
        "curated.events",
        run.run_id,
        where,
        as_is=small,
        time_sorted=small,
    )
    q = bad.unionByName(losers).drop("canonical")
    b = C.write(
        spark, quarantine_cols(q, run.run_id), "quarantine.events", run.run_id, where
    )
    run.wrote("curated.events", a)
    run.wrote("quarantine.events", b, "quarantine")
    ids.unpersist()
    losers.unpersist()
    if n_in != a[1] + b[1]:
        raise AssertionError(
            f"events in {n_in:,} != curated {a[1]:,} + quarantined {b[1]:,}"
        )


# ---------- orders ----------
def purchases(spark, lo=None, hi=None):
    """Every event that carries an order_id (X1 definition). For a month: one day either side, because an order just after
    midnight has its purchase event just before it."""
    df = spark.table(C.table("raw.events")).where("order_id IS NOT NULL")
    if lo is not None:
        a, b = lo - C.EDGE_DAYS * DAY, hi + C.EDGE_DAYS * DAY
        months = sorted({f"{d:%Y-%m}" for d in (lo - 31 * DAY, a, lo, hi, b)})
        df = df.where(F.col("src_month").isin(months) & C.between("event_ts", a, b))
    return df.select(
        "order_id",
        "product_id",
        "event_type",
        "event_ts",
        "customer_id",
        F.coalesce(
            F.col("price_ghs").cast("decimal(12,2)"),
            (F.col("price_pesewas") / F.lit(C.PESEWAS_PER_CEDI)).cast("decimal(12,2)"),
        ).alias("event_price"),
    )


def find_bulk(lines, min_qty=C.BULK_LINE_QTY, min_lines=C.BULK_MIN_LINES):
    """The bulk rule of ADR-005, applied to curated order lines of the WHOLE history."""
    return (
        lines.where(F.col("quantity") >= min_qty)
        .groupBy("customer_id")
        .agg(F.count("*").alias("bulk_lines"))
        .where(F.col("bulk_lines") >= min_lines)
        .withColumn("min_qty", F.lit(min_qty))
        .withColumn("min_lines", F.lit(min_lines))
    )


def stored_bulk(spark):
    """What the last full rebuild stored. A month run only reads it, and stops if it is missing or was built with other constants."""
    name = C.table("curated.bulk_customers")
    if not spark.catalog.tableExists(name):
        raise RuntimeError(
            f"{name} does not exist: run rebuild.py (or curate.py) once before reprocessing a month"
        )
    df = spark.table(name)
    stale = df.where(
        (F.col("min_qty") != C.BULK_LINE_QTY) | (F.col("min_lines") != C.BULK_MIN_LINES)
    ).count()
    if stale:
        raise RuntimeError(
            f"{name} was built with other bulk constants: run a full rebuild"
        )
    return df.select("customer_id", F.lit(True).alias("bulk"))


def classify_orders(spark, buys, lo=None, hi=None):
    """Every raw line with `reason` (null = keep), the corrected time and the clock flags."""
    raw = spark.table(C.table("raw.orders")).drop("run_id")
    if lo is not None:
        raw = raw.where(
            C.between("order_ts", lo - C.EDGE_DAYS * DAY, hi + C.EDGE_DAYS * DAY)
        )
    latest = Window.partitionBy(*KEY).orderBy(
        F.desc("exported_at"),
        F.desc("export_date"),
        F.desc("src_file"),
        F.desc("src_row"),
    )
    ranked = raw.withColumn("rn", F.row_number().over(latest)).withColumn(
        "customer_id", C.map_customer_id("customer_id_raw")
    )
    ev = buys.groupBy("order_id").agg(
        F.min("event_ts").alias("ets"),
        F.min("customer_id").alias("c_lo"),
        F.max("customer_id").alias("c_hi"),
    )
    per_order = (
        ranked.where("rn = 1")
        .groupBy("order_id")
        .agg(
            F.min("order_ts").alias("ots"),
            F.min("channel").alias("ch"),
            F.min("customer_id").alias("cust"),
        )
        .join(ev, "order_id", "left")
        .withColumn("off", F.unix_seconds("ots") - F.unix_seconds("ets"))
    )
    normal = F.col("off").between(C.NORMAL_MIN_S, C.NORMAL_MAX_S)
    shifted = (F.col("ch") == "app") & F.col("off").between(
        C.SHIFT_S + C.NORMAL_MIN_S, C.SHIFT_S + C.NORMAL_MAX_S
    )
    per_order = per_order.select(
        "order_id",
        F.coalesce(shifted, F.lit(False)).alias("clock_corrected"),
        F.col("ets").isNull().alias("clock_unverified"),
        (F.col("ets").isNotNull() & ~normal & ~shifted).alias("clock_bad"),
        (
            F.col("cust").isNull()
            | (
                F.col("ets").isNotNull()
                & ~((F.col("c_lo") == F.col("cust")) & (F.col("c_hi") == F.col("cust")))
            )
        ).alias("cust_bad"),
    )
    df = ranked.join(per_order, "order_id").withColumn(
        "assigned_ts",
        F.when(
            F.col("clock_corrected"), C.shift_seconds("order_ts", C.SHIFT_S)
        ).otherwise(F.col("order_ts")),
    )
    df = df.withColumn(
        "reason",
        F.when(F.col("rn") > 1, "superseded_export")
        .when(F.col("clock_bad"), "order_ts_inconsistent")
        .when(F.coalesce("cust_bad", F.lit(True)), "customer_id_mismatch")
        .when(
            ~C.between("assigned_ts", C.WINDOW_START, C.WINDOW_END), "outside_window"
        ),
    )
    return df if lo is None else df.where(C.between("assigned_ts", lo, hi))


def corrections(spark):
    """(one row per key, quarantined rows). Repeats and rows with no order line anywhere in the history are quarantined (D-15)."""
    c = (
        spark.table(C.table("raw.corrections"))
        .drop("run_id")
        .withColumn(
            "rn",
            F.row_number().over(
                Window.partitionBy(*KEY).orderBy(F.desc("raised_on"), "src_row")
            ),
        )
    )
    lines = spark.table(C.table("raw.orders")).select(*KEY).distinct()
    one = c.where("rn = 1").drop("rn")
    q = (
        c.where("rn > 1")
        .drop("rn")
        .withColumn("qreason", F.lit("duplicate_correction_key"))
        .unionByName(
            one.join(lines, KEY, "left_anti").withColumn(
                "qreason", F.lit("no_matching_order_line")
            )
        )
    )
    return one, q.withColumnRenamed("reason", "correction_reason").withColumnRenamed(
        "qreason", "reason"
    )


def unrecorded_discounts(spark, buys):
    """(order_id, product_id) -> event price, where a purchase inside a promotion window shows exactly the promised price (X6)."""
    promos = F.broadcast(
        spark.table(C.table("curated.promotions")).select(
            F.col("category").alias("promo_cat"), "discount_pct", "starts_at", "ends_at"
        )
    )
    prod = F.broadcast(
        spark.table(C.table("curated.products")).select("product_id", "category")
    )
    return (
        buys.where("event_type = 'purchase' AND event_price > 0")
        .join(prod, "product_id")
        .join(
            promos,
            (F.col("event_ts") >= F.col("starts_at"))
            & (F.col("event_ts") < F.col("ends_at"))
            & (
                (F.col("promo_cat") == "ALL")
                | (F.col("promo_cat") == F.col("category"))
            ),
        )
        .groupBy("order_id", "product_id")
        .agg(
            F.min("event_price").alias("event_price"),
            F.max("discount_pct").alias("pct"),
        )
    )


def apply_corrections(df, corr):
    """Replace the discount, keep the original, say why. Running it on its own output changes nothing."""
    c = F.broadcast(
        corr.select(
            *KEY,
            "correct_discount_ghs",
            F.col("reason").alias("correction_reason"),
            F.lit(True).alias("has_correction"),
        )
    )
    return (
        df.join(c, KEY, "left")
        .withColumn("discount_ghs", F.coalesce("correct_discount_ghs", "discount_ghs"))
        .drop("correct_discount_ghs")
    )


def curate_orders(run, lo=None, hi=None):
    spark = run.spark
    where = lambda c: None if lo is None else C.between(c, lo, hi)
    buys = purchases(spark, lo, hi).persist(StorageLevel.MEMORY_AND_DISK)
    df = classify_orders(spark, buys, lo, hi).persist(StorageLevel.MEMORY_AND_DISK)
    kept = df.where("reason IS NULL")
    corr, corr_q = corrections(spark)
    gross = (F.col("quantity") * F.col("unit_price_ghs")).cast("decimal(18,2)")
    fixed = apply_corrections(
        kept.withColumn("discount_ghs_original", F.col("discount_ghs")), corr
    )
    too_big = fixed.where(
        F.col("has_correction") & (F.col("discount_ghs") > gross)
    ).count()
    if too_big:
        raise AssertionError(f"{too_big} corrected discounts exceed their line value")

    if (
        lo is None
    ):  # full rebuild: `kept` is exactly the set of rows about to become curated.order_lines
        run.wrote(
            "curated.bulk_customers",
            C.write(spark, find_bulk(kept), "curated.bulk_customers", run.run_id),
            "copy",
        )

    promised = F.round(F.col("unit_price_ghs") * (1 - F.col("pct") / F.lit(100)), 4)
    no_discount = (
        F.col("promo_code").isNull()
        & (F.col("discount_ghs") == 0)
        & (F.col("unit_price_ghs") > 0)
    )
    fits = F.abs(F.col("event_price") - promised) < C.PRICE_TOL_GHS
    out = (
        fixed.join(
            unrecorded_discounts(spark, buys), ["order_id", "product_id"], "left"
        )
        .join(F.broadcast(stored_bulk(spark)), "customer_id", "left")
        .join(
            F.broadcast(
                spark.table(C.table("curated.products")).select(
                    "product_id",
                    F.col("launched_on").cast("timestamp_ntz").alias("launch"),
                )
            ),
            "product_id",
            "left",
        )
        .withColumn("order_ts_raw", F.col("order_ts"))
        .withColumn("order_ts", F.col("assigned_ts"))
        .withColumn(
            "revenue_ghs", (gross - F.col("discount_ghs")).cast("decimal(18,2)")
        )
        .withColumn(
            "is_gift_line",
            F.coalesce(
                (F.col("unit_price_ghs") == 0) & (F.col("promo_code") == C.GIFT_CODE),
                F.lit(False),
            ),
        )
        .withColumn("is_bulk_customer", F.coalesce("bulk", F.lit(False)))
        .withColumn(
            "before_launch",
            F.coalesce(F.col("order_ts") < C.utc("launch"), F.lit(False)),
        )
        .withColumn(
            "suspect_unrecorded_discount", F.coalesce(no_discount & fits, F.lit(False))
        )
        .withColumn(
            "suspect_unrecorded_discount_ghs",
            F.when(
                F.col("suspect_unrecorded_discount"),
                F.col("quantity") * (F.col("unit_price_ghs") - F.col("event_price")),
            )
            .otherwise(F.lit(0))
            .cast("decimal(18,2)"),
        )
        .select([c for c, _, _ in C.TABLES["curated.order_lines"][0]])
    )
    n_in = df.count()
    run.rows_in += n_in
    a = C.write(spark, out, "curated.order_lines", run.run_id, where("order_ts"))
    q = df.where("reason IS NOT NULL").select(
        [
            c
            for c, _, _ in C.TABLES["quarantine.orders"][0]
            if c not in ("run_id", "quarantined_at")
        ]
    )
    b = C.write(
        spark,
        quarantine_cols(q, run.run_id),
        "quarantine.orders",
        run.run_id,
        where("assigned_ts"),
    )
    applied = kept.select(
        *KEY,
        F.col("assigned_ts").alias("order_ts"),
        F.col("discount_ghs").alias("discount_ghs_original"),
    ).join(
        F.broadcast(corr.select(*KEY, "correct_discount_ghs", "reason", "raised_on")),
        KEY,
    )
    run.wrote("curated.order_lines", a)
    run.wrote("quarantine.orders", b, "quarantine")
    run.wrote(
        "curated.corrections_applied",
        C.write(
            spark, applied, "curated.corrections_applied", run.run_id, where("order_ts")
        ),
        "copy",
    )
    run.wrote(
        "quarantine.corrections",
        C.write(
            spark,
            quarantine_cols(corr_q, run.run_id),
            "quarantine.corrections",
            run.run_id,
        ),
        "copy",
    )
    df.unpersist()
    buys.unpersist()
    if n_in != a[1] + b[1]:
        raise AssertionError(
            f"order lines in {n_in:,} != curated {a[1]:,} + quarantined {b[1]:,}"
        )


def main():
    with job("curate", "full") as r:
        curate_events(r)
        curate_orders(r)
    return r


if __name__ == "__main__":
    main()

"""curated.promo_report: one row per promotion with window metrics, revenue variants, baseline and lift. Also fills ops.coverage_gaps. Reads curated tables only.

  spark-submit /home/jovyan/work/jobs/promo_table.py            build it
  spark-submit /home/jovyan/work/jobs/promo_table.py --check    promo_is_current: exit 0 current, exit 3 stale; changes nothing

rebuild.py and reprocess_month.py call refresh() as their last step, under their own lock. Each row stores the snapshot ids of curated.events
and curated.order_lines it was built from; promo_is_current compares them with the live ones. The write is one commit, so a failed refresh
leaves the previous table in place.

Overlapping promotions (two that share hours and a category, or one of them is ALL):
  window metrics   each row counts everything in its own window, so a shared sale is in both rows; overlapping_promotions > 0 marks those rows
  suspect lines    each order line goes to ONE promotion, so the column can be summed: nearest promised price, then larger discount, earlier start, code
  baseline         a comparison day is skipped when any promotion overlaps its hours
"""

import argparse
import csv
import sys
from decimal import Decimal

from pyspark.sql import Window, functions as F

import common as C
from ledger import PromoStale, job

DAY, HOUR = 86400, 3600
CENT = Decimal("0.01")
SOURCES = {
    "events_snapshot_id": "curated.events",
    "order_lines_snapshot_id": "curated.order_lines",
}
STALE_EXIT = 3
COMMENTS = {
    "overlapping_promotions": "Other promotions that share hours and a category with this one. Above 0: do not add this row to theirs.",
    "views_paid": "Page views with price above 0 (gifts excluded).",
    "cart_adds_paid": "Cart adds with price above 0.",
    "purchases_paid": "Purchase events with price above 0.",
    "orders": "Distinct orders in the window, cancelled lines excluded.",
    "orders_paid": "Distinct orders with at least one non-gift line, cancelled lines excluded.",
    "revenue_ghs_provisional": "Provisional, not Finance-approved recognised revenue, see Q-02. Original script rule: excludes cancelled only.",
    "revenue_delivered_only": "Status delivered only. Orders placed 2 to 6 days before their monthly export are about 70% still pending, so this and its lift are distorted for late-month windows or comparison days. See Q-03.",
    "revenue_excl_returned": "Excludes cancelled and returned.",
    "view_to_buy_all": "purchases_all / views_all. A ratio of event counts, not of sessions.",
    "view_to_buy_paid": "purchases_paid / views_paid. A ratio of event counts, not of sessions.",
    "revenue_ghs_before_corrections": "revenue_ghs_provisional with the original discounts, before the Finance corrections.",
    "gift_list_value_ghs": "List price of free gifts, cancelled lines excluded. List value, not cost.",
    "suspect_unrecorded_discount_lines": "Order lines bought at the promised price with no code and no discount recorded. All statuses. By time of the purchase event, not of the order.",
    "suspect_unrecorded_discount_ghs": "quantity x (unit price - event price) on those lines. All statuses: not directly subtractable from revenue. Nothing is changed, see Q-05.",
    "suspect_unrecorded_discount_ghs_excl_cancelled": "The same without cancelled lines, the status rule of revenue_ghs_provisional.",
    "coverage_flag": "ok, or any of: window_in_gap, comparison_day_in_gap, orders_re_exported (the window holds order lines that were exported twice; the later copy is used).",
    "baseline_status": f"baseline_insufficient: fewer than {C.BASELINE_MIN_DAYS} valid comparison days, baseline and lift are empty.",
    "baseline_skipped_days": "Day offset:reason, for the comparison days not used.",
    "events_snapshot_id": "Snapshot of curated.events this row was built from. Another live snapshot means the table is stale.",
    "order_lines_snapshot_id": "Snapshot of curated.order_lines this row was built from.",
    "baseline_view_to_buy_all": "Purchases / views over all valid comparison days together.",
    "baseline_view_to_buy_paid": "Purchases / views over all valid comparison days together.",
}


def coverage_gaps(spark):
    """Silences of COVERAGE_GAP_MIN_S or more, in events and in orders. Nothing is filled in (D-09)."""
    found = []
    for name, ts in (
        ("curated.events", "event_ts"),
        ("curated.order_lines", "order_ts"),
    ):
        hours = (
            spark.table(C.table(name))
            .groupBy(F.floor(F.unix_seconds(ts) / HOUR).alias("h"))
            .agg(F.min(ts).alias("first"), F.max(ts).alias("last"))
        )
        g = hours.withColumn(
            "gap_start", F.lag("last").over(Window.orderBy("h"))
        ).withColumn("secs", F.unix_seconds("first") - F.unix_seconds("gap_start"))
        found.append(
            g.where(F.col("secs") >= C.COVERAGE_GAP_MIN_S).select(
                F.lit(name).alias("source_table"),
                "gap_start",
                F.col("first").alias("gap_end"),
                (F.col("secs") / HOUR).cast("decimal(9,2)").alias("hours"),
                F.lit("unverified").alias("status"),
                F.lit(
                    "last row before and first row after the silence; cause unknown, Q-01"
                ).alias("note"),
            )
        )
    return found[0].unionByName(found[1])


def overlaps(s, e, s2, e2):
    return s < e2 and s2 < e


def plan(promos, gaps):
    """Which hours to add up: {promo: {offset: None or the reason it is skipped}}; also the number of overlapping promotions."""
    lo, hi = (
        C.dt.datetime(d.year, d.month, d.day, tzinfo=C.dt.timezone.utc).timestamp()
        for d in (C.WINDOW_START, C.WINDOW_END)
    )
    meet = lambda p, q: (
        "ALL" in (p["category"], q["category"]) or p["category"] == q["category"]
    )
    days, shared = {}, {}
    for p in promos:
        shared[p["promo_code"]] = sum(
            q["promo_code"] != p["promo_code"]
            and meet(p, q)
            and overlaps(p["s"], p["e"], q["s"], q["e"])
            for q in promos
        )
        d = days[p["promo_code"]] = {0: None}
        for off in C.BASELINE_OFFSETS:
            s, e = p["s"] + off * DAY, p["e"] + off * DAY
            d[off] = (
                "outside_data"
                if s < lo or e > hi
                else "coverage_gap"
                if any(overlaps(s, e, *g) for g in gaps)
                else "promotion"
                if any(meet(p, q) and overlaps(s, e, q["s"], q["e"]) for q in promos)
                else None
            )
    return days, shared


def slots(spark, promos, days, categories):
    """One row per promotion, day offset, category and clock hour: a small table to hash join on, instead of a range join over every event."""
    rows = []
    for p in promos:
        for off, why in days[p["promo_code"]].items():
            if why is None:
                s, e = p["s"] + off * DAY, p["e"] + off * DAY
                for cat in categories if p["category"] == "ALL" else [p["category"]]:
                    rows += [
                        (p["promo_code"], off, p["discount_pct"], cat, h, s, e)
                        for h in range(s // HOUR, (e - 1) // HOUR + 1)
                    ]
    return F.broadcast(
        spark.createDataFrame(
            rows,
            "promo string, day_off int, pct int, slot_cat string, slot_hour bigint, s bigint, e bigint",
        )
    )


def in_slots(df, ts, slot, prod):
    sec = F.unix_seconds(ts)
    return (
        df.join(prod, "product_id")
        .join(
            slot,
            (F.col("slot_cat") == F.col("pc"))
            & (F.col("slot_hour") == F.floor(sec / HOUR)),
        )
        .where((sec >= F.col("s")) & (sec < F.col("e")))
    )


def suspect_lines(lines, ev, slot, prod):
    """The four conditions of read_tests8.py, from curated rows. One row per order line."""
    buys = in_slots(
        ev.where("event_type = 'purchase' AND price_ghs > 0"),
        "event_ts",
        slot.where("day_off = 0"),
        prod,
    )  # condition 3
    blank = lines.where(
        "promo_code IS NULL AND discount_ghs = 0 AND unit_price_ghs > 0"
    )  # condition 1
    off_by = F.abs(
        F.col("price_ghs")
        - F.round(F.col("unit_price_ghs") * (1 - F.col("pct") / F.lit(100)), 4)
    )
    one = Window.partitionBy("order_id", "line_no").orderBy(
        "off_by", F.desc("pct"), "s", "promo", "price_ghs"
    )
    return (
        blank.join(
            buys.select("order_id", "product_id", "price_ghs", "pct", "s", "promo"),
            ["order_id", "product_id"],
        )  # condition 2
        .withColumn("off_by", off_by)
        .where(F.col("off_by") < C.PRICE_TOL_GHS)  # condition 4
        .withColumn("rn", F.row_number().over(one))
        .where("rn = 1")
        .withColumn(
            "ghs",
            (F.col("quantity") * (F.col("unit_price_ghs") - F.col("price_ghs"))).cast(
                "decimal(18,2)"
            ),
        )
        .select("promo", "order_id", "line_no", "status", "ghs")
    )


def live_snapshots(spark):
    return {c: C.snapshot(spark, t)[0] for c, t in SOURCES.items()}


def promo_is_current(spark):
    """(True or False, why). Any new snapshot of a source counts as a change, also one that only compacted files."""
    name = C.table("curated.promo_report")
    if not spark.catalog.tableExists(name) or not set(SOURCES) <= set(
        spark.table(name).columns
    ):
        return False, f"{name} is missing or records no snapshot ids"
    built, live = (
        [tuple(r) for r in spark.table(name).select(*SOURCES).distinct().collect()],
        tuple(live_snapshots(spark).values()),
    )
    diff = [
        C.table(t)
        for i, t in enumerate(SOURCES.values())
        if len(built) != 1 or built[0][i] != live[i]
    ]
    return not diff, f"built from {', '.join(map(str, built))}; live {live}" + (
        f"; changed since: {', '.join(diff)}" if diff else ""
    )


def build(run):
    spark = run.spark
    C.ensure_table(spark, "curated.promo_report")
    for c in SOURCES:  # tables made before 2026-12-15 lack these two
        if c not in spark.table(C.table("curated.promo_report")).columns:
            spark.sql(
                f"ALTER TABLE {C.table('curated.promo_report')} ADD COLUMNS ({c} bigint)"
            )
    ids = live_snapshots(
        spark
    )  # read before the data; the lock keeps other writers out
    run.wrote(
        "ops.coverage_gaps",
        C.write(spark, coverage_gaps(spark), "ops.coverage_gaps", run.run_id),
        "copy",
    )
    ev, ol = (
        spark.table(C.table("curated.events")),
        spark.table(C.table("curated.order_lines")),
    )
    secs = lambda c: F.unix_seconds(c)
    promos = [
        r.asDict()
        for r in spark.table(C.table("curated.promotions"))
        .withColumn("s", secs("starts_at"))
        .withColumn("e", secs("ends_at"))
        .orderBy("starts_at", "promo_code")
        .collect()
    ]
    gaps = [
        (r[0], r[1])
        for r in spark.table(C.table("ops.coverage_gaps"))
        .select(secs("gap_start"), secs("gap_end"))
        .collect()
    ]
    prod = F.broadcast(
        spark.table(C.table("curated.products")).select(
            "product_id", F.col("category").alias("pc"), "list_price_ghs"
        )
    )
    cats = sorted(r[0] for r in prod.select("pc").distinct().collect())
    days, shared = plan(promos, gaps)
    slot = slots(spark, promos, days, cats)
    run.rows_in = sum(
        int(C.snapshot(spark, t)[1].get("total-records", 0))
        for t in ("curated.events", "curated.order_lines")
    )

    n = lambda cond: F.count(F.when(cond, 1))
    paid = F.col("price_ghs") > 0
    kinds = (
        ("views", "page_view"),
        ("cart_adds", "cart_add"),
        ("purchases", "purchase"),
    )
    e = (
        in_slots(
            ev.where(F.col("event_type").isin([k for _, k in kinds])),
            "event_ts",
            slot,
            prod,
        )
        .groupBy("promo", "day_off")
        .agg(
            *[
                n((F.col("event_type") == k) & c).alias(f"{m}_{x}")
                for m, k in kinds
                for x, c in (("all", F.lit(True)), ("paid", paid))
            ]
        )
    )
    rule = {
        "revenue_ghs_provisional": F.lit(True),
        "revenue_delivered_only": F.col("status") == "delivered",
        "revenue_excl_returned": F.col("status") != "returned",
    }
    total = lambda c, cond=F.lit(True): F.sum(
        F.when(cond, F.col(c)).otherwise(F.lit(0))
    ).cast("decimal(18,2)")
    live = ol.where("status <> 'cancelled'").withColumn(
        "before",
        (
            F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs_original")
        ).cast("decimal(18,2)"),
    )
    o = (
        in_slots(live, "order_ts", slot, prod)
        .withColumn(
            "gift_value",
            (F.col("quantity") * F.col("list_price_ghs")).cast("decimal(18,2)"),
        )
        .groupBy("promo", "day_off")
        .agg(
            F.countDistinct("order_id").alias("orders"),
            F.countDistinct(F.when(~F.col("is_gift_line"), F.col("order_id"))).alias(
                "orders_paid"
            ),
            *[
                total(
                    "revenue_ghs",
                    c & (~F.col("is_bulk_customer") if x else F.lit(True)),
                ).alias(m + x)
                for m, c in rule.items()
                for x in ("", "_ex_bulk")
            ],
            total("before").alias("revenue_ghs_before_corrections"),
            total("gift_value", F.col("is_gift_line")).alias("gift_list_value_ghs"),
        )
    )

    # The same four conditions are applied in curate.py (one flag per line) and here (which promotion). They must name the same lines and the same money.
    sus = suspect_lines(ol, ev, slot, prod).cache()
    flag = ol.where("suspect_unrecorded_discount").select(
        "order_id",
        "line_no",
        F.col("suspect_unrecorded_discount_ghs").alias("flag_ghs"),
    )
    key = ["order_id", "line_no"]
    extra, lost = (
        sus.join(flag, key, "left_anti").count(),
        flag.join(sus, key, "left_anti").count(),
    )
    money = sus.join(flag, key).where("ghs <> flag_ghs").count()
    print(
        f"   suspect lines: promo table ANTI flag = {extra}, flag ANTI promo table = {lost}, different GHS = {money}",
        flush=True,
    )
    if extra or lost or money:
        raise AssertionError(
            "suspect_unrecorded_discount in curated.order_lines and in the promotion table do not agree"
        )
    z = sus.groupBy("promo").agg(
        F.count("*").alias("suspect_unrecorded_discount_lines"),
        total("ghs").alias("suspect_unrecorded_discount_ghs"),
        total("ghs", F.col("status") != "cancelled").alias(
            "suspect_unrecorded_discount_ghs_excl_cancelled"
        ),
    )
    twice = {
        r[0]
        for r in in_slots(
            spark.table(C.table("quarantine.orders")).where(
                "reason = 'superseded_export'"
            ),
            "assigned_ts",
            slot.where("day_off = 0"),
            prod,
        )
        .select("promo")
        .distinct()
        .collect()
    }

    got = {}
    for df in (e, o):
        for r in df.collect():
            got.setdefault((r["promo"], r["day_off"]), {}).update(r.asDict())
    sus_by = {r["promo"]: r.asDict() for r in z.collect()}
    sus.unpersist()
    run.wrote(
        "curated.promo_report",
        C.write(
            spark,
            frame(spark, promos, days, shared, got, sus_by, twice, gaps, ids),
            "curated.promo_report",
            run.run_id,
        ),
    )
    comment(spark)


def ratio(a, b):
    return float(a) / float(b) if b else None


def frame(spark, promos, days, shared, got, sus_by, twice, gaps, ids):
    """Window, baseline and lift. About 660 small rows, so this is plain arithmetic on the driver; every sum was exact (integers and decimals)."""
    cols = C.TABLES["curated.promo_report"][0]
    summed = C.PROMO_COUNTS + C.PROMO_MONEY
    rows = []
    for p in promos:
        code = p["promo_code"]
        val = lambda off, m: got.get((code, off), {}).get(m) or 0
        used = [d for d, why in days[code].items() if d and why is None]
        ok = len(used) >= C.BASELINE_MIN_DAYS
        r = {
            k: p[k]
            for k in (
                "promo_code",
                "promo_name",
                "category",
                "hero_product_id",
                "discount_pct",
                "starts_at",
                "ends_at",
            )
        }
        r |= {
            m: val(0, m)
            for m in summed + ("revenue_ghs_before_corrections", "gift_list_value_ghs")
        }
        base = {m: sum(val(d, m) for d in used) for m in summed}
        for x in ("all", "paid"):
            r[f"view_to_buy_{x}"] = ratio(r[f"purchases_{x}"], r[f"views_{x}"])
            r[f"baseline_view_to_buy_{x}"] = (
                ratio(base[f"purchases_{x}"], base[f"views_{x}"]) if ok else None
            )
        for m in summed:
            r[f"baseline_{m}"] = (
                None
                if not ok
                else base[m] / len(used)
                if m in C.PROMO_COUNTS
                else (Decimal(base[m]) / len(used)).quantize(CENT)
            )
        for m in summed + C.PROMO_RATIOS:  # lift from the unrounded baseline
            b = (
                r[f"baseline_{m}"]
                if m in C.PROMO_RATIOS
                else base[m] / len(used)
                if ok
                else None
            )
            r[f"lift_{m}"] = (
                None if not b or r[m] is None else float(r[m]) / float(b) - 1
            )
        flags = [
            f
            for f, hit in (
                ("window_in_gap", any(overlaps(p["s"], p["e"], *g) for g in gaps)),
                ("comparison_day_in_gap", "coverage_gap" in days[code].values()),
                ("orders_re_exported", code in twice),
            )
            if hit
        ]
        r |= {
            "overlapping_promotions": shared[code],
            "coverage_flag": ",".join(flags) or "ok",
            "baseline_status": "ok" if ok else "baseline_insufficient",
            "baseline_valid_days": len(used),
            "baseline_skipped_days": ",".join(
                f"{d:+d}:{w}" for d, w in sorted(days[code].items()) if w
            )
            or None,
        }
        r |= ids
        r |= {
            k: sus_by.get(code, {}).get(k) or 0
            for k in (
                "suspect_unrecorded_discount_lines",
                "suspect_unrecorded_discount_ghs",
                "suspect_unrecorded_discount_ghs_excl_cancelled",
            )
        }
        rows.append(
            tuple(
                Decimal(r[c]) if t.startswith("decimal") and r[c] is not None else r[c]
                for c, t, _ in cols
            )
        )
    return spark.createDataFrame(
        rows, ", ".join(f"{c} {t}" for c, t, _ in cols)
    ).coalesce(1)


def comment(spark):
    name = C.table("curated.promo_report")
    have = {f.name: f.metadata.get("comment") for f in spark.table(name).schema}
    for c, text in COMMENTS.items():
        if have[c] != text:
            quoted = text.replace("'", "\\'")
            spark.sql(f"ALTER TABLE {name} ALTER COLUMN {c} COMMENT '{quoted}'")


def export(spark):
    """The human-facing copy (D-02)."""
    df = spark.table(C.table("curated.promo_report")).orderBy("starts_at", "promo_code")
    path = f"{C.OUT}/promo_report{'_' + C.PREFIX.strip('_') if C.PREFIX else ''}.csv"
    stamp = [
        F.date_format(c, "yyyy-MM-dd HH:mm").alias(c)
        if t == "timestamp"
        else F.round(c, 4).alias(c)
        if t == "double"
        else F.col(c)
        for c, t in df.dtypes
    ]
    with open(path, "w", newline="") as f:
        csv.writer(f).writerows(
            [df.columns] + [list(r) for r in df.select(stamp).collect()]
        )
    print(f"   {path}", flush=True)


def main():
    with job("promo_table", "full") as run:
        build(run)
        export(run.spark)
    return run


def refresh(spark):
    """Last step of a rebuild or a month run. If it fails, the curated tables are new, the promotion table is the previous one, and the caller fails."""
    try:
        main()
    except Exception as e:
        ok, why = promo_is_current(spark)
        if ok:  # the table was written; only something after it failed, such as the CSV copy
            raise
        raise PromoStale(
            f"promo_stale: {type(e).__name__}: {str(e)[:200]} | {why}"
        ) from e


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--check", action="store_true")
    if not ap.parse_args().check:
        main()
        sys.exit(0)
    s = C.get_spark("promo_is_current")
    good, why = promo_is_current(s)
    print(
        f"   promo_is_current: {'CURRENT' if good else 'STALE'} | {C.table('curated.promo_report')} {why}"
    )
    s.stop()
    sys.exit(0 if good else STALE_EXIT)

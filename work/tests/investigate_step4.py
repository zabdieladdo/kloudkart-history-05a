"""Two leads from tests/acceptance_full.py: the one order in the A5 range (the orders whose clock was corrected, checked there under the label A5) that was not corrected, and the size of suspect_unrecorded_discount.

spark-submit /home/jovyan/work/tests/investigate_step4.py

Read-only. Prints three tables (app orders around 2026-05-01 00:00, the suspect (order, product) groups, and example lines with their purchase events). There is no PASS or FAIL line; the output is read by hand.
"""

import os
import sys

sys.path.insert(
    0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "jobs")
)
import common as C
from curate import purchases
from pyspark.sql import functions as F


def show(title, df, n=20):
    print("   " + title)
    print("   " + " | ".join(df.columns))
    for r in df.limit(n).collect():
        print("   " + " | ".join(str(v) for v in r))


def main():
    spark = C.get_spark("investigate_step4")
    curated_events, order_lines = (
        spark.table(C.table("curated.events")),
        spark.table(C.table("curated.order_lines")),
    )

    purchase_times = (
        curated_events.where(
            "order_id IS NOT NULL AND event_ts >= timestamp'2026-04-30T22:00:00Z' AND event_ts < timestamp'2026-05-01T02:00:00Z'"
        )
        .groupBy("order_id")
        .agg(F.min("event_ts").alias("event_ts"))
    )
    app_orders = (
        order_lines.where("channel = 'app'")
        .join(purchase_times, "order_id")
        .select(
            "order_id",
            "event_ts",
            "order_ts_raw",
            "order_ts",
            "clock_corrected",
            "export_date",
        )
        .distinct()
        .where(
            "event_ts >= timestamp'2026-04-30T23:30:00Z' AND event_ts < timestamp'2026-05-01T00:30:00Z'"
        )
        .orderBy("event_ts")
    )
    show("app orders around 2026-05-01 00:00", app_orders, 60)

    lines_by_product = order_lines.groupBy("order_id", "product_id").agg(
        F.count("*").alias("lines"),
        F.max("promo_code").alias("code_in_group"),
        F.sum(F.col("suspect_unrecorded_discount").cast("int")).alias("suspects"),
        F.countDistinct("unit_price_ghs").alias("prices"),
        F.sum("suspect_unrecorded_discount_ghs").alias("ghs"),
    )
    purchase_events = (
        purchases(spark)
        .where("event_type = 'purchase'")
        .groupBy("order_id", "product_id")
        .agg(
            F.count("*").alias("events"),
            F.countDistinct("event_price").alias("event_prices"),
        )
    )
    suspect_groups = lines_by_product.where("suspects > 0").join(
        purchase_events, ["order_id", "product_id"]
    )
    show(
        "suspect groups (order, product): does another line of the group carry a code?",
        suspect_groups.groupBy(
            F.col("code_in_group").isNotNull().alias("code_in_group"),
            F.when(F.col("lines") == 1, "1").otherwise("2+").alias("lines_in_group"),
            (F.col("event_prices") > 1).alias("several_event_prices"),
        )
        .agg(
            F.count("*").alias("groups"),
            F.sum("lines").alias("lines"),
            F.sum("suspects").alias("suspect_lines"),
            F.sum("events").alias("events"),
            F.sum("ghs").alias("ghs"),
        )
        .orderBy("code_in_group", "lines_in_group"),
    )
    examples = (
        suspect_groups.where("code_in_group IS NOT NULL OR event_prices > 1")
        .select("order_id", "product_id")
        .orderBy("order_id")
        .limit(3)
    )
    show(
        "example lines",
        order_lines.join(F.broadcast(examples), ["order_id", "product_id"])
        .select(
            "order_id",
            "line_no",
            "product_id",
            "quantity",
            "unit_price_ghs",
            "discount_ghs",
            "promo_code",
            "suspect_unrecorded_discount",
        )
        .orderBy("order_id", "line_no"),
    )
    show(
        "their purchase events",
        curated_events.where("event_type = 'purchase'")
        .join(F.broadcast(examples), ["order_id", "product_id"])
        .select("order_id", "product_id", "event_id", "event_ts", "price_ghs")
        .orderBy("order_id", "event_id"),
    )
    spark.stop()


if __name__ == "__main__":
    main()

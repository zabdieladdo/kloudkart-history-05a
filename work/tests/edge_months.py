"""Orders whose month differs from the month of their purchase event, per channel. Used to pick an edge month for the month = full rebuild check.

spark-submit /home/jovyan/work/tests/edge_months.py

Read-only. Prints one count line, one line saying how many of those orders have lines in more than one channel, then one line per order:
order month | channel | corrected | order_id | lines | event time | order time.
There is no PASS or FAIL line: a healthy run ends without an error, and the count line is the result to read.

The per-order columns collapse several lines, so the rule for each is stated here:
  channel    F.min over the order's lines, i.e. the alphabetically first channel. This is the order's channel only if its lines agree; the second printed line counts the orders where they do not.
  corrected  F.max over the lines: true if any line of the order had its clock corrected.
"""

import os
import sys

sys.path.insert(
    0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "jobs")
)
import common as C
from pyspark.sql import functions as F


def month_of(column):
    """Calendar month of a timestamp column, as yyyy-MM text."""
    return F.from_unixtime(F.unix_seconds(column), "yyyy-MM")


def main():
    spark = C.get_spark("edge_months")
    event_times = (
        spark.table(C.table("curated.events"))
        .where("order_id IS NOT NULL")
        .groupBy("order_id")
        .agg(F.min("event_ts").alias("ets"))
    )
    order_totals = (
        spark.table(C.table("curated.order_lines"))
        .groupBy("order_id")
        .agg(
            F.min("order_ts").alias("ots"),
            F.min("channel").alias("channel"),
            F.countDistinct("channel").alias("channels"),
            F.max("clock_corrected").alias("corrected"),
            F.count("*").alias("lines"),
        )
    )
    edge_orders = (
        order_totals.join(event_times, "order_id")
        .where(month_of("ots") != month_of("ets"))
        .orderBy("ots")
        .collect()
    )
    print(
        f"   {C.table('curated.order_lines')} orders in a later month than their purchase event in {C.table('curated.events')}: {len(edge_orders)}"
    )
    mixed = sum(1 for r in edge_orders if r["channels"] > 1)
    print(f"   of these, orders whose lines carry more than one channel: {mixed}")
    for r in edge_orders:
        print(
            f"   {r['ots']:%Y-%m} | {r['channel']} | corrected={r['corrected']} | {r['order_id']} | lines {r['lines']} | event {r['ets']} | order {r['ots']}"
        )
    spark.stop()


if __name__ == "__main__":
    main()

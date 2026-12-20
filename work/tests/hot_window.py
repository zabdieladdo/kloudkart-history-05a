"""Step 6c: does a day layout on the last 90 days of order lines help? Scratch copies only, in lake.scratch; the real tables are only read.

  spark-submit .../hot_window.py setup          copies: order_lines_month (month layout) and order_lines_hot (2026-07-03 to 2026-09-30 by month and day)
  spark-submit .../hot_window.py query month    one timed query, prints what it read; measure.py runs it cold and warm
  spark-submit .../hot_window.py compare        both layouts and the real table give the same answers
  spark-submit .../hot_window.py drop

Category is not a column of order_lines: it comes from a broadcast join to lake.curated.products on product_id.
"""

import os
import sys
import threading
import time

sys.path.insert(
    0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "jobs")
)
import common as C
from ledger import acquire, release
from pyspark.sql import functions as F

REAL, NS = "lake.curated.order_lines", "lake.scratch"
T = {"month": f"{NS}.order_lines_month", "hot": f"{NS}.order_lines_hot"}
HOT = (
    "2026-07-03",
    "2026-10-01",
)  # the last 90 days of the data: 2026-07-03 to 2026-09-30
SMALL = 1_000_000  # bytes; a file below this counts as small here


def ts(d):
    return f"timestamp'{d}T00:00:00Z'"


CG = "/sys/fs/cgroup"


def query(table, lo, hi):
    """By day and by category: lines, orders and revenue, cancelled lines excluded."""
    return f"""SELECT to_date(o.order_ts) AS day, p.category, count(*) AS order_lines, count(DISTINCT o.order_id) AS orders, sum(o.revenue_ghs) AS revenue_ghs
               FROM {table} o JOIN (SELECT /*+ BROADCAST */ product_id, category FROM lake.curated.products) p ON o.product_id = p.product_id
               WHERE o.order_ts >= {ts(lo)} AND o.order_ts < {ts(hi)} AND o.status <> 'cancelled' GROUP BY 1, 2 ORDER BY 1, 2"""


def cg(name, key=None):
    text = open(f"{CG}/{name}").read()
    return (
        int(text)
        if key is None
        else int(dict(x.split() for x in text.splitlines())[key])
    )


def setup(spark):
    body = ", ".join(
        f"{n} {t}{'' if null else ' NOT NULL'}"
        for n, t, null in C.TABLES["curated.order_lines"][0]
    )
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NS}")
    for t in T.values():
        spark.sql(
            f"CREATE TABLE {t} ({body}) USING iceberg PARTITIONED BY (months(order_ts)) TBLPROPERTIES ('format-version'='2')"
        )
        spark.sql(
            f"ALTER TABLE {t} WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY order_ts, order_id, line_no"
        )
    spark.sql(f"INSERT INTO {T['month']} SELECT * FROM {REAL}")
    spark.sql(
        f"INSERT INTO {T['hot']} SELECT * FROM {REAL} WHERE order_ts < {ts(HOT[0])}"
    )
    spark.sql(f"ALTER TABLE {T['hot']} ADD PARTITION FIELD day(order_ts)")
    spark.sql(
        f"INSERT INTO {T['hot']} SELECT * FROM {REAL} WHERE order_ts >= {ts(HOT[0])}"
    )
    for k, t in T.items():
        r = spark.sql(
            f"SELECT count(*), count_if(file_size_in_bytes < {SMALL}), sum(file_size_in_bytes), min(file_size_in_bytes), max(file_size_in_bytes) FROM {t}.files"
        ).first()
        print(
            f"   COPY {k} | {t} | {r[0]} files, {r[1]} under 1 MB | {r[2]:,} bytes | smallest {r[3]:,} | largest {r[4]:,}"
        )


def timed(spark, kind):
    t, seen, stop = T[kind], [], threading.Event()
    pid = spark._jvm.java.lang.ProcessHandle.current().pid()

    def io():
        return {
            k: int(v)
            for k, v in (
                x.split(": ") for x in open(f"/proc/{pid}/io").read().splitlines()
            )
        }

    def watch():
        while not stop.is_set():
            seen.append(cg("memory.current") - cg("memory.stat", "inactive_file"))
            time.sleep(0.05)

    th = threading.Thread(target=watch)
    th.start()
    io0, cpu0, t0 = io(), cg("cpu.stat", "usage_usec"), time.time()
    rows = spark.sql(query(t, *HOT)).collect()
    secs, cpu, io1 = time.time() - t0, cg("cpu.stat", "usage_usec") - cpu0, io()
    stop.set()
    th.join()
    print(f"[TIME] outer hot_window_{kind} work_seconds={secs:.2f}")
    planned = spark.sql(f"""SELECT count(*), sum(file_size_in_bytes), count_if(file_size_in_bytes < {SMALL}) FROM {t}.files
                            WHERE readable_metrics.order_ts.upper_bound >= {ts(HOT[0])} AND readable_metrics.order_ts.lower_bound < {ts(HOT[1])}""").first()
    real = spark.sql(
        f"SELECT count(DISTINCT _file) FROM {t} WHERE order_ts >= {ts(HOT[0])} AND order_ts < {ts(HOT[1])}"
    ).first()[0]
    print(
        f"   QUERY {kind} | {secs:.2f} s | rows {len(rows)} | files scanned {planned[0]} (with matching rows {real}), {planned[2]} under 1 MB, {planned[1]:,} bytes in them | read by the JVM {io1['rchar'] - io0['rchar']:,} bytes, "
        f"from disk {io1['read_bytes'] - io0['read_bytes']:,} | CPU {100 * cpu / 1e6 / secs:.0f}% ({cpu / 1e6:.1f} core-s) | peak memory {max(seen) / 1048576:,.0f} MiB"
    )


def compare(spark):
    bad = 0

    def check(what, ok):
        nonlocal bad
        bad += not ok
        print(f"   {'PASS' if ok else 'FAIL'} | {what}", flush=True)

    h = {t: C.content_hash(spark.table(t)) for t in (REAL, *T.values())}
    check(
        f"all rows, content hash: {REAL} = {T['month']} = {T['hot']} ({h[REAL]})",
        len(set(h.values())) == 1,
    )
    for what, t, lo, hi in (
        (
            "2026-02-15 to 2026-04-15: month, day (March), month again",
            REAL,
            "2026-02-15",
            "2026-04-16",
        ),
        (
            "2026-06-15 to 2026-07-20: month, then day from 07-03",
            T["hot"],
            "2026-06-15",
            "2026-07-21",
        ),
        ("the 90 days", T["hot"], *HOT),
    ):
        a, b = (
            sorted(map(tuple, spark.sql(query(x, lo, hi)).collect()))
            for x in (t, T["month"])
        )
        check(
            f"{what}: {t} = {T['month']}, {len(a)} result rows, {sum(r[2] for r in a):,} lines, {sum(r[4] for r in a):,} GHS",
            a == b and len(a) > 0,
        )
    for t in (REAL, T["hot"]):
        f = spark.table(f"{t}.files").where("content = 0")
        r = f.agg(F.count("*"), F.count("partition.order_ts_day")).first()
        mixed = (
            f.groupBy((F.col("spec_id")).alias("spec"))
            .agg(F.count("*"), F.count("partition.order_ts_day"))
            .orderBy("spec")
            .collect()
        )
        check(
            f"{t}: {r[0] - r[1]} older files show null for order_ts_day, {r[1]} newer files show a date",
            all(x[2] in (0, x[1]) for x in mixed) and 0 < r[1] < r[0],
        )
    return bad


cmd = sys.argv[1]
spark = C.get_spark(f"hot_window_{cmd}")
bad = 0
if cmd in ("setup", "drop"):
    me = C.new_run_id("hot_window")
    acquire(me)
    try:
        if cmd == "setup":
            setup(spark)
        else:
            for t in T.values():
                spark.sql(f"DROP TABLE IF EXISTS {t} PURGE")
            spark.sql(f"DROP NAMESPACE {NS}")
            print(
                "   namespaces left:",
                [r[0] for r in spark.sql("SHOW NAMESPACES IN lake").collect()],
            )
    finally:
        release(me)
elif cmd == "query":
    timed(spark, sys.argv[2])
else:
    bad = compare(spark)
spark.stop()
sys.exit(bool(bad))

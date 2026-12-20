"""read_tests8.py - Lab 05A: how many order lines were bought at the promo price with no discount recorded? READ-ONLY on raw data and on the lake.
Run: docker compose exec -T spark spark-submit /home/jovyan/work/diagnosis/read_tests8.py

Unit: one ORDER LINE (order_id, line_no), latest export only.
A line counts when all four hold:
  1. promo_code is null, discount_ghs = 0, unit_price_ghs > 0;
  2. at least one purchase event has the same order_id and product_id (events carry no line_no, so the match is per order and product);
  3. that event falls inside a promotion window (start <= event_ts < end) of the product's category or of ALL;
  4. its price is within 0.02 GHS of unit_price_ghs x (1 - discount_pct / 100).

Method A  the pipeline: lake.curated.order_lines.suspect_unrecorded_discount.
Method B  raw files only, no line matching: per order and product, purchase events at the promo price MINUS paid lines that carry a promo code or discount
          (a FREEGIFT line has price 0 and is not such a line).
Method B2 as B, but once one purchase of the order and product is inside the window, its purchases at the same price seconds outside count too.
Method X  X6 of read_tests6.py, rebuilt on the raw files: counts EVENTS, and skips an order+product when ANY of its lines has a code.
"""

import os
import sys

sys.path.insert(
    0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "jobs")
)
from pyspark.sql import SparkSession

DATA = os.environ.get("KK_DATA") or os.environ.get("DATA", "/home/jovyan/data/history")
NS = os.environ.get("KK_NS_PREFIX", "")
V1_LAST_EXPORT = "2025-07-02"  # customer_id is a number up to here; not used below, so the two layouts are simply unioned
TOL = 0.02  # GHS, as X6 and common.PRICE_TOL_GHS
X6_BELOW = 0.006  # GHS, X6's "priced below the line"
N = 5

spark = (
    SparkSession.builder.appName("read_tests8")
    .config("spark.sql.session.timeZone", "Etc/UTC")
    .config("spark.sql.parquet.inferTimestampNTZ.enabled", "true")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
q = spark.sql


def show(title, sql, n=40):
    df = q(sql)
    print("\n   " + title + "\n   " + " | ".join(df.columns), flush=True)
    for r in df.limit(n).collect():
        print("   " + " | ".join(str(v) for v in r), flush=True)


# ---------- raw files ----------
EV = "event_id string, product_id int, event_type string, {}, order_id string"
spark.read.schema(EV.format("event_ts timestamp_ntz, price_ghs double")).parquet(
    f"{DATA}/clickstream/year=*/month=*"
).createOrReplaceTempView("old_ev")
spark.read.schema(EV.format("event_ts timestamp, price_pesewas long")).parquet(
    f"{DATA}/clickstream/ingest_date=*"
).createOrReplaceTempView("new_ev")
(
    spark.read.schema(
        "order_id string, line_no int, product_id int, quantity int, unit_price_ghs decimal(12,2), discount_ghs decimal(12,2), promo_code string, exported_at timestamp_ntz"
    )
    .parquet(f"{DATA}/orders/export_date=*")
    .createOrReplaceTempView("raw_lines")
)
spark.read.parquet(f"{DATA}/reference/products.parquet").createOrReplaceTempView(
    "products"
)
(
    spark.read.option("header", True)
    .csv(f"{DATA}/reference/promotions.csv")
    .createOrReplaceTempView("promos_csv")
)
q(
    "CREATE OR REPLACE TEMP VIEW promos AS SELECT promo_code AS pcode, category AS pcat, CAST(discount_pct AS INT) AS pct, to_timestamp(starts_at_local, 'yyyy-MM-dd HH:mm') AS s, "
    "to_timestamp(ends_at_local, 'yyyy-MM-dd HH:mm') AS e FROM promos_csv"
)
q(
    "CREATE OR REPLACE TEMP VIEW ev AS SELECT event_id, any_value(order_id) AS order_id, any_value(product_id) AS product_id, any_value(event_ts) AS event_ts, any_value(price) AS price FROM ("
    "SELECT event_id, order_id, product_id, CAST(event_ts AS TIMESTAMP) AS event_ts, CAST(price_ghs AS DECIMAL(12,2)) AS price FROM old_ev WHERE event_type = 'purchase' "
    "UNION ALL SELECT event_id, order_id, product_id, event_ts, CAST(price_pesewas / 100 AS DECIMAL(12,2)) FROM new_ev WHERE event_type = 'purchase') GROUP BY event_id"
)
q(
    "CREATE OR REPLACE TEMP VIEW ln AS SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY order_id, line_no ORDER BY exported_at DESC) AS rn FROM raw_lines) WHERE rn = 1"
)
q(
    "CACHE TABLE g AS SELECT order_id, product_id, count(*) AS lines, count(DISTINCT unit_price_ghs) AS prices, max(unit_price_ghs) AS up, max(promo_code) AS any_code, "
    "count_if(unit_price_ghs > 0 AND (promo_code IS NOT NULL OR discount_ghs > 0)) AS lines_recorded, count_if(promo_code IS NULL AND discount_ghs = 0 AND unit_price_ghs > 0) AS lines_blank, "
    "sum(CASE WHEN promo_code IS NULL AND discount_ghs = 0 THEN quantity * unit_price_ghs END) AS blank_gross FROM ln GROUP BY order_id, product_id"
)
# One row per purchase event; `best` = the promotion whose promised price the event shows, if any.
q(f"""CACHE TABLE e1 AS SELECT ev.event_id, any_value(ev.order_id) AS order_id, any_value(ev.product_id) AS product_id, any_value(ev.event_ts) AS event_ts, any_value(ev.price) AS price,
      any_value(g.up) AS up, count(p.pcode) AS windows, max(CASE WHEN ev.price > 0 AND abs(ev.price - g.up * (1 - p.pct / 100)) < {TOL} THEN p.pcode END) AS best,
      max(CASE WHEN ev.price > 0 AND abs(ev.price - g.up * (1 - p.pct / 100)) < {TOL} THEN p.pct END) AS best_pct
      FROM ev JOIN g ON ev.order_id = g.order_id AND ev.product_id = g.product_id JOIN products pr ON pr.product_id = ev.product_id
      LEFT JOIN promos p ON ev.event_ts >= p.s AND ev.event_ts < p.e AND (p.pcat = 'ALL' OR p.pcat = pr.category) GROUP BY ev.event_id""")
q(f"""CACHE TABLE m AS SELECT g.*, coalesce(e.events, 0) AS events, coalesce(e.at_promo, 0) AS at_promo, e.pct,
      greatest(coalesce(e.at_promo, 0) - g.lines_recorded, 0) AS missing_b,
      CASE WHEN e.at_promo > 0 THEN greatest(e.same_price - g.lines_recorded, 0) ELSE 0 END AS missing_b2, coalesce(e.below, 0) AS below,
      CASE WHEN g.any_code IS NULL THEN coalesce(e.x6, 0) ELSE 0 END AS x6, coalesce(c.suspects, 0) AS suspects, coalesce(c.ghs, 0) AS ghs
      FROM g LEFT JOIN (SELECT order_id, product_id, count(*) AS events, count(best) AS at_promo, max(best_pct) AS pct, count_if(price < up - {X6_BELOW} AND price > 0) AS below,
                               count_if(abs(price - up * (1 - grp_pct / 100)) < {TOL}) AS same_price,
                               sum(CASE WHEN price < up - {X6_BELOW} THEN windows END) AS x6 FROM (SELECT *, max(best_pct) OVER (PARTITION BY order_id, product_id) AS grp_pct FROM e1) GROUP BY order_id, product_id) e USING (order_id, product_id)
      LEFT JOIN (SELECT order_id, product_id, count(*) AS suspects, sum(suspect_unrecorded_discount_ghs) AS ghs FROM lake.{NS}curated.order_lines
                 WHERE suspect_unrecorded_discount GROUP BY order_id, product_id) c USING (order_id, product_id)""")

show(
    "Inputs, raw files after removing repeats",
    "SELECT (SELECT count(*) FROM ln) AS order_lines, (SELECT count(*) FROM ev) AS purchase_events, (SELECT count(*) FROM e1) AS events_with_a_line, "
    "count(*) AS order_product_groups, count_if(events <> lines) AS groups_where_events_differ_from_lines, count_if(prices > 1 AND at_promo > 0) AS promo_groups_with_several_unit_prices FROM m",
)
show(
    "The three counts",
    "SELECT sum(suspects) AS method_A_lines, sum(missing_b) AS method_B_lines, sum(missing_b2) AS method_B2_lines, sum(x6) AS method_X_events, sum(ghs) AS method_A_ghs, "
    "round(sum(CASE WHEN missing_b > 0 THEN blank_gross * pct / 100 END), 2) AS method_B_ghs, count_if(suspects > 0) AS groups_A, count_if(missing_b > 0) AS groups_B, "
    "count_if(suspects <> missing_b) AS groups_where_A_and_B_differ, count_if(suspects <> missing_b2) AS groups_where_A_and_B2_differ FROM m",
)
show(
    "Not counted by A: blank lines whose purchases are below the unit price, but none is inside a matching window",
    "SELECT count(*) AS groups, sum(lines_blank) AS blank_lines, sum(below) AS events FROM m WHERE at_promo = 0 AND below > 0 AND lines_blank > 0",
)
show(
    "Base for a percentage: purchase events priced at the promised price inside a matching window",
    "SELECT sum(at_promo) AS events_at_promo_price, "
    "round(100 * sum(missing_b) / sum(at_promo), 2) AS method_B_pct, sum(CASE WHEN any_code IS NULL THEN at_promo ELSE 0 END) AS in_groups_without_code FROM m",
)
show(
    "Paid purchase events inside any matching window, by how their price compares",
    f"SELECT best IS NOT NULL AS at_promised_price, price < up - {X6_BELOW} AS below_line_price, count(*) AS events FROM e1 "
    "WHERE windows > 0 AND price > 0 GROUP BY 1, 2 ORDER BY 1, 2",
)
CASE = """CASE WHEN x6 = suspects THEN '1 counted by both' WHEN any_code IS NOT NULL AND x6 = 0 THEN '2 added: another line of the same order and product has a code'
          ELSE '3 other difference' END"""
show(
    "Bridge from method X (43,550) to method A (55,371)",
    f"SELECT {CASE} AS bridge, lines_recorded > 0 AS has_recorded_line, count(*) AS groups, sum(x6) AS x_events, sum(suspects) AS a_lines, "
    "sum(missing_b) AS b_lines, sum(suspects) - sum(x6) AS added, sum(ghs) AS a_ghs FROM m WHERE x6 > 0 OR suspects > 0 OR missing_b > 0 GROUP BY 1, 2 ORDER BY 1, 2",
)
LINES = (
    "ln.order_id, ln.line_no, ln.product_id, ln.quantity, ln.unit_price_ghs, ln.discount_ghs, ln.promo_code, coalesce(c.suspect_unrecorded_discount, false) AS counted_in_A, m.lines, m.lines_recorded, "
    "m.at_promo, x.ev_prices, x.ev_times, x.promo"
)
FROM = (
    f"FROM ln JOIN pick USING (order_id, product_id) JOIN m USING (order_id, product_id) LEFT JOIN lake.{NS}curated.order_lines c ON c.order_id = ln.order_id AND c.line_no = ln.line_no "
    "LEFT JOIN (SELECT order_id, product_id, concat_ws(',', sort_array(collect_list(price))) AS ev_prices, concat_ws(',', sort_array(collect_list(date_format(event_ts, 'yyyy-MM-dd HH:mm:ss')))) AS ev_times, "
    "max(best) AS promo FROM e1 GROUP BY order_id, product_id) x ON x.order_id = ln.order_id AND x.product_id = ln.product_id"
)
for label, cond, only in (
    (
        "1a, counted by both, one line of the product in the order",
        f"({CASE}) LIKE '1%' AND suspects > 0 AND lines = 1",
        "c.suspect_unrecorded_discount",
    ),
    (
        "1b, counted by both, several lines of the product, none with a code",
        f"({CASE}) LIKE '1%' AND suspects > 0 AND lines > 1",
        "c.suspect_unrecorded_discount",
    ),
    (
        "2, added: counted line, its sibling line has the code",
        f"({CASE}) LIKE '2%' AND suspects > 0",
        "c.suspect_unrecorded_discount",
    ),
    (
        "2, the coded sibling lines of the same orders, not counted",
        f"({CASE}) LIKE '2%' AND suspects > 0",
        "NOT c.suspect_unrecorded_discount",
    ),
    ("3, other differences between X and A, every line", f"({CASE}) LIKE '3%'", "true"),
    ("4, A and B differ, every line", "suspects <> missing_b", "true"),
    ("5, A and B2 differ, every line", "suspects <> missing_b2", "true"),
):
    q(
        f"CREATE OR REPLACE TEMP VIEW pick AS SELECT order_id, product_id FROM m WHERE {cond} ORDER BY xxhash64(order_id, product_id) LIMIT {N}"
    )
    many = label[0] in "345"
    show(
        f"CASE {label}",
        f"SELECT {LINES} {FROM} WHERE {only} ORDER BY ln.order_id, ln.line_no",
        40 if many else N,
    )
spark.stop()

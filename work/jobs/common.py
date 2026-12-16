"""Shared settings, schemas, table contracts and helpers for the Lab 05A pipeline.

Decisions referenced as D-xx are in docs/_local/stage2_locked_decisions.md and decisions/ADR-00x.
Everything that depends on time is written with explicit UTC, so results do not depend on the session timezone.
"""

import datetime as dt
import os
import uuid

from pyspark.sql import DataFrame, SparkSession, functions as F

# ---------- locations ----------
DATA = os.environ.get("KK_DATA", "/home/jovyan/data/history")
CATALOG = "lake"  # defined in spark-defaults.conf
PREFIX = os.environ.get(
    "KK_NS_PREFIX", ""
)  # e.g. "dev_" keeps test runs away from the real tables
SESSION_TZ = os.environ.get(
    "KK_SESSION_TZ", "Etc/UTC"
)  # overridden only by the timezone test (A14)
LAKE_ROOT = "/home/jovyan/lake"
OUT = "/home/jovyan/work/out"

# ---------- decisions as constants ----------
WINDOW_START = dt.date(2024, 10, 1)  # inclusive, UTC (D-06)
WINDOW_END = dt.date(2026, 10, 1)  # exclusive, UTC (D-06)
V1_LAST_EXPORT = dt.date(2025, 7, 2)  # last export with customer_id as int64 (ADR-002)
SHIFT_S = 3600  # app clock error in seconds (D-07)
NORMAL_MIN_S, NORMAL_MAX_S = 5, 59  # normal order_ts minus purchase event time (D-07)
LATE_DAYS = 7  # latest observed ingest lag (X4)
EDGE_DAYS = 1  # margin read either side of a month for the clock step
GIFT_CODE = "FREEGIFT"  # D-11
# Bulk buyer, ADR-005 decision 4: a customer is bulk when at least BULK_MIN_LINES of its curated order lines have BULK_LINE_QTY or more
# units. These two are the only place the rule is set. Only a full rebuild applies it (curated.bulk_customers); a month run reads the result.
BULK_LINE_QTY = 50
BULK_MIN_LINES = 100
PRICE_TOL_GHS = 0.02  # event price vs promised price, same tolerance as X6 (D-14)
PESEWAS_PER_CEDI = 100
# Promotion table, D-16 and ADR-005 decision 6.
BASELINE_OFFSETS = (
    -28,
    -21,
    -14,
    -7,
    7,
    14,
    21,
    28,
)  # comparison days: same weekday, same hours
BASELINE_MIN_DAYS = 4  # fewer valid days than this: baseline_insufficient
# 12 h. Longest normal silence in the full history is 41 min; any value from 41 min to 46 h finds the same single gap (46.68 h events, 48.01 h order
# lines). The dev copy's 8.4 h silence is why a tighter value was not chosen. Weakness: an outage shorter than 12 h, including one inside a promotion
# window, is not flagged. Comparison days that overlap a detected gap are skipped; a gap inside the promotion's own window is flagged window_in_gap
# only. Change if the client defines a maximum acceptable outage.
COVERAGE_GAP_MIN_S = 12 * 3600
BROADCAST_MAX_ROWS = 2_000_000  # only broadcast a duplicate list below this size
INGEST_TASK_BYTES = 64 * 1024 * 1024  # raw events: most input one task reads
INGEST_OPEN_COST_BYTES = (
    256 * 1024
)  # raw events: files average about 160 KB, so the 4 MB default would make far too many tasks
EVENT_TYPE_MAP = {
    "page_view": "page_view",
    "view": "page_view",
    "cart_add": "cart_add",
    "add_to_cart": "cart_add",
    "purchase": "purchase",
    "search": "search",
    "wishlist": "wishlist",
}  # D-10, the one mapping table

# ---------- source schemas, one per layout (D-01) ----------
_ORDERS = [
    ("order_id", "string"),
    ("line_no", "int"),
    ("customer_id", "{cid}"),
    ("product_id", "int"),
    ("quantity", "int"),
    ("unit_price_ghs", "decimal(12,2)"),
    ("discount_ghs", "decimal(12,2)"),
    ("promo_code", "string"),
    ("order_ts", "timestamp_ntz"),
    ("channel", "string"),
    ("city", "string"),
    ("status", "string"),
    ("exported_at", "timestamp_ntz"),
]
_EVENT_HEAD = [
    ("event_id", "string"),
    ("session_id", "string"),
    ("customer_id", "bigint"),
    ("product_id", "int"),
    ("event_type", "string"),
]
_EVENT_TAIL = [
    ("device", "string"),
    ("city", "string"),
    ("referrer", "string"),
    ("order_id", "string"),
]
SOURCE = {
    "orders_v1": [(n, t.format(cid="bigint")) for n, t in _ORDERS],
    "orders_v2": [(n, t.format(cid="string")) for n, t in _ORDERS],
    "events_old": _EVENT_HEAD
    + [("event_ts", "timestamp_ntz"), ("price_ghs", "double")]
    + _EVENT_TAIL,
    "events_new": _EVENT_HEAD
    + [("event_ts", "timestamp"), ("price_pesewas", "bigint")]
    + _EVENT_TAIL
    + [("app_version", "string")],
    "products": [
        ("product_id", "int"),
        ("product_name", "string"),
        ("category", "string"),
        ("subcategory", "string"),
        ("brand", "string"),
        ("list_price_ghs", "decimal(12,2)"),
        ("launched_on", "date"),
    ],
    "promotions": [
        ("promo_code", "string"),
        ("promo_name", "string"),
        ("category", "string"),
        ("hero_product_id", "int"),
        ("discount_pct", "int"),
        ("starts_at_local", "string"),
        ("ends_at_local", "string"),
    ],
    "corrections": [
        ("order_id", "string"),
        ("line_no", "int"),
        ("correct_discount_ghs", "decimal(12,2)"),
        ("reason", "string"),
        ("raised_on", "date"),
    ],
}


def ddl(cols):
    return ", ".join(f"{n} {t}" for n, t in cols)


# ---------- table contracts: (column, type, nullable) ----------
def _c(spec):
    out = []
    for line in spec.strip().splitlines():
        for item in line.split(";"):
            item = item.strip()
            if item:
                name, typ = item.rstrip("!").split(" ", 1)
                out.append((name, typ.strip(), not item.endswith("!")))
    return out


_SRC = "src_file string!; src_row bigint!"
_RAW_ORDERS = f"""
order_id string!; line_no int!; customer_id_raw string; product_id int; quantity int; unit_price_ghs decimal(12,2)
discount_ghs decimal(12,2); promo_code string; order_ts timestamp; channel string; city string; status string
exported_at timestamp; export_date date!; era string!; {_SRC}"""
_RAW_EVENTS = f"""
event_id string; session_id string; customer_id bigint; product_id int; event_type string; event_ts timestamp
price_ghs double; price_pesewas bigint; device string; city string; referrer string; order_id string; app_version string
layout string!; src_month string!; ingest_date date; {_SRC}"""
_Q = "reason string!; run_id string!; quarantined_at timestamp!"
_RAW_CORR = f"order_id string!; line_no int!; correct_discount_ghs decimal(12,2)!; reason string; raised_on date; {_SRC}"
_RAW_PROMO = "promo_code string!; promo_name string; category string!; hero_product_id int; discount_pct int!; starts_at_local string!; ends_at_local string!"
_PRODUCTS = "product_id int!; product_name string; category string!; subcategory string; brand string; list_price_ghs decimal(12,2); launched_on date"

# Every metric below also has a baseline_ (mean per valid comparison day) and a lift_ (window / baseline - 1) column.
PROMO_COUNTS = (
    "views_all",
    "views_paid",
    "cart_adds_all",
    "cart_adds_paid",
    "purchases_all",
    "purchases_paid",
    "orders",
    "orders_paid",
)
PROMO_MONEY = tuple(
    m + x
    for m in (
        "revenue_ghs_provisional",
        "revenue_delivered_only",
        "revenue_excl_returned",
    )
    for x in ("", "_ex_bulk")
)
PROMO_RATIOS = ("view_to_buy_all", "view_to_buy_paid")
PROMO_REPORT = "\n".join(
    [
        "promo_code string!; promo_name string; category string!; hero_product_id int; discount_pct int!; starts_at timestamp!; ends_at timestamp!; overlapping_promotions int!"
    ]
    + [f"{m} bigint!" for m in PROMO_COUNTS]
    + [f"{m} decimal(18,2)!" for m in PROMO_MONEY]
    + [f"{m} double" for m in PROMO_RATIOS]
    + [
        "revenue_ghs_before_corrections decimal(18,2)!; gift_list_value_ghs decimal(18,2)!; suspect_unrecorded_discount_lines bigint!",
        "suspect_unrecorded_discount_ghs decimal(18,2)!; suspect_unrecorded_discount_ghs_excl_cancelled decimal(18,2)!",
        "coverage_flag string!; baseline_status string!; baseline_valid_days int!; baseline_skipped_days string",
    ]
    + [f"baseline_{m} double" for m in PROMO_COUNTS]
    + [f"baseline_{m} decimal(18,2)" for m in PROMO_MONEY]
    + [f"baseline_{m} double" for m in PROMO_RATIOS]
    + [f"lift_{m} double" for m in PROMO_COUNTS + PROMO_MONEY + PROMO_RATIOS]
    + ["events_snapshot_id bigint; order_lines_snapshot_id bigint"]
)
RUN_COLS = (
    "run_id",
    "quarantined_at",
    "events_snapshot_id",
    "order_lines_snapshot_id",
)  # say which run wrote a row, not what it holds: left out of content hashes

TABLES = {  # name: (contract, partition clause, local sort clause)
    "raw.orders": (_c(_RAW_ORDERS + "; run_id string!"), "export_date", "order_ts"),
    "raw.events": (
        _c(_RAW_EVENTS + "; run_id string!"),
        "layout, src_month",
        "ingest_date",
    ),
    "raw.corrections": (_c(_RAW_CORR + "; run_id string!"), None, None),
    "raw.promotions": (_c(_RAW_PROMO + "; run_id string!"), None, None),
    "raw.products": (_c(_PRODUCTS + "; run_id string!"), None, None),
    "curated.order_lines": (
        _c("""
        order_id string!; line_no int!; customer_id bigint!; customer_id_raw string!; product_id int!; quantity int!
        unit_price_ghs decimal(12,2)!; discount_ghs decimal(12,2)!; discount_ghs_original decimal(12,2)!; revenue_ghs decimal(18,2)!
        promo_code string; order_ts timestamp!; order_ts_raw timestamp!; clock_corrected boolean!; clock_unverified boolean!
        channel string!; city string; status string!; is_gift_line boolean!; is_bulk_customer boolean!; before_launch boolean!
        suspect_unrecorded_discount boolean!; suspect_unrecorded_discount_ghs decimal(18,2)!
        exported_at timestamp!; export_date date!; src_file string!; correction_reason string"""),
        "months(order_ts)",
        "order_ts, order_id, line_no",
    ),
    "curated.events": (
        _c("""
        event_id string!; session_id string; customer_id bigint; product_id int; event_type string!; event_ts timestamp!
        price_ghs decimal(12,2); is_gift_event boolean!; device string; city string; referrer string; order_id string
        app_version string; layout string!; ingest_date date"""),
        "months(event_ts)",
        "event_ts, event_id",
    ),
    "curated.bulk_customers": (
        _c("customer_id bigint!; bulk_lines bigint!; min_qty int!; min_lines int!"),
        None,
        None,
    ),
    "curated.corrections_applied": (
        _c("""
        order_id string!; line_no int!; order_ts timestamp!; discount_ghs_original decimal(12,2)!; correct_discount_ghs decimal(12,2)!
        reason string; raised_on date"""),
        "months(order_ts)",
        "order_id, line_no",
    ),
    "curated.promotions": (
        _c("""promo_code string!; promo_name string; category string!; hero_product_id int; discount_pct int!
        starts_at timestamp!; ends_at timestamp!"""),
        None,
        None,
    ),
    "curated.products": (_c(_PRODUCTS), None, None),
    "curated.promo_report": (_c(PROMO_REPORT), None, None),
    "quarantine.orders": (
        _c(_RAW_ORDERS + "; assigned_ts timestamp!; " + _Q),
        "months(assigned_ts)",
        "order_id, line_no",
    ),
    "quarantine.events": (_c(_RAW_EVENTS + "; " + _Q), "months(event_ts)", "event_id"),
    "quarantine.corrections": (
        _c(_RAW_CORR.replace("reason string", "correction_reason string") + "; " + _Q),
        None,
        None,
    ),
    "quarantine.source_files": (
        _c("src_file string!; contract string!; detail string!; " + _Q),
        None,
        None,
    ),
    "quarantine.reference_lines": (
        _c("src_file string!; raw_line string; " + _Q),
        None,
        None,
    ),
    "ops.coverage_gaps": (
        _c(
            "source_table string!; gap_start timestamp!; gap_end timestamp!; hours decimal(9,2)!; status string!; note string"
        ),
        None,
        None,
    ),
    "ops.run_ledger": (
        _c("""run_id string!; job string!; args string; started_at timestamp!; ended_at timestamp; status string!
        rows_in bigint; rows_out bigint; rows_quarantined bigint; snapshot_ids string; error string"""),
        None,
        None,
    ),
}


NOTES = {  # table comments
    "quarantine.source_files": "Source files whose schema broke the contract. Written by schema_contract.check_files, which then stops the ingest. Empty means no file has drifted.",
}


def table(name):
    ns, t = name.split(".")
    return f"{CATALOG}.{PREFIX}{ns}.{t}"


# ---------- session ----------
def get_spark(app):
    spark = (
        SparkSession.builder.appName(app)
        .config("spark.sql.session.timeZone", SESSION_TZ)
        .config("spark.sql.parquet.inferTimestampNTZ.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def new_run_id(job):
    return f"{job}-{dt.datetime.now(dt.timezone.utc):%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:6]}"


def ensure_table(spark, name):
    cols, part, order = TABLES[name]
    ns = name.split(".")[0]
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{PREFIX}{ns}")
    if spark.catalog.tableExists(table(name)):
        return
    body = ", ".join(
        f"{n} {t}{'' if nullable else ' NOT NULL'}" for n, t, nullable in cols
    )
    spark.sql(
        f"CREATE TABLE {table(name)} ({body}) USING iceberg"
        + (f" PARTITIONED BY ({part})" if part else "")
        + (f" COMMENT '{NOTES[name]}'" if name in NOTES else "")
        + " TBLPROPERTIES ('format-version'='2')"
    )
    if order:
        dist = "DISTRIBUTED BY PARTITION " if part else ""
        spark.sql(f"ALTER TABLE {table(name)} WRITE {dist}LOCALLY ORDERED BY {order}")


# ---------- time, independent of the session timezone ----------
def utc(ntz):
    """Zone-less wall-clock column -> instant, read as UTC."""
    return F.expr(
        f"make_timestamp(year({ntz}), month({ntz}), day({ntz}), hour({ntz}), minute({ntz}), extract(SECOND FROM {ntz}), 'UTC')"
    )


def utc_lit(d):
    return F.expr(f"timestamp'{d:%Y-%m-%d}T00:00:00Z'")


def shift_seconds(col, seconds):
    return F.timestamp_micros(
        F.unix_micros(col) - F.lit(1_000_000 * seconds).cast("bigint")
    )


def month_bounds(month):
    lo = dt.datetime.strptime(month, "%Y-%m").date()
    hi = (lo.replace(day=28) + dt.timedelta(days=4)).replace(day=1)
    if not (WINDOW_START <= lo and hi <= WINDOW_END):
        raise ValueError(f"{month} is outside the history window")
    return lo, hi


def between(col, lo, hi):
    return (F.col(col) >= utc_lit(lo)) & (F.col(col) < utc_lit(hi))


# ---------- small helpers ----------
def map_customer_id(raw):
    """'245195' and 'C0245195' -> 245195 (D-03). Anything else -> null, and the caller quarantines it."""
    return F.when(
        F.col(raw).rlike("^C?[0-9]+$"),
        F.regexp_replace(F.col(raw), "^C", "").cast("bigint"),
    )


def rel_path(root_marker):
    """Path below the source folder. Cut by position: a regex split here cost about 3 of every 17 s of the event ingest."""
    m = f"/{root_marker}/"
    return F.expr(
        f"substring(_metadata.file_path, locate('{m}', _metadata.file_path) + {len(m)})"
    )


def content_hash(df: DataFrame, exclude=RUN_COLS):
    """Order-independent fingerprint: (rows, sum of row hashes, xor of row hashes)."""
    h = F.xxhash64(
        *[
            F.coalesce(F.col(c).cast("string"), F.lit("\x00"))
            if t == "string"
            else F.struct(F.col(c))
            for c, t in df.dtypes
            if c not in exclude
        ]
    )
    r = (
        df.select(h.alias("h"))
        .agg(F.count("*"), F.sum(F.col("h").cast("decimal(38,0)")), F.bit_xor("h"))
        .first()
    )
    return f"{r[0]}:{r[1]}:{r[2]}"


def snapshot(spark, name):
    """Current snapshot: id and the counts Iceberg recorded for it."""
    r = spark.sql(
        f"SELECT s.snapshot_id, s.summary FROM {table(name)}.snapshots s JOIN {table(name)}.refs r "
        "ON s.snapshot_id = r.snapshot_id WHERE r.name = 'main'"
    ).first()
    return (None, {}) if r is None else (r[0], r[1])


def partition_fields(spark, name):
    """The transforms new writes use, for example ['months(order_ts)', 'days(order_ts)']. Older files may have another layout."""
    return [
        r[1]
        for r in spark.sql(f"DESCRIBE TABLE {table(name)}").collect()
        if r[0].startswith("Part ")
    ]


def write(spark, df, name, run_id, where=None, as_is=False, time_sorted=False):
    """Check the contract, then replace `where` (default: everything) in ONE commit. Returns (snapshot_id, rows added).

    as_is=True writes the rows where they already are: no shuffle by partition and no sort. Only for input whose tasks each hold
    one or very few table partitions, because every task then keeps one file open per partition it meets.
    time_sorted=True: the rows of each task are already in partition time order, so one open file at a time is enough (matters with daily partitions)."""
    from schema_contract import check_frame

    ensure_table(spark, name)
    w = (
        check_frame(df, name)
        .writeTo(table(name))
        .option("snapshot-property.kk-run-id", run_id)
    )
    if as_is:
        w = w.option("use-table-distribution-and-ordering", "false").option(
            "fanout-enabled", str(not time_sorted).lower()
        )
    w.overwrite(F.lit(True) if where is None else where)
    sid, s = snapshot(spark, name)
    added = int(s.get("added-records", 0))
    print(f"   wrote {table(name)}: {added:,} rows, snapshot {sid}", flush=True)
    return sid, added

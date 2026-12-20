"""A12: prove that schema drift stops the pipeline. Uses small files in a temporary folder and the drift_ test namespaces only.

spark-submit /home/jovyan/work/tests/drift.py

Part 2 reads a real clickstream file with a hand-typed three-column schema on purpose, to reproduce what happens when an old file is read with the new layout's column names. That schema bypasses jobs/schema_contract.py deliberately; do not copy it into pipeline code.
The scratch tables and the temporary folder are removed in a finally block, so a failure part-way still cleans up. The real data folder is only read.
"""

import glob
import os
import shutil
import sys
import tempfile

# The real data folder: from KK_DATA if set, else the container default (the same default as jobs/common.py). Read before KK_DATA is pointed at the temporary folder.
REAL = os.environ.get("KK_DATA", "/home/jovyan/data/history")
tmp = tempfile.mkdtemp(prefix="drift_")
os.environ["KK_DATA"], os.environ["KK_NS_PREFIX"] = tmp, "drift_"
sys.path.insert(
    0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "jobs")
)
import common as C  # noqa: E402
import ingest_orders  # noqa: E402
from ledger import WriterBusy, job  # noqa: E402,F401
from schema_contract import SchemaDrift, check_prices  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

bad = 0


def verdict(ok, text):
    global bad
    bad += not ok
    print(f"   {'PASS' if ok else 'FAIL'} | A12 | {text}", flush=True)


spark = None
try:
    # 1. An int64 customer_id file delivered where the contract expects string.
    os.makedirs(f"{tmp}/orders/export_date=2025-08-02")
    shutil.copy(
        glob.glob(f"{REAL}/orders/export_date=2024-11-02/*.parquet")[0],
        f"{tmp}/orders/export_date=2025-08-02/part-00000.parquet",
    )
    try:
        ingest_orders.main()
        verdict(False, "int64 customer_id was accepted where string is expected")
    except SchemaDrift as e:
        verdict(
            "customer_id: expected string, found bigint" in str(e),
            f"run stopped: {e}",
        )
    spark = C.get_spark("drift")
    rows = [
        tuple(r)
        for r in spark.table(C.table("quarantine.source_files"))
        .select("src_file", "detail", "reason")
        .collect()
    ]
    verdict(
        len(rows) >= 1, f"{C.table('quarantine.source_files')} lists it: {rows[-1]}"
    )
    verdict(
        not spark.catalog.tableExists(C.table("raw.orders")),
        f"{C.table('raw.orders')} was not written",
    )
    led = spark.table(C.table("ops.run_ledger")).orderBy(F.desc("started_at")).first()
    verdict(
        led["status"] == "FAILED",
        f"{C.table('ops.run_ledger')} row: {led['job']} {led['status']}",
    )

    # 2. An old clickstream file read with the new layout's column names gives null prices and no error. The price check must trip.
    f = glob.glob(f"{REAL}/clickstream/year=2025/month=03/*.parquet")[0]
    df = (
        spark.read.schema("event_id string, event_type string, price_pesewas bigint")
        .parquet(f)
        .withColumn("price_ghs", F.lit(None).cast("double"))
        .limit(100000)
    )
    try:
        check_prices(df)
        verdict(False, "null prices were accepted")
    except SchemaDrift as e:
        verdict(True, f"old file read with new names: {e}")
finally:
    try:
        # A failure before part 1 finished may leave the session unopened; open one to drop the scratch tables.
        spark = spark or C.get_spark("drift")
        for t in ("quarantine.source_files", "ops.run_ledger"):
            spark.sql(f"DROP TABLE IF EXISTS {C.table(t)} PURGE")
        spark.stop()
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
sys.exit(bool(bad))

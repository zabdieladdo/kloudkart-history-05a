"""Orders whose month differs from the month of their purchase event, per channel. Used to pick an edge month for the month = full rebuild check."""
import sys

sys.path.insert(0, "/home/jovyan/work/jobs")
import common as C                                  # noqa: E402
from pyspark.sql import functions as F              # noqa: E402

spark = C.get_spark("edge_months")
e = spark.table(C.table("curated.events")).where("order_id IS NOT NULL").groupBy("order_id").agg(F.min("event_ts").alias("ets"))
o = spark.table(C.table("curated.order_lines")).groupBy("order_id").agg(F.min("order_ts").alias("ots"), F.min("channel").alias("channel"),
                                                                      F.max("clock_corrected").alias("corrected"), F.count("*").alias("lines"))
m = lambda c: F.from_unixtime(F.unix_seconds(c), "yyyy-MM")
x = o.join(e, "order_id").where(m("ots") != m("ets")).orderBy("ots").collect()
print(f"   {C.table('curated.order_lines')} orders in a later month than their purchase event in {C.table('curated.events')}: {len(x)}")
for r in x:
    print(f"   {r['ots']:%Y-%m} | {r['channel']} | corrected={r['corrected']} | {r['order_id']} | lines {r['lines']} | event {r['ets']} | order {r['ots']}")
spark.stop()

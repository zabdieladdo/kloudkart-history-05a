import sys, time

sys.path[:0] = ["/home/jovyan/work/jobs", "/home/jovyan/work/bench/promo"]
import os, common as C, inputs as I
from functools import reduce
from pyspark.sql import functions as F

s = C.get_spark("chk_distinct")
s.conf.set("spark.sql.files.openCostInBytes", C.INGEST_OPEN_COST_BYTES)
for size in sys.argv[1:]:
    t = time.time()
    fs, _, n = I.files(size)
    d = sorted({os.path.dirname(f) for f in fs})
    df = reduce(
        lambda a, b: a.union(b),
        [
            s.read.schema("event_id string")
            .parquet(*d)
            .select(F.concat(F.lit(f"c{i}-"), "event_id").alias("id"))
            for i in range(n)
        ],
    )
    r = (
        df.groupBy("id")
        .count()
        .agg(F.sum("count"), F.count("*"), F.max("count"))
        .first()
    )
    print(
        f"[SPARK] size={size} rows={r[0]:,} distinct={r[1]:,} max_copies_of_one_id={r[2]} seconds={time.time() - t:.0f}",
        flush=True,
    )

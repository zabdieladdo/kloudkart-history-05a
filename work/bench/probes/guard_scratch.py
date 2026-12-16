"""Scratch Iceberg table with a real delete file, to test the export guard. `create` makes lake.scratch_guard.t; `drop` drops only that table."""

import sys

sys.path.insert(0, "/home/jovyan/work/jobs")
import common as C
from ledger import acquire, release

T = "lake.scratch_guard.t"
run = C.new_run_id("guard_scratch")
acquire(run)
try:
    s = C.get_spark("guard_scratch")
    if sys.argv[1] == "create":
        s.sql("CREATE NAMESPACE IF NOT EXISTS lake.scratch_guard")
        s.sql(
            f"CREATE TABLE {T} (id bigint, v string) USING iceberg TBLPROPERTIES ('format-version'='2','write.delete.mode'='merge-on-read')"
        )
        s.range(10).selectExpr("id", "concat('row ',id) v").coalesce(1).writeTo(
            T
        ).append()
        clean = C.snapshot(s, "scratch_guard.t")[0]
        s.sql(f"DELETE FROM {T} WHERE id = 3")
        now = C.snapshot(s, "scratch_guard.t")[0]
        for r in s.sql(
            f"SELECT content,record_count,file_path FROM {T}.files"
        ).collect():
            print("[SCRATCH] content", r[0], "rows", r[1], r[2].split("/")[-1])
        print(
            "[SCRATCH] rows by Iceberg",
            s.table(T).count(),
            "| rows by plain parquet",
            sum(
                r[0]
                for r in s.sql(
                    f"SELECT record_count FROM {T}.files WHERE content=0"
                ).collect()
            ),
        )
        print(f"[IDS] {clean} {now}")
    else:
        s.sql(f"DROP TABLE {T} PURGE")
        print(
            "[DROPPED]",
            T,
            "exists now:",
            s.catalog.tableExists(T),
            "| tables left in scratch_guard:",
            s.sql("SHOW TABLES IN lake.scratch_guard").count(),
        )
finally:
    release(run)

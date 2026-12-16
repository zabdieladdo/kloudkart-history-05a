"""Delete files, snapshot and write mode of the live curated tables, and parquet files on disk that the live snapshot does not use. Read-only."""

import glob, sys

sys.path.insert(0, "/home/jovyan/work/jobs")
import common as C

s = C.get_spark("chk_snapshot_deletes")
for t in ("curated.events", "curated.order_lines"):
    n = C.table(t)
    snap = s.sql(
        f"SELECT snapshot_id,committed_at,operation FROM {n}.snapshots ORDER BY committed_at DESC LIMIT 1"
    ).first()
    ref = s.sql(f"SELECT snapshot_id FROM {n}.refs WHERE name='main'").first()[0]
    c = {
        r[0]: r[1:]
        for r in s.sql(
            f"SELECT content,count(*),sum(record_count),sum(file_size_in_bytes) FROM {n}.files GROUP BY content"
        ).collect()
    }
    live = {
        r[0].replace("file:", "")
        for r in s.sql(f"SELECT file_path FROM {n}.files").collect()
    }
    root = next(iter(live)).split("/data/")[0] + "/data"
    disk = set(glob.glob(root + "/**/*.parquet", recursive=True))
    props = {r[0]: r[1] for r in s.sql(f"SHOW TBLPROPERTIES {n}").collect()}
    print(
        f"[SNAP] {t} main={ref} newest={snap[0]} {snap[1]} {snap[2]} | data={c.get(0)} position_delete={c.get(1, 0)} equality_delete={c.get(2, 0)} | parquet_on_disk={len(disk)} not_in_snapshot={len(disk - live)} live_missing={len(live - disk)}",
        flush=True,
    )
    print(
        "[PROPS]",
        {k: v for k, v in props.items() if "mode" in k or "format" in k},
        flush=True,
    )

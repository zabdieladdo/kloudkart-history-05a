"""Row counts of the exported snapshots, the 1,884 rows, ledger rows since the export work began, and (with `dropns`) removal of the empty scratch namespace."""

import json, sys

sys.path.insert(0, "/home/jovyan/work/jobs")
import common as C
from ledger import acquire, release

M = json.load(open("/home/jovyan/work/bench/out/improvement2/manifest.json"))["tables"]
run = C.new_run_id("improvement2_checks")
acquire(run)
try:
    s = C.get_spark("improvement2_checks")
    q = lambda x: s.sql(x)
    for t, m in M.items():
        n = q(
            f"SELECT count(*) FROM {C.table(t)} VERSION AS OF {m['snapshot_id']}"
        ).first()[0]
        f = {
            r[0]: r[1]
            for r in q(
                f"SELECT content,count(*) FROM {C.table(t)}.files VERSION AS OF {m['snapshot_id']} GROUP BY content"
            ).collect()
        }
        print(
            f"[COUNT] {t} {m['snapshot_id']} count(*)={n:,} export={m['rows']:,} diff={n - m['rows']} | files data={f.get(0, 0)} delete={f.get(1, 0) + f.get(2, 0)} export={m['files']}"
        )
    ca, ol = "lake.curated.corrections_applied", "lake.curated.order_lines"
    print(
        "[CORR] corrections_applied rows",
        f"{q(f'SELECT count(*) FROM {ca}').first()[0]:,}",
        "| columns",
        s.table(ca).columns,
    )
    j = q(
        f"SELECT count(*), count(DISTINCT c.order_id, c.line_no), collect_set(o.promo_code), collect_set(o.channel), min(o.order_ts), max(o.order_ts) FROM {ca} c JOIN {ol} o USING (order_id, line_no)"
    ).first()
    print("[CORR] matched to live order_lines:", *j)
    print(
        "[CORR] without an order line:",
        q(
            f"SELECT count(*) FROM {ca} c LEFT ANTI JOIN {ol} o USING (order_id, line_no)"
        ).first()[0],
    )
    for r in q(
        f"SELECT DISTINCT f.content,f.file_path,f.record_count FROM {ol}.all_files f WHERE f.content<>0"
    ).collect():
        d = r[1]
        print("[OLD DELETE FILE]", r[0], d.split("/")[-1], r[2])
        e = q(
            f"SELECT snapshot_id,status FROM {ol}.all_entries WHERE data_file.file_path='{d}'"
        ).collect()
        for x in sorted(set(map(tuple, e))):
            print(
                "   entry snapshot",
                x[0],
                "status",
                {0: "existing", 1: "added", 2: "deleted"}[x[1]],
            )
        for x in q(
            f"SELECT snapshot_id,committed_at,operation,summary['added-records'] FROM {ol}.snapshots WHERE snapshot_id IN ({','.join(str(x[0]) for x in e)})"
        ).collect():
            print("   snapshot", *x)
        dels = s.read.parquet(d)
        dels.createOrReplaceTempView("d")
        files = [x[0] for x in dels.select("file_path").distinct().collect()]
        s.read.parquet(*files).selectExpr(
            "order_id", "line_no", "_metadata.file_path fp", "_metadata.row_index pos"
        ).createOrReplaceTempView("o")
        k = q(
            "SELECT o.order_id,o.line_no FROM o JOIN d ON regexp_replace(o.fp,'^file:/*','/')=regexp_replace(d.file_path,'^file:/*','/') AND o.pos=d.pos"
        )
        k.createOrReplaceTempView("k")
        print(
            "   data files it points at:",
            len(files),
            "| keys found",
            k.count(),
            "| also in corrections_applied",
            q(f"SELECT count(*) FROM k JOIN {ca} USING (order_id,line_no)").first()[0],
            "| live once in order_lines",
            q(f"SELECT count(*) FROM k JOIN {ol} USING (order_id,line_no)").first()[0],
        )
    print(
        "[LEDGER] rows started since 04:50 UTC:",
        [
            tuple(r)
            for r in q(
                "SELECT run_id,job,status FROM lake.ops.run_ledger WHERE started_at >= timestamp'2026-12-16 04:50:00'"
            ).collect()
        ],
        "| newest:",
        q(
            "SELECT run_id,started_at FROM lake.ops.run_ledger ORDER BY started_at DESC LIMIT 1"
        ).first()[:],
    )
    ls = lambda: {
        r[0]: sorted(x[1] for x in q(f"SHOW TABLES IN lake.{r[0]}").collect())
        for r in q("SHOW NAMESPACES IN lake").collect()
    }
    a = ls()
    print("[NS] before", {k: len(v) for k, v in a.items()})
    if a.get("scratch_guard") == []:
        q("DROP NAMESPACE lake.scratch_guard")
    b = ls()
    print("[NS] after ", {k: len(v) for k, v in b.items()})
    a.pop("scratch_guard", None)
    print("[NS] every other namespace and table list identical:", a == b)
finally:
    release(run)

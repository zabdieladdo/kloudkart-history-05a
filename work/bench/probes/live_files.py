import sys, json, csv

sys.path.insert(0, "/home/jovyan/work/jobs")
import common as C, promo_table as P

s = C.get_spark("chk_live_files")
print("[CURRENT]", P.promo_is_current(s))
out = {}
for t in (
    "curated.events",
    "curated.order_lines",
    "curated.promotions",
    "curated.products",
):
    r = s.sql(
        f"SELECT content,file_path,record_count,file_size_in_bytes FROM {C.table(t)}.files"
    ).collect()
    print(
        "[FILES]",
        t,
        "data",
        sum(x[0] == 0 for x in r),
        "delete",
        sum(x[0] != 0 for x in r),
        "rows",
        sum(x[2] for x in r if x[0] == 0),
        "deleted rows",
        sum(x[2] for x in r if x[0] != 0),
        "bytes",
        sum(x[3] for x in r),
    )
    out[t] = [[x[0], x[1].replace("file:", ""), x[3]] for x in r]
json.dump(out, open("/tmp/chk/live.json", "w"))
df = s.table(C.table("curated.promo_report")).orderBy("promo_code")
cols = [c for c in df.columns if c in C.PROMO_COUNTS + C.PROMO_MONEY]
w = csv.writer(open("/tmp/chk/promo_live.csv", "w"))
w.writerow(["promo_code"] + cols)
w.writerows(df.select("promo_code", *cols).collect())

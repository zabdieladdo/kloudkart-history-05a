"""Write the parquet file list of the CURRENT snapshot of the four curated tables a report needs, so plain pandas can read them.
Fails (exit 4, no list written) if any table has delete files: plain parquet readers would return the deleted rows.

  spark-submit export_file_list.py --out DIR      writes DIR/live.json and DIR/promo_live.csv (the report to compare with). Reads tables only."""

import argparse, csv, json, os, sys

sys.path.insert(0, "/home/jovyan/work/jobs")
TABLES = (
    "curated.events",
    "curated.order_lines",
    "curated.promotions",
    "curated.products",
)


def with_deletes(files):
    """files: {table: [[content, path, rows, bytes], ...]}; content 0 = data, 1 = position deletes, 2 = equality deletes."""
    return {t: n for t, r in files.items() if (n := sum(x[0] != 0 for x in r))}


def main():
    import common as C, promo_table as P

    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    if os.path.realpath(a.out).startswith("/home/jovyan/lake"):
        ap.error("--out must be outside the warehouse")
    s = C.get_spark("export_file_list")
    files, snaps = {}, {}
    for t in TABLES:
        snaps[t] = C.snapshot(s, t)[0]
        files[t] = [
            [r[0], r[1].replace("file:", ""), r[2], r[3]]
            for r in s.sql(
                f"SELECT content, file_path, record_count, file_size_in_bytes FROM {C.table(t)}.files"
            ).collect()
        ]
        print(
            f"[FILES] {t} snapshot={snaps[t]} data={sum(x[0] == 0 for x in files[t])} delete={sum(x[0] != 0 for x in files[t])} rows={sum(x[2] for x in files[t] if x[0] == 0):,} bytes={sum(x[3] for x in files[t]):,}",
            flush=True,
        )
    if bad := with_deletes(files):
        print(f"[FAIL] delete files present, no list written: {bad}")
        sys.exit(4)
    ok, why = P.promo_is_current(s)
    print(f"[CURRENT] promo_report {ok} {why}")
    if snaps != {t: C.snapshot(s, t)[0] for t in TABLES}:
        print("[FAIL] a table changed while the list was made")
        sys.exit(5)
    json.dump({"snapshots": snaps, "files": files}, open(f"{a.out}/live.json", "w"))
    df = s.table(C.table("curated.promo_report")).orderBy("promo_code")
    cols = [c for c in df.columns if c in C.PROMO_COUNTS + C.PROMO_MONEY]
    with open(f"{a.out}/promo_live.csv", "w", newline="") as f:
        csv.writer(f).writerows(
            [["promo_code"] + cols]
            + [list(r) for r in df.select("promo_code", *cols).collect()]
        )
    C.COVERAGE_GAP_MIN_S = (
        1800  # only to check the comment on COVERAGE_GAP_MIN_S; nothing is written
    )
    for r in sorted(P.coverage_gaps(s).collect(), key=lambda r: (r[0], -r[3]))[:12]:
        print("[SILENCE >=30min]", r[0], r[1], r[2], r[3], "h")


if __name__ == "__main__":
    main()

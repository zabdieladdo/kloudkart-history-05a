"""A13: reprocess a month twice and prove nothing changed. Optionally compare with the state before the first run (a full rebuild).

  spark-submit /home/jovyan/work/tests/reprocess_twice.py --month 2025-11 [--against-existing]
Writes work/out/reprocess_proof_<month>[_prefix].txt.
"""

import argparse
import os
import sys

sys.path.insert(
    0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "jobs")
)
import common as C
from promo_table import promo_is_current
from reprocess_month import reprocess

MONTHLY = {
    "curated.events": "event_ts",
    "quarantine.events": "event_ts",
    "curated.order_lines": "order_ts",
    "quarantine.orders": "assigned_ts",
    "curated.corrections_applied": "order_ts",
}
WHOLE = ["quarantine.corrections", "curated.promo_report"]
SUMMARY = [
    "added-records",
    "deleted-records",
    "total-records",
    "changed-partition-count",
    "total-data-files",
]


def state(spark, lo, hi):
    s = {}
    for t, ts in MONTHLY.items():
        s[t] = C.content_hash(spark.table(C.table(t)).where(C.between(ts, lo, hi)))
    for t in WHOLE:
        s[t] = C.content_hash(spark.table(C.table(t)))
    return s


def other_files(spark, lo):
    """Data files of every partition except the target month."""
    n = (lo.year - 1970) * 12 + lo.month - 1
    out = {}
    for t, ts in MONTHLY.items():
        out[t] = {
            r[0]
            for r in spark.sql(
                f"SELECT file_path FROM {C.table(t)}.files WHERE partition.{ts}_month <> {n}"
            ).collect()
        }
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--month", required=True)
    ap.add_argument("--against-existing", action="store_true")
    a = ap.parse_args()
    lo, hi = C.month_bounds(a.month)
    lines, ok = [f"A13 reprocess twice, month {a.month}, prefix '{C.PREFIX}'"], True

    def check(label, good):
        nonlocal ok
        ok &= good
        lines.append(f"{'PASS' if good else 'FAIL'} {label}")

    spark = C.get_spark("reprocess_twice")
    before = state(spark, lo, hi) if a.against_existing else None
    files0 = other_files(spark, lo) if a.against_existing else None
    reprocess(a.month)
    one, files1 = state(spark, lo, hi), other_files(spark, lo)
    reprocess(a.month)
    two, files2 = state(spark, lo, hi), other_files(spark, lo)
    for t in two:
        check(f"{C.table(t)}: run 1 {one[t]} == run 2 {two[t]}", one[t] == two[t])
        _, s = C.snapshot(spark, t)
        lines.append(
            "     run 2 snapshot: " + ", ".join(f"{k}={s.get(k)}" for k in SUMMARY)
        )
        check(
            f"{C.table(t)}: run 2 removed as many rows as it added",
            s.get("added-records", "0") == s.get("deleted-records", "0"),
        )
        if before:
            check(
                f"{C.table(t)}: month run equals the same month from the earlier build",
                before[t] == one[t],
            )
    good, why = promo_is_current(spark)
    check(f"promo_is_current after run 2: {why}", good)
    for t in files2:
        check(
            f"{C.table(t)}: files of other months untouched ({len(files2[t])})",
            files1[t] == files2[t] and (files0 is None or files0[t] == files2[t]),
        )
    lines.append("RESULT " + ("PASS" if ok else "FAIL"))
    os.makedirs(C.OUT, exist_ok=True)
    with open(
        f"{C.OUT}/reprocess_proof_{a.month}{'_' + C.PREFIX.strip('_') if C.PREFIX else ''}.txt",
        "w",
    ) as f:
        f.write("\n".join(lines) + "\n")
    print("\n".join(lines))
    spark.stop()
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()

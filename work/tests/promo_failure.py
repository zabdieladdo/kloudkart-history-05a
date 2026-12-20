"""Step 6b, on a test copy only (needs KK_NS_PREFIX): what happens when curated changes without a refresh, and when the refresh fails.

change   rewrites one month of curated tables and does not refresh the promotion table, then prints the status
fail     runs the real month job with a fault put into the promotion table step; spark-submit must exit non-zero, so no status is printed
show     prints the status only: promotion table snapshot and content, promo_is_current, last ledger rows, lock

Usage, from the repository root. KK_NS_PREFIX must name the test copy; dev_ is the prefix of the copy used in work/out/reprocess_proof_dev.txt. Without it the script refuses to run.
  docker compose exec -T -e KK_NS_PREFIX=dev_ spark spark-submit /home/jovyan/work/tests/promo_failure.py change [--month 2026-03]
Order: show (baseline), change, fail, show (after the failed refresh). --month defaults to 2026-03.
"""

import argparse
import os
import sys

sys.path.insert(
    0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "jobs")
)
import common as C
import promo_table as P
from curate import curate_events, curate_orders
from ledger import job, lock_state
from pyspark.sql import functions as F
from reprocess_month import reprocess


def broken(*args, **kwargs):
    raise RuntimeError("fault injected by promo_failure.py")


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("mode", choices=("change", "fail", "show"))
    ap.add_argument("--month", default="2026-03", help="YYYY-MM, default 2026-03")
    args = ap.parse_args()
    if not C.PREFIX:
        sys.exit("refused: test copy only, set KK_NS_PREFIX")
    if args.mode == "change":
        with job("curate", args.month) as r:
            curate_events(r, *C.month_bounds(args.month))
            curate_orders(r, *C.month_bounds(args.month))
    elif args.mode == "fail":
        original = P.frame
        P.frame = broken
        try:
            reprocess(args.month)
        finally:
            P.frame = original
    s = C.get_spark("promo_failure")
    t = C.table("curated.promo_report")
    ok, why = P.promo_is_current(s)
    print(
        f"   promo snapshot {C.snapshot(s, 'curated.promo_report')[0]} | {C.content_hash(s.table(t))}"
    )
    print(f"   promo_is_current: {'CURRENT' if ok else 'STALE'} | {why}")
    for r in (
        s.table(C.table("ops.run_ledger"))
        .orderBy(F.desc("started_at"))
        .select("job", "args", "status", "rows_out", F.substring("error", 1, 130))
        .limit(3)
        .collect()
    ):
        print("   ledger: " + " | ".join(str(v) for v in r))
    print(f"   lock: {lock_state() or 'free'}")
    s.stop()


if __name__ == "__main__":
    main()

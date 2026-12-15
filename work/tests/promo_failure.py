"""Step 6b, on a test copy only (needs KK_NS_PREFIX): what happens when curated changes without a refresh, and when the refresh fails.

  change   rewrites one month of curated tables and does not refresh the promotion table
  fail     runs the real month job with a fault put into the promotion table step; spark-submit must exit non-zero
  show     promotion table snapshot and content, promo_is_current, last ledger rows, lock
"""
import sys

sys.path.insert(0, "/home/jovyan/work/jobs")
import common as C                                  # noqa: E402
import promo_table as P                             # noqa: E402
from curate import curate_events, curate_orders     # noqa: E402
from ledger import job, lock_state                  # noqa: E402
from pyspark.sql import functions as F              # noqa: E402
from reprocess_month import reprocess               # noqa: E402

if not C.PREFIX:
    sys.exit("refused: test copy only, set KK_NS_PREFIX")
MONTH = "2026-03"
cmd = sys.argv[1]
if cmd == "change":
    with job("curate", MONTH) as r:
        curate_events(r, *C.month_bounds(MONTH))
        curate_orders(r, *C.month_bounds(MONTH))
elif cmd == "fail":
    def broken(*a, **k):
        raise RuntimeError("fault injected by promo_failure.py")
    P.frame = broken
    reprocess(MONTH)
s = C.get_spark("promo_failure")
t = C.table("curated.promo_report")
ok, why = P.promo_is_current(s)
print(f"   promo snapshot {C.snapshot(s, 'curated.promo_report')[0]} | {C.content_hash(s.table(t))}")
print(f"   promo_is_current: {'CURRENT' if ok else 'STALE'} | {why}")
for r in s.table(C.table("ops.run_ledger")).orderBy(F.desc("started_at")).select("job", "args", "status", "rows_out", F.substring("error", 1, 130)).limit(3).collect():
    print("   ledger: " + " | ".join(str(v) for v in r))
print(f"   lock: {lock_state() or 'free'}")
s.stop()

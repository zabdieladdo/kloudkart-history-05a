"""Rebuild one month of the curated and quarantine tables from raw, one commit per table, then the promotion table. One lock from start to end.
Running it twice changes nothing.

  spark-submit /home/jovyan/work/jobs/reprocess_month.py --month 2025-11
"""

import argparse

import common as C
from curate import curate_events, curate_orders
from ledger import job
from promo_table import refresh


def reprocess(month):
    lo, hi = C.month_bounds(month)
    with job("reprocess_month", month) as run:
        with job("curate", month) as r:
            curate_events(r, lo, hi)
            curate_orders(r, lo, hi)
        run.rows_in, run.rows_out, run.rows_quarantined, run.snapshots = (
            r.rows_in,
            r.rows_out,
            r.rows_quarantined,
            r.snapshots,
        )
        refresh(
            run.spark
        )  # if this fails, the curated month stays and the job ends as PROMO_STALE


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--month", required=True, help="YYYY-MM")
    reprocess(ap.parse_args().month)

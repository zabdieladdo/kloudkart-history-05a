"""Rebuild one month of the curated and quarantine tables from raw, one commit per table. Running it twice changes nothing.

  spark-submit /home/jovyan/work/jobs/reprocess_month.py --month 2025-11
"""
import argparse

import common as C
from curate import curate_events, curate_orders
from ledger import job


def reprocess(month):
    lo, hi = C.month_bounds(month)
    with job("reprocess_month", month) as r:
        curate_events(r, lo, hi)
        curate_orders(r, lo, hi)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--month", required=True, help="YYYY-MM")
    reprocess(ap.parse_args().month)

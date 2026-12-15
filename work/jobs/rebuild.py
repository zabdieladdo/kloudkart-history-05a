"""Full rebuild in one process: raw files -> raw tables -> curated and quarantine tables. One lock is held from start to end.

  spark-submit /home/jovyan/work/jobs/rebuild.py
"""
import curate
import ingest_events
import ingest_orders
import ingest_reference
from ledger import job

if __name__ == "__main__":
    with job("rebuild", "full") as run:
        landed = [m.main() for m in (ingest_reference, ingest_orders, ingest_events)]
        done = curate.main()
        run.rows_in = sum(r.rows_in for r in landed)
        run.rows_out, run.rows_quarantined = done.rows_out, done.rows_quarantined

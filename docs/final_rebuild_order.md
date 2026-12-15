# Order of the final clean rebuild

Run from the repo root, one at a time. Before each: `docker compose top spark | grep -c SparkSubmit` prints 0.

| # | Command (`docker compose exec -T spark spark-submit /home/jovyan/work/jobs/...`) | What it does |
|---|---|---|
| 1 | `rebuild.py` | Raw files to raw, curated and quarantine tables, then the promotion table, under one lock |
| 2 | `midlab_drill.py` | `correction_reason` and `day(order_ts)` on `curated.order_lines`. Skips what is already there, and then writes nothing to the table |
| 3 | `promo_table.py` | Promotion table again, because a fill in step 2 makes a new snapshot of `curated.order_lines` |
| 4 | `promo_table.py --check` | Must print CURRENT and exit 0 |

- `rebuild.py` already fills `correction_reason`, so step 2 normally only adds the partition field. The fill is for tables built before the column existed.
- `day(order_ts)` was dropped from `curated.order_lines` on 2026-12-15, so step 1 writes it by month. Step 2 adds the field back for later writes. If step 1 is ever run again after step 2, first run: `ALTER TABLE lake.curated.order_lines DROP PARTITION FIELD day(order_ts)`, or every month is written by day.
- `curated.events` stays by month. `curate.py` refuses to run if it has another partition field.
- The mid-lab request has not been received. Step 2 is a rehearsed step, not a delivered change.

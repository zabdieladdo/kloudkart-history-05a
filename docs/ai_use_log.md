# AI-use log

One line per item: kept / fixed / rejected.

## Stage 2: data diagnosis (2026-12-15)
- kept: `work/diagnosis/read_tests5.py` run unchanged, all nine tests ran.
- kept: `work/diagnosis/read_tests6.py`, written by Claude Code (C1-C3, P1-P2, R1-R2 from the brief, X1-X6 added for leads).
- fixed: C3 first computed "applied twice" by arithmetic; it now applies the corrections twice and compares.
- fixed: X3 reported two bulk customers; it is one customer in two id formats.
- rejected: the generator's `--emit-truth` option and its defect logic, as a likely answer key. Findings come from the data only.
- open: ranking, handling decisions and reconciliation reasons are `TODO(learner)`.

## Stage 2 addendum: D1 to D9 (2026-12-15)
- kept: `work/diagnosis/read_tests7.py`; D3's raw logic matches the analyst's Pandas script on the dev copy (74 promotions, six measures, 0 differences).
- fixed: gift-line count was quoted before dedupe (11,637); it is 10,773 after.
- fixed: D4 extended with a category split, because the first version did not explain the rise in mean discount.
- rejected: Lagos as the cause of the clock shift; it is the app channel.
- open: final ranking, revenue definition, comparable-day rule and all handling decisions are `TODO(learner)`.

## Stage 3, steps 1 to 3: pipeline and one month (2026-12-15)
- kept: `work/jobs/` (common, contracts, ledger, ingest, curate, reprocess), `work/tests/`, `work/bench/`, written by Claude Code from the locked decisions.
- fixed: the brief read one day after the month for the clock step; orders follow their purchase event, so it now reads one day either side (one November order needs 2025-10-31).
- fixed: the 3,600 s shift overflowed a 32-bit integer; Spark's strict arithmetic stopped the run.
- fixed: ledger SQL used bound parameters, which fail once the Iceberg extensions are loaded; it now uses escaped literals.
- rejected: Spark's reported bytes read as the data size for Parquet input; it is far too low, so sizes come from the files.
- open: `BULK_MIN_LINES = 100` is Claude Code's assumption, to confirm.

## Stage 3, step 4: full rebuild (2026-12-15)
- fixed: event ingest shuffled and sorted data already split by month; reading one folder month at a time removed it (442.5 s to 298.6 s, 5.8 to 3.7 GiB, both cold).
- fixed: the same fault in `curate.py`; results are identical by content hash on the dev copy.
- fixed: the bulk-buyer flag was recomputed on every run; a full rebuild now stores it and a month run only reads it.
- fixed: Claude Code's Stage 2 test X6 undercounted promo-price purchases with no discount on the line: 43,550, should be 55,371 lines; a second method on the raw files gives the same number (`work/diagnosis/read_tests8.py`). Findings, ADR-005 and Q-05 still carry the old figure.
- fixed: check A5 now uses the observed purchase-time range; KK-3180031 is reported as a boundary case (bought 2026-04-30 23:59:38, recorded after midnight, correctly left alone).
- kept: `work/bench/history_stages.py`, spill and GC per stage from the Spark history server; no memory change was made.

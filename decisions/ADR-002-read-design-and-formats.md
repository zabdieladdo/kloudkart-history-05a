# ADR-002: Read each layout separately with explicit schemas, cast after read, and keep Parquet/Iceberg inside and CSV only at the edges

- **Status:** Accepted
- **Date:** 2026-12-15
- **Decision owner:** Zabdiel

## Context

The inputs change shape mid-history. Evidence [Observed, read_tests.py to read_tests3.py]:
- Orders `customer_id` is int64 in 9 exports (2024-11-02 to 2025-07-02) and string in 16 (2025-08-02 to 2026-10-02). `mergeSchema=true` fails. An explicit `string` schema over the int64 files fails when the column is read; a count-only pass gave a false pass.
- Clickstream old and new differ in `event_ts` (naive timestamp vs timestamp UTC), `price_ghs` double vs `price_pesewas` int64, and `app_version` (new only). Reading the root fails with CONFLICTING_PARTITION_COLUMN_NAMES (year/month vs ingest_date). Reading old files with new column names returns NULL on every row with no error. A mixed read returns one file's schema.
- Old naive `event_ts` is read correctly only because the session timezone is Etc/UTC.
- The `event_type` vocabulary differs: old `page_view`/`cart_add`, new `view`/`add_to_cart` (read_tests5 T6).
- `customer_id` mapping: stripping `C` and leading zeros matches the clickstream value for 2,894,210 of 2,894,210 joined orders (read_tests5 T4). Anonymous is null in the old layout (11,048,623 rows) and 0 in the new (22,725,749 rows).
- Raw `customer_id` formats make one customer look like two: the bulk customer appears as 100001 and C0100001 until normalised (read_tests6 X3).
- Reference inputs are CSV (promotions, Finance corrections); everything else is Parquet.

## Decision

Read each order export folder and each clickstream layout separately with its own explicit schema, never with `mergeSchema` or inference. Cast and normalise after the read, in one place (`common.py`): `customer_id` to bigint by the verified rule (raw value kept as `customer_id_raw`), anonymous 0 to null, `price_pesewas/100` to `price_ghs`, old naive `event_ts` interpreted as UTC explicitly, `event_type` mapped to one canonical vocabulary. Pin the session timezone to Etc/UTC. Store raw and curated data as Iceberg tables (data files are Parquet); read CSV only for the two reference files, with an explicit schema and a quarantine for bad lines; write CSV only for human-facing outputs (promo report, reconciliation table).

## Alternatives considered

### Alternative A: one read with `mergeSchema` or inference
- **How it would work:** let Spark reconcile the schemas.
- **Why it is attractive:** least code.
- **Why rejected:** it fails on `customer_id` and silently NULLs renamed columns.

### Alternative B: rewrite raw files to a common schema first
- **How it would work:** pre-convert and re-land.
- **Why it is attractive:** later reads are simple.
- **Why rejected:** raw data is read-only evidence; a rewrite destroys the audit trail.

### Alternative C: CSV as the working format
- **How it would work:** export to CSV between stages.
- **Why it is attractive:** human readable.
- **Why rejected:** loses types (timestamps, decimals, nulls), is larger and slower to scan, and cannot carry schema evolution or snapshots.

## Consequences

- **What this buys:** a schema change fails loudly at the contract instead of producing silent NULLs; a month can be reprocessed by reading only the right folders.
- **What this costs:** one reader per layout and a contract per table to maintain.
- **What it costs the client if I am wrong:** a wrong mapping rule links orders to the wrong customer; guarded by the test below.
- **What would make me revisit this:** a third layout, or a mapping failure on new data.

## What this survives

An unseen int64-to-string drift (contract test quarantines, does not guess); an old file read with new names (test asserts non-null price); the same job run under a non-UTC session timezone (test asserts identical output); the mapping test re-run on every load (any order whose `customer_id` cannot be mapped, or whose mapped `customer_id` differs from the clickstream value, is quarantined with reason `customer_id_mismatch`).

Layout after the mid-lab change. `correction_reason` is added and filled for the 1,884 corrected lines by a merge-on-read statement (1 data file added, none rewritten). `order_lines` gains `day(order_ts)` as a partition field; no data file was touched (24 files before and after, 0 touched) [Observed, midlab_drill.txt]. History stays in its month layout and the two layouts coexist. `events` was not asked to change and keeps month partitions: a day layout turned 7 files into 91 for March 2026 and the March test peaked at 5.78 of 6 GiB. Rewriting the hot 90 days costs [ ] s of reprocessing and [ ] small files for compaction to merge; the last-90-days query by day and category scans [ ] files, [ ] MB in [ ] s before and [ ] after [Observed]. Decision: [rewrite the hot window / leave it] because [numbers]. Rejected: rewriting all two years, which costs a day of compute and a window where the table is inconsistent, and destroys the evidence of the old layout.
# ADR-003: Keep one deterministic record per business key and quarantine the rest with a reason

- **Status:** Accepted
- **Date:** 2026-12-15
- **Decision owner:** Zabdiel

## Context

Two duplicate sets [Observed]:
- Orders: 220,811 `(order_id, line_no)` keys appear in exactly two exports, 2025-12-02 and 2026-01-05, both for November 2025. Quantity, price and discount are identical. Status differs on 31,012 keys: pending to delivered 28,123, to cancelled 1,751, to returned 1,138. No backward moves. The 2026-01-05 export has no pending lines; every other export is 7 to 14% pending. None of the keys are in the corrections.
- Clickstream: 429,495 `event_id` values appear twice, all inside the new layout, identical in every column except `ingest_date`. Every second copy is in one file, `ingest_date=2026-02-16/part-00001-resend.parquet`, covering events from 2026-02-09 23:22 to 02-13 00:22 (20,411 purchases). No repeats inside the old layout or across layouts. None fall inside a promotion window, so promotion numbers do not change.

## Decision

Orders: keep one row per `(order_id, line_no)`: the latest `exported_at`, ties by `export_date`, then file path. Earlier versions go to `quarantine.orders` with reason `superseded_export`; they stay in raw.
Events: keep one row per `event_id`: the earliest `ingest_date`, ties by file path. Other copies go to quarantine with reason `duplicate_event_id`.
Both rules apply to every export and every folder, not to the known sets. A reconcile check asserts `event_id` and `(order_id, line_no)` are unique in curated after every run.

## Alternatives considered

### Alternative A: keep all rows
- **Why it is attractive:** nothing is lost.
- **Why rejected:** November 2025 revenue is overstated by 40.7M GHS across 4 promotions; totals outside promotions are inflated.

### Alternative B: `dropDuplicates()` on all columns
- **Why it is attractive:** one line.
- **Why rejected:** does not remove order copies whose status differs, and the surviving copy is not deterministic, so a reprocess may change the output.

### Alternative C: keep the first export
- **Why it is attractive:** matches the original delivery.
- **Why rejected:** keeps the stale status on 31,012 lines.

## Consequences

- **What this buys:** revenue and purchase counts stop double counting; a month reprocess gives the same rows every time.
- **What this costs:** statuses in every other month stay as exported (554,092 lines still pending), because only November was re-exported. Not fixable without Finance.
- **What it costs the client if I am wrong:** if the later export is not authoritative, 14% of November lines carry the wrong status; Finance to confirm [Open question].
- **What would make me revisit this:** another re-export; a duplicate whose copies differ; Finance disagreeing on which version counts.

## What this survives

Reprocessing a month twice (same kept rows and hash); a third re-export of any month; a duplicate arriving in a later ingest folder than the reprocess read range (caught by the uniqueness check, which fails the run).

# ADR-004: Decide time by event and order timestamps in UTC, correct the app order clock by evidence, and flag coverage gaps

- **Status:** Accepted
- **Date:** 2026-12-15
- **Decision owner:** Zabdiel

## Context

Window: the brief fixes the history at 1 October 2024 to 30 September 2026.
- Old clickstream folders are not calendar months; 158,061 rows sit in the wrong month's folder. In the new layout 345,611 rows sit in another month's ingest folder (lag up to 7 days).
- 113 old events fall before the window; 470 new events fall on or after 2026-10-01; 24,637 in-window events are in ingest folders after 2026-09-30 (20,902 + 3,117 + 618). No promotion is within 3 days of a window edge.

App clock [Observed]:
- Every app order with a purchase event between 2025-03-01 00:01:36 and 2026-04-30 23:58:08 (724,621 orders, 1,274,179 raw lines) has `order_ts` 3,605 to 3,659 s after its purchase event; everywhere else the gap is 5 to 59 s. Web and WhatsApp orders are never shifted; every city is shifted in the same proportion, so this is not a Lagos or local-time effect.
- Among promo-coded lines on shifted orders, 78,378 of 78,833 fall in their promotion window by event time and 42,427 by order time. The event clock matches the calendar.
- Effect: after dedupe, orders in promotion windows move from 180,135 to 201,990 and revenue by +52.5M GHS across 43 promotions; 636 shifted orders land in a different calendar month; each export from 2025-04-02 to 2026-05-02 holds 60 to 120 app lines from the next month's first hour. After removing the hour those lines and orders are in their own month, and monthly order lines equal purchase events to within 3.
- Month edge [Observed, 2025-11 build]: one November 2025 order has its purchase event on 31 October, so the clock check for a month needs purchase events from the day before and the day after it.
- Corrections must run after this fix: otherwise only 198,484 of 337,040 GHS lands inside the promotion window.

Coverage gap [Observed]: last old event 2025-07-12 00:35:57; first new event 2025-07-13 23:16:45; 258 events on 07-12 and 87 on 07-13 against 105k to 120k a day. No orders on either day after the clock fix; order numbers run unbroken from 1,000,000 to 3,894,209. T3 read every folder. Cause unknown; no promotion falls inside; 3 promotions (FS2507A, FS2506C, FS2506B) have a comparison day in it.

## Decision

1. Window membership is decided by `event_ts` and by the corrected `order_ts` (after step 3) in UTC, from 2024-10-01 00:00:00 inclusive to 2026-10-01 00:00:00 exclusive, never by folder or ingest date. Rows outside go to quarantine with reason `outside_window`. All ingest folders are read.
2. Promo times and all timestamps are treated as UTC (Africa/Accra); the session timezone is pinned to Etc/UTC.
3. App clock fix by evidence, limited to the observed defect: for each order, offset = `order_ts` minus its purchase event time (same definition as X1). Normal offset is 5 to 59 s. If `channel = 'app'` and the offset is 3,600 s plus a normal offset (3,605 to 3,659 s, built from named constants, not new literals), subtract 3,600 s, keep `order_ts_raw` and set `clock_corrected = true`. Any other offset outside 5 to 59 s is not corrected: the order goes to quarantine with reason `order_ts_inconsistent`. An order with no purchase event keeps its time and is flagged `clock_unverified`. Order of steps: dedupe, clock fix, window, corrections.
4. Coverage gaps go in `ops.coverage_gaps` (start, end, observed, expected, status `unverified`). Observed rows stay unchanged; nothing is imputed. Promo rows carry `coverage_flag` when the window or a comparison day overlaps a gap.
5. A month reprocess reads: new-layout events from the ingest folders from the month start to 7 days after the month end, and the old layout's month folder and the next, keeping events whose `event_ts` is in the month; purchase events from one day before to one day after the month for the clock check; orders from all export folders whose raw `order_ts` is within one day either side of the month, keeping those whose corrected `order_ts` is in the month.
## Alternatives considered

### Alternative A: window by folder or ingest date
- **Why rejected:** loses 24,637 in-window events and misplaces events.

### Alternative B: trust `order_ts` as exported
- **Why it is attractive:** no logic.
- **Why rejected:** moves 21,855 orders out of their promotion windows and understates revenue by 52.5M GHS.

### Alternative C: fix every app order with a large offset, or use a fixed date range
- **Why it is attractive:** simple.
- **Why rejected:** a wide rule would also "correct" a different defect (for example a 2-hour shift) into a wrong hour that still looks plausible; a fixed date range hides a boundary the data does not state. A narrow per-order rule corrects only the observed defect and quarantines anything else. The date range stays as a cross-check test.

### Alternative D: impute or drop the gap
- **Why rejected:** imputing invents activity; dropping hides promotions. No promotion is inside the gap, so the flag is enough.

## Consequences

- **What this buys:** correct promotion windows and months; a reproducible window; an honest record of the gap.
- **What this costs:** the order step depends on clickstream purchase events (every order has one: 2,894,210 of 2,894,210); a month reprocess reads more than one month of raw folders.
- **What it costs the client if I am wrong:** if the event clock is the wrong one, order-based promotion numbers shift by an hour; the promo-window fit says it is not.
- **What would make me revisit this:** the platform owner explaining the clock; another offset appearing in new data (the quarantine would catch it).

## What this survives

New app orders with a different offset (quarantined, not guessed); a rerun under a different session timezone; a promotion covering 2025-07-12 (shows the flag); a month reprocess run twice and compared with the full rebuild, including the order whose purchase event is on the previous day; the cross-check that clock-corrected orders are exactly the app orders from 2025-03-01 to 2026-04-30.

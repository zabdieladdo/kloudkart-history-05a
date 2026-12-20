# Data findings: Kloud Kart (Lab 05A)

All figures are [Observed] from the diagnosis runs unless marked [Assumption] or [Inference] (read_tests.py to read_tests8.py, outputs in work/diagnosis/out/). Diagnosis counts, not benchmarks. Labels in brackets are the numbered checks inside the diagnosis scripts: T1 to T7 in `work/diagnosis/read_tests5.py`, X1 to X6 in `read_tests6.py`, D1 to D9 in `read_tests7.py` (search the file for the label); I01 to I29 are rows of `work/diagnosis/out/issues_register.csv`. Data: 2.1 GB, 107,923,388 clickstream rows, 5,310,290 order lines.

## Summary

Eight findings change the numbers in the promotion report (F-01 to F-08); two of them, F-04 and F-05, mainly change how the numbers should be read. The report cannot be trusted as it stands: for 43 of 74 promotions it counts no views or cart adds, the app's order clock is an hour ahead for 14 months, and November 2025 revenue is counted twice. The original total looks closer to right than it is because the clock error and the double export move revenue in opposite directions. About a third of line value comes from one bulk buyer. Five questions need Finance, Sales or the platform owner and are listed at the end.

## Reconciliation

| Stage | Rows | Delta | Reason |
|---|---|---|---|
| Orders: raw | 5,310,290 | | 25 export files |
| Orders: deduped | 5,089,479 | -220,811 | November 2025 re-exported 2026-01-05; later export kept |
| Corrections: raw | 1,891 | | parsed rows |
| Corrections: deduped | 1,889 | -2 | exact repeats |
| Corrections: applicable | 1,884 | -5 | no matching order line |
| Clickstream old: raw | 35,338,244 | | 30 files |
| Clickstream old: in window | 35,338,131 | -113 | before 2024-10-01 |
| Clickstream new: raw | 72,585,144 | | 9,199 files |
| Clickstream new: in window | 72,584,674 | -470 | on or after 2026-10-01 |
| Clickstream new: deduped | 72,155,179 | -429,495 | resend file 2026-02-16 |
| Clickstream curated | 107,493,310 | | 107,923,388 minus 583 minus 429,495 |
| All three sources, raw to curated | 113,235,569 to 112,584,673 | -650,896 | 583 outside the window, 429,495 resent events, 220,811 earlier November lines, 2 repeat corrections, 5 corrections with no order line; 0 unexplained (curated = 107,493,310 events + 5,089,479 order lines + 1,884 corrections) |

## Findings, ranked by risk

### F-01: Event names changed at the migration; Severity: High
- **What it is:** new layout calls events `view` and `add_to_cart`; the report counts `page_view` and `cart_add`.
- **How I detected it:** event_type counts per layout (T6); report logic replayed in Spark (X5, D3).
- **Scale:** report counts 31,745,941 of 35,338,244 old rows and 3,437,401 of 72,585,144 new rows.
- **Effect on the client's number:** 43 of 74 promotions show 0 views and 0 cart adds; views 1,924,257 to 5,548,101 and carts 264,640 to 761,842 after mapping.
- **What I did about it:** map to one vocabulary, quarantine unknown names (ADR-005).
- **Residual risk:** a future rename is quarantined, not silently lost.

### F-02: App order clock one hour ahead; Severity: High
- **What it is:** every app order from 2025-03-01 to 2026-04-30 (724,621 orders) has `order_ts` about 3,600 s after its purchase event; elsewhere 5 to 59 s.
- **How I detected it:** order time minus purchase event time by month, channel and city (X1); promo-coded lines against their promotion window (event clock 78,378 of 78,833; order clock 42,427).
- **Scale:** 1,274,179 raw lines; 636 orders in the wrong calendar month.
- **Effect:** after dedupe +52.5M GHS and orders 180,135 to 201,990 across 43 promotions.
- **What I did about it:** correct by evidence per order, keep the raw time, quarantine anything that still does not fit (ADR-004).
- **Residual risk:** the cause is unknown; the event clock is the better fit, not proven.

### F-03: November 2025 exported twice; Severity: High
- **What it is:** 220,811 order lines appear in the 2025-12-02 and 2026-01-05 exports; the second has updated statuses.
- **How I detected it:** duplicate (order_id, line_no) keys (T7); status transitions (D2).
- **Scale:** 220,811 lines; status differs on 31,012 (28,123 to delivered, 1,751 to cancelled, 1,138 to returned); no backward moves.
- **Effect:** -40.7M GHS across FS2511A, FS2511B, FS2511C and BLACKFRI25.
- **What I did about it:** keep the later export, quarantine the earlier (ADR-003).
- **Residual risk:** Finance has not confirmed the later export is the authority.

### F-04: One bulk buyer; Severity: High (interpretation)
- **What it is:** customer 100001 (also C0100001 after the id format change) has 29,668 lines of 50 or more units, 11,468 orders, 2.13bn GHS.
- **How I detected it:** quantity distribution (X3).
- **Scale:** about 32% of gross line value across all statuses.
- **Effect:** corrected promotion revenue 462.4M GHS; 300.5M without this customer (-35.0%).
- **What I did about it:** kept and flagged; every revenue column has an ex-bulk twin (ADR-005).
- **Residual risk:** whether this buyer is promotion-driven is unknown.

### F-05: Statuses frozen at export; Severity: Medium-High
- **What it is:** each export records status as of its date; only November was refreshed.
- **How I detected it:** pending is 7 to 14% of every export and 0 in the re-export (D2).
- **Scale:** 554,092 lines outside November still pending; in November 9.3% of pending ended cancelled or returned.
- **Effect:** excluding returned lowers promotion revenue by 14.7M GHS, excluding pending too by 82.3M (17.8%).
- **What I did about it:** keep every status; the headline revenue is labelled provisional and variants are published (ADR-005).
- **Residual risk:** the true final statuses are unknown.

### F-06: Promo price shown, no discount on the order line; Severity: Medium
- **What it is:** 55,371 order lines inside promo windows have a purchase event at the promised promo price while the line has no code and no discount.
- **How I detected it:** event price against line price (X4, X6). The first count (43,550 events) skipped products that had a coded sibling line; corrected in Stage 3 and confirmed by a second method on the raw files (`read_tests8.py`).
- **Scale:** 15.0% of the 369,913 purchases; separate from the 1,884 FS2603A lines. A product counts once one of its clicks is inside the window; requiring all clicks gives 55,318 [Assumption].
- **Effect:** revenue may be overstated by up to 20,620,030.26 GHS across all statuses (quantity x (unit price - event price)).
- **What I did about it:** flagged, not changed (ADR-005).
- **Residual risk:** needs Finance to say what customers paid.

### F-07: Finance corrections; Severity: Medium
- **What it is:** 1,891 rows: 1,884 FS2603A app lines whose discount was never recorded, 5 refund complaints with no order, 2 repeats.
- **How I detected it:** CSV parse, left anti join, apply twice (C1 to C3, X2).
- **Scale:** 347,582.51 GHS of discount over 1,884 lines.
- **Effect:** -0.34M GHS on one promotion, only after the clock fix.
- **What I did about it:** apply as idempotent replacement, keep original, quarantine 7 (ADR-006).
- **Residual risk:** the 5 refunds are unresolved.

### F-08: Free gifts; Severity: Medium
- **What it is:** zero-price `FREEGIFT` lines (11,637 raw, 10,773 after dedupe).
- **How I detected it:** zero price by promo code and event type (T5, D7).
- **Scale:** list value 808,261.82 GHS; no cost column; no gift-only orders.
- **Effect:** 25 promotions change by small purchase and order counts, no revenue.
- **What I did about it:** kept and flagged; `_all` and `_paid` metrics (ADR-005).
- **Residual risk:** gift cost cannot be reported.

### F-09: Resent events; Severity: Low for the report
- **What it is:** 429,495 events delivered twice, all second copies in one file, `ingest_date=2026-02-16/part-00001-resend.parquet`.
- **How I detected it:** repeated event_id (T1, R1, D1); identical in every other column.
- **Scale:** 20,411 purchases among them; 100% of the row-count gap against the quoted 107,493,893.
- **Effect:** none in any promotion window; inflates totals.
- **What I did about it:** earliest ingest kept, rest quarantined (ADR-003).
- **Residual risk:** the quoted figure's source is not on disk.

### F-10: Two-day hole at the platform migration; Severity: Low for the report
- **What it is:** 258 events on 2025-07-12 and 87 on 2025-07-13 against 105k to 120k a day; no orders on either day; order numbers unbroken.
- **How I detected it:** per-day counts across all folders (T3, D9).
- **Scale:** 2025-07-12 00:36 to 07-13 23:16.
- **Effect:** no promotion inside; 3 promotions have a comparison day in it.
- **What I did about it:** flagged, nothing imputed (ADR-004).
- **Residual risk:** cause unknown (unbroken order numbers suggest no orders were placed [Inference]; missing events cannot be proven).

### F-11: Window edges and late arrival; Severity: Low for the report
- **What it is:** 113 old events before 2024-10-01; 470 new events from 2026-10-01; 503,672 rows (158,061 old, 345,611 new) in another month's folder; late folders up to 2026-10-03 hold 24,637 in-window events.
- **Effect:** none on promotions (none within 3 days of an edge).
- **What I did about it:** window by event time; read all folders (ADR-004).

### F-12: Schema drift; Severity: Low once handled
- **What it is:** `customer_id` int64 to string; `price_ghs` to `price_pesewas`; `event_ts` naive to UTC; anonymous null to 0; partition names differ.
- **Scale:** mapping rule matches 2,894,210 of 2,894,210 orders.
- **What I did about it:** read separately, cast after read (ADR-002).

### F-13: Small items; Severity: Low
- 435 order lines before the product's `launched_on` (32 products); searches carry no product id (6,751,325 rows); product 10846 holds 13.5% of events (join skew).

## Looked wrong, is not wrong

| Apparent problem | Why it looks wrong | Why it is actually fine |
|---|---|---|
| Duplicate events across the migration | Two layouts for July 2025 | 0 shared event_ids |
| Overlapping old folders | Adjacent folders share 2 to 3 days | 0 shared event_ids; late delivery |
| Orders without clickstream | Two systems | 2,894,210 match both ways |
| Missing products | Reference joins | 0 unmatched |
| Bad promo windows | Local time columns | 0 overlaps, 0 ends before starts, event clock fits |
| Lagos or daylight saving shift | One city looks different | Shift follows channel, not city |
| Mean discount doubles | 12.71 to 27.86 | Discount equals pct x price x quantity on all 312,640 lines; mix of bulk buyer, appliances, dearer items |
| Busy days 2025-07-09, 07-11 | Events double | Promotions FS2507B and FS2507C |
| High January exports | 237,261 and 321,352 lines | December peak orders |
| Late 3 October folder | Outside the window | Holds 618 in-window events |

## Could not verify

- Why 2025-07-12 to 07-13 is empty (platform owner).
- Which statuses are revenue, and refreshed statuses for 554,092 lines (Finance).
- Whether the customers on the 55,371 promo-price lines were charged the promo price (Finance).
- Whether customer 100001 is a reseller and promotion-driven (Sales).
- Source of the quoted 107,493,893 events (no log on disk).
# Questions for the client

Nana is not available to answer, so each question carries the answer we assumed and what we did. Questions are numbered as they arise; each links to a finding or an assumption. Each question also says who holds the answer, why the client cannot supply it, and what it costs Nana while it is missing.

### Q-01

- **When:** Stage 2, 2026-12-15
- **To:** Platform owner (via Nana)
- **Finding:** F-10
- **Question:** Why are 2025-07-12 00:36 to 2025-07-13 23:16 almost empty (258 and 87 events against 105,000 to 120,000 a day)? Was the storefront down, or were events lost?
- **Answer we assumed:** The storefront took no orders: no orders on either day and order numbers run unbroken from 1,000,000 to 3,894,209 [Inference]. Missing events cannot be checked.
- **What we did:** Kept every observed row, nothing imputed. The gap is recorded in `ops.coverage_gaps` and promotions carry `coverage_flag`. Comparison days inside the gap are skipped.
- **Holder:** Platform owner (migration team)
- **Why the client cannot supply it:** Nana does not run the platform; the migration logs are held by the team that moved the storefront.
- **Cost to Nana while it is missing:** No promotion falls inside the gap. Three promotions (FS2507A, FS2506C, FS2506B) lose one comparison day each; if events were lost, activity for those days is understated.

### Q-02

- **When:** Stage 2, 2026-12-15
- **To:** Finance
- **Finding:** F-05
- **Question:** Which order statuses count as recognised revenue: delivered only, delivered and pending, or everything except cancelled?
- **Answer we assumed:** The old script's rule (everything except `cancelled`), labelled provisional, not Finance-approved.
- **What we did:** Curated keeps every status. The headline column is `revenue_ghs_provisional`; the table also carries delivered-only and excluding-returned variants.
- **Holder:** Finance
- **Why the client cannot supply it:** Revenue recognition is a Finance policy; Nana has two departments giving different answers (Marketing and Finance).
- **Cost to Nana while it is missing:** Promotion revenue is 14.7M GHS lower if returned lines are excluded and 82.3M GHS (17.8%) lower if pending lines are excluded too. This can change the Marketing versus Finance verdict.

### Q-03

- **When:** Stage 2, 2026-12-15
- **To:** Finance or the order system owner
- **Finding:** F-05
- **Question:** Can the current status of the 554,092 lines outside November 2025 that are still pending be supplied?
- **Answer we assumed:** Statuses stay as exported. In November, 9.3% of pending lines later became cancelled or returned (2,889 of 31,012); this is not applied to other months.
- **What we did:** Kept statuses as exported; recorded the November pattern as a risk.
- **Holder:** Order system owner
- **Why the client cannot supply it:** Statuses live in the order system; Nana has only the monthly exports.
- **Cost to Nana while it is missing:** Revenue for every month except November includes lines whose final status is unknown; promotion revenue may be overstated.

### Q-04

- **When:** Stage 2, 2026-12-15
- **To:** Finance
- **Finding:** F-03
- **Question:** Is the 2026-01-05 re-export of November 2025 the authoritative version?
- **Answer we assumed:** Yes: it has no pending lines, every status change moves forward (28,123 to delivered, 1,751 to cancelled, 1,138 to returned) and quantity, price and discount are identical.
- **What we did:** Kept the later export per (order_id, line_no), quarantined the 220,811 earlier lines with reason `superseded_export`. Raw is untouched.
- **Holder:** Finance
- **Why the client cannot supply it:** Nana did not run the export; Finance requested the re-export.
- **Cost to Nana while it is missing:** If the earlier export is the true one, 31,012 November lines carry a wrong status.

### Q-05

- **When:** Stage 2, 2026-12-15
- **To:** Finance
- **Finding:** F-06
- **Question:** Were customers charged the promo price on the 55,371 order lines inside promo windows whose purchase event shows the promised price but which have no promo code and no discount? And were they charged the lower price in the purchase events, at least 177 [Inference: from a test that skips products with a coded sibling line], outside any matching promotion window whose price is below the order line, again with no promo code and no discount?
- **Answer we assumed:** Not known for either group. The order lines are not changed.
- **What we did:** Flagged `suspect_unrecorded_discount`; the promo table publishes `suspect_unrecorded_discount_ghs` (quantity x (unit price - event price)) beside revenue. An event outside every matching window does not set this flag by itself.
- **Holder:** Finance
- **Why the client cannot supply it:** Only Finance can say what was charged; Nana sees reports, not payments.
- **Cost to Nana while it is missing:** If the promo price was charged, revenue for the 55,371 lines is overstated by the published exposure (20,620,030.26 GHS across all statuses). The exposure of these events (at least 177) has not been measured.

### Q-06

- **When:** Stage 2, 2026-12-15
- **To:** Sales or account management
- **Finding:** F-04
- **Question:** Is customer 100001 (also C0100001) a wholesale or reseller account, and are its orders driven by promotions?
- **Answer we assumed:** It appears to be wholesale-style activity (29,668 lines of 50 or more units, 11,468 orders, 2.13bn GHS) [Inference]; treated as legitimate business, kept.
- **What we did:** Kept; `is_bulk_customer` flag; every revenue column has an excluding-bulk twin.
- **Holder:** Sales
- **Why the client cannot supply it:** The account relationship is held by Sales.
- **Cost to Nana while it is missing:** About 35% of corrected promotion revenue (462.4M to 300.5M GHS) depends on the answer.

### Q-07

- **When:** Stage 2, 2026-12-15
- **To:** Finance
- **Finding:** F-07
- **Question:** What are the 5 "customer complaint refund" corrections (order ids KK-9xxxxxxx, 1,136.00 GHS in total) for? They match no order line.
- **Answer we assumed:** They were entered in error or belong to orders outside this history.
- **What we did:** Not applied; quarantined with reason `no_matching_order_line` and listed for Finance.
- **Holder:** Finance
- **Why the client cannot supply it:** Finance raised them on 2026-09-18.
- **Cost to Nana while it is missing:** Five refunds unresolved; no effect on promotion numbers.

### Q-08

- **When:** Stage 2, 2026-12-15
- **To:** Product or merchandising
- **Finding:** F-13
- **Question:** Why do 435 order lines (32 products) predate the product's `launched_on` date?
- **Answer we assumed:** Pre-orders, early releases or wrong reference dates.
- **What we did:** Kept; flagged `before_launch`.
- **Holder:** Product team
- **Why the client cannot supply it:** Nana does not maintain the product reference.
- **Cost to Nana while it is missing:** 435 of 5,089,479 lines; negligible.

### Q-09

- **When:** Stage 2, 2026-12-15
- **To:** Adwoa (analyst)
- **Finding:** F-01
- **Question:** Which event names should her SQL use: the old `page_view` and `cart_add`, or the new platform's `view` and `add_to_cart`?
- **Answer we assumed:** The old names, because her script uses them.
- **What we did:** The curated table uses `page_view`, `cart_add`, `purchase`, `search`, `wishlist`; the new names are mapped to them. Changing it needs one mapping change and a rebuild.
- **Holder:** Adwoa
- **Why the client cannot supply it:** A naming preference; Nana does not write the queries.
- **Cost to Nana while it is missing:** Adwoa's queries need rewriting if she wants the other names.

### Q-10

- **When:** Stage 2, 2026-12-15
- **To:** Nana and Adwoa
- **Finding:** F-10
- **Question:** What is a comparable ordinary day for measuring lift?
- **Answer we assumed:** Same weekday and hours at +/-7, 14, 21 and 28 days, with no overlapping promotion, outside coverage gaps, at least 4 valid days.
- **What we did:** Baseline and lift are computed on that rule; a promotion with fewer than 4 valid days is marked `baseline_insufficient`.
- **Holder:** Nana and Adwoa
- **Why the client cannot supply it:** A business definition.
- **Cost to Nana while it is missing:** Lift numbers depend on it; promotions near Black Friday or December peaks may be compared with unusual days.

### Q-11

- **When:** Stage 2, 2026-12-15
- **To:** App team
- **Finding:** F-02
- **Question:** Why are `order_ts` values for every app order between 2025-03-01 and 2026-04-30 one hour ahead of the purchase event?
- **Answer we assumed:** The event clock is right: promo-coded lines fall in their promotion window for 78,378 of 78,833 lines by event time and 42,427 by order time.
- **What we did:** Corrected only app orders whose offset is 3,605 to 3,659 s; kept `order_ts_raw`; any other offset is quarantined `order_ts_inconsistent`.
- **Holder:** App team
- **Why the client cannot supply it:** The clock setting sits in the app.
- **Cost to Nana while it is missing:** If the order clock is the right one, order counts per promotion are off by up to 21,855 orders and 52.5M GHS.

### Q-12

- **When:** Stage 2, 2026-12-15
- **To:** The owner of the export tool
- **Finding:** F-09
- **Question:** What is the source of the quoted 107,493,893 events? No log is on disk.
- **Answer we assumed:** It counts distinct events; it equals the distinct `event_id` count after removing the 429,495 repeated rows.
- **What we did:** Reconciled by data; the repeats come from one resend file (`ingest_date=2026-02-16/part-00001-resend.parquet`) and are quarantined as `duplicate_event_id`.
- **Holder:** Export tool owner
- **Why the client cannot supply it:** The figure was supplied outside the data.
- **Cost to Nana while it is missing:** None on the numbers; the reconciliation stands on counts only.

### Q-13

- **When:** Stage 2, 2026-12-15
- **To:** Finance
- **Finding:** F-08
- **Question:** What does each free gift cost the business? The products reference has no cost column.
- **Answer we assumed:** Unknown.
- **What we did:** Gift list value (808,261.82 GHS across 10,773 lines) is reported and labelled as list value, not cost.
- **Holder:** Finance
- **Why the client cannot supply it:** Cost data is not in any file supplied.
- **Cost to Nana while it is missing:** Promotion profitability cannot include gift cost; the promotion verdict is on revenue and activity only.

### Q-14

- **When:** Stage 2, written 2026-12-16
- **To:** Marketing
- **Finding:** Assumption (no finding number)
- **Question:** Are promotion start and end times in the promotions file local time, and in which time zone?
- **Answer we assumed:** Africa/Accra = UTC+0, no daylight saving.
- **What we did:** Read as UTC.
- **Holder:** Marketing
- **Why the client cannot supply it:** The promotions file labels the times as local and states no time zone.
- **Cost to Nana while it is missing:** If the assumption is wrong, comparison windows and promotion counts shift by the offset.
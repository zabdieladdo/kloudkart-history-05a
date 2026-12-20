# ADR-005: Define promotion metrics on a canonical vocabulary and publish flagged variants instead of removing data

- **Status:** Accepted
- **Date:** 2026-12-15
- **Revised:** 2026-12-16 (clean-up of Decisions 6 and 8; observed check-run timings added; Stage 6 one-month timing added)
- **Decision owner:** Zabdiel
- **Lab:** 05A only

## Context

The analyst script counts the exact strings `page_view`, `cart_add`, `purchase`. The new layout uses `view` and `add_to_cart`, so 43 of the 74 promotions show 0 views and 0 cart adds [Observed]. After mapping, views in promo windows go from 1,924,257 to 5,548,101 and cart adds from 264,640 to 761,842.

Gifts [Observed]: 11,637 zero-price lines, all `FREEGIFT`; 10,773 after dedupe, equal to the 10,773 zero-price purchase events. No gift-only orders; no gift purchase without a gift line; no cost column in the products reference. List value of gifts given: 808,261.82 GHS. Excluding gifts changes counts for 25 promotions, no revenue.

Statuses: same four values in both eras. The script excludes only `cancelled`. After dedupe, 554,092 lines outside November are still pending; in November, 9.3% of pending lines ended cancelled or returned. Revenue in promo windows (after all fixes) falls 14.7M GHS if returned lines are excluded and 82.3M (17.8%) if pending is excluded too. Delivered-only is published but not used for the promotion verdict, because export timing biases it: about 70% of orders placed 2 to 6 days before an export are still pending in it, so it understates 12 promotions and overstates 31 [Observed, Stage 3].

Bulk buyer: one customer (100001, also seen as C0100001) has 29,668 lines of 50 or more units, about 2.13 billion GHS over the two years, 32% of gross line value. Excluding that customer takes corrected promotion revenue from 462.4M to 300.5M GHS (-35.0%). No other customer has a line of 50 or more units [Observed, Stage 3].

Promo price without a discount: 55,371 order lines inside promo windows have a purchase event at the promised promo price while the line has no code and no discount (read_tests6 X6, corrected in Stage 3 from 43,550 events, which skipped products with a coded sibling line). Exposure 20,620,030.26 GHS across all statuses. A product counts once one of its clicks is inside the window; requiring all clicks gives 55,318 [Assumption]. This is separate from the 1,884 FS2603A promo-coded lines with discount 0, which the corrections cover.

The brief asks for lift against comparable ordinary days; the analyst script does not compute it.

## Decision

1. Canonical vocabulary: `page_view`, `cart_add`, `purchase`, `search`, `wishlist` (the names the analyst script and Adwoa's queries already use; the mapping is one config table, so Q-09 can flip it with a rebuild); `view` and `add_to_cart` map to the first two; anything else is quarantined `unknown_event_type`. Test: daily counts show no step across the 2025-07 migration.
2. Gifts are kept and flagged: `is_gift_line` (unit price 0, code FREEGIFT) and `is_gift_event` (price 0 on a non-search event). The promo table reports `_all` and `_paid` versions of views, carts, purchases and conversion. Definitions, so each ratio has a matching numerator and denominator: `views_paid` = page views with price above 0; `cart_adds_paid` = cart adds with price above 0; `purchases_paid` = purchase events with price above 0; `view_to_buy_all` = `purchases_all` / `views_all`; `view_to_buy_paid` = `purchases_paid` / `views_paid`. The ratio is a ratio of event counts, not of sessions, and is labelled that way. `orders` counts distinct orders; `orders_paid` counts distinct orders with at least one non-gift line. Revenue includes gifts at 0; gift list value is a separate column labelled list value, not cost.
3. Curated keeps every status. The headline column is `revenue_ghs_provisional`: the original script's rule (excludes `cancelled`), kept for comparability and labelled provisional, not Finance-approved recognised revenue (Q-02). Published variants: delivered only; excluding returned; each with an excluding-bulk twin. Finance chooses the recognised set. Delivered-only is published but not used for the promotion verdict, because export timing biases it (see Context).
4. Bulk: `is_bulk_customer` is set when a customer has at least 100 order lines of 50 or more units (`BULK_MIN_LINES` = 100, `BULK_LINE_QTY` = 50, one place in config), counted over the full deduplicated curated history. The classification is computed once per full rebuild and stored in `curated.bulk_customers` with the constants it was built with; a month reprocess only reads it and stops if the table is missing or was built with other constants, so a month rebuild equals the full rebuild. Rows stay in curated; every revenue column has an ex-bulk twin; headline revenue is unchanged. The data shows wholesale-style buying; that this is a legitimate reseller account is an inference to confirm with Sales (Q-06), not a finding.
5. Lines where the event price fits the promo percentage but the line has no code or discount are not changed; `suspect_unrecorded_discount = true`, and the promo table publishes `suspect_unrecorded_discount_ghs` (quantity x (unit price - event price)).
6. Lift compares each promotion window with the same hours on comparable ordinary days: candidate offsets of +/-7, 14, 21 and 28 days. A day is skipped when a promotion in the same category, or for all categories, overlaps those hours; when it overlaps a coverage gap (a silence of 12 hours or more; the threshold is a named constant in `common.py`); or when it is outside the data. At least 4 valid days are needed, else `baseline_insufficient` [Assumption: confirm with Nana and Adwoa; Q-10]. Observed: 4 to 8 valid days per promotion, none `baseline_insufficient`; three promotions each lost one comparison day to the July 2025 gap and kept 7 valid days [Observed]. A gap inside the promotion's own window is only flagged `window_in_gap` and its lift is still calculated; no promotion has that flag today [from the code, not run]. Outages shorter than 12 hours are not detected.
7. 435 lines dated before the product's `launched_on` (32 products): kept, flagged `before_launch`; the cause could be pre-orders, early releases or wrong reference dates (Q-08).
8. The promo table is derived data and is never left stale. The full rebuild and the one-month reprocess both end by rebuilding it from the curated tables under the same writer lock, and the table records the snapshot ids of `curated.events` and `curated.order_lines` it was built from. A check (`promo_table.py --check`) compares those ids with the current snapshots and reports stale if they differ; it exits 0 when current and 3 when stale. If the refresh fails, the job exits with an error, the previous promo table stays in place (an Iceberg overwrite is atomic) and the ledger marks the run `PROMO_STALE`. A failure before the promo step is recorded as `FAILED`, and a killed job cannot write a ledger row, so the check, not the ledger, is what detects a stale table after a crash. Any new snapshot of the two source tables, including compaction, counts as a change and costs one refresh. The two snapshot id columns change on every run and are left out of the content hash. Known blind spot: the check does not see new promotions or products, so after a rebuild stopped between the promotions or products write and the events write it can report current while those are new [from the code, not run].

## Alternatives considered

### Alternative A: keep the script's vocabulary
- **Why rejected:** silent zero views and carts for 43 promotions.

### Alternative B: drop gifts, bulk lines or pending orders
- **Why it is attractive:** cleaner headline.
- **Why rejected:** each removal is a business choice (35% of revenue for bulk, 18% for pending); hiding it decides Marketing against Finance for Nana.

### Alternative C: one revenue definition
- **Why rejected:** Marketing and Finance already disagree; the variants show how far apart they are.

### Alternative D: apply the promo price to lines missing a discount
- **Why it is attractive:** might recover revenue accuracy.
- **Why rejected:** no evidence the customers were charged the promo price; Finance has to say.

### Alternative E: identify the bulk buyer by customer id or by share of revenue
- **Why it is attractive:** an id match is the simplest code; a revenue share needs no unit threshold.
- **Why rejected:** hardcoding 100001 cannot find a second bulk buyer; a revenue share could flag legitimate customers who buy expensive products.

### Alternative F: leave the promo table to a separate step, or compute it as a view
- **Why it is attractive:** the month job stays at about 78 s; a view is never out of date.
- **Why rejected:** a separate step is easy to forget, and the analyst's report then disagrees with curated with no signal. A view would recompute lift over 112.6M rows at query time, about 70 s of work each time.

## Consequences

- **What this buys:** comparable views, carts and conversion across the migration; a headline Nana can reconcile to the old script plus named, measured changes.
- **What this costs:** more columns; the reader must pick `_all` or `_paid`, headline or ex-bulk. The one-month reprocess grows from 77.9 s (before the refresh) to 137.3 s warm median with the refresh (cold 136.1 s, slowest 147.1 s; Stage 6, month 2025-11) against the 180 s target [Observed, `runtime_report.md`, Section 2]. The earlier estimate of about 148 s (77.9 s plus the 70.4 s the promo table took on its own, deliberately high) was close to the slowest measured run. Two check runs of month 2026-03 with the refresh took 111.0 s and 86.8 s (refresh 50.1 s and 42.7 s), peaking at 5.79 of 6 GiB with two runs and hash checks in one process [Observed; check runs, not benchmarks]. In the Stage 6 full rebuild the promo step took 50.1 s (median of three warm runs; range 45.8 to 58.9 s over four runs).
- **What it costs the client if I am wrong:** a wrong revenue variant could shift the promotion verdict; all variants are published to prevent a single wrong number.
- **What would make me revisit this:** Finance's revenue rule; a product cost column; a new event type; Sales explaining the bulk buyer (Q-06); a second bulk customer or a materially different purchasing distribution; a one-month time above 3 minutes (then refresh only the promotions the month touches).

## What this survives

A new event type from the platform (quarantined, not dropped); the original script reproduced on raw data and compared per promotion (read_tests7 D3: 74 of 74 match on the dev copy); a promotion overlapping a gap or a duplicated month (flagged); the bulk classification at thresholds 1, 100 and 1,000 lines on full history (observed: customer 100001, 29,668 lines, at all three; on the dev copy, a roughly 2% sample, 100001 with 581 lines at 1 and 100 and nobody at 1,000); a promo table older than the curated tables (on the dev copy a refresh made to fail left the previous table, exited non-zero and the check reported stale; a rerun refreshed it).
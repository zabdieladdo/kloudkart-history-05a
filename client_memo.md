# Memo to Nana

**From:** Zabdiel  
**Date:** 16 December 2026  
**Subject:** What the promotion history shows, and how far to trust it

**Recommendation:** keep next quarter's promotion budget controlled, and do not raise it because traffic is higher. Confidence: medium. What would change it: Finance's approved revenue definition and the product costs, which I do not have.

## What I found

Most of the extra sales during promotions come with more visitors, not with a higher share of visitors buying. The typical promotion gets about 25 times the views and about 27 times the paid purchases of the same hours on comparable ordinary days. The share of views ending in a paid purchase rises only slightly: about 6% better for the typical promotion. Thirteen of the 74 promotions show no improvement, including both Black Fridays, where views roughly doubled but that share fell by about 3% and 2%.

The old report was wrong. It missed the newer event names, so 43 of the 74 promotions showed zero views and zero cart additions. Its revenue (GHS 451 million) looked close to the corrected GHS 462 million only because errors offset each other: re-sent orders counted twice (GHS 40.7 million too high) against app orders recorded an hour late that fell outside their promotion window (GHS 52.5 million too low).

Revenue depends on Finance's definition. Everything except cancelled orders gives GHS 462.4 million. Excluding returned items takes off GHS 14.7 million, and excluding orders still pending too takes off GHS 82.3 million in total (17.8%). I did not use delivered-only revenue to judge promotions: recent orders are still pending, so it understates 12 promotions and overstates 31.

One customer matters. Customer 100001 buys in very large quantities: about 32% of all sales value and 35% of promotion revenue. Without them, promotion revenue falls from GHS 462.4 million to GHS 300.5 million.

A pricing question: 55,371 order lines, about GHS 20.6 million, carry the promotion price but record no discount. If the discount was in fact given, revenue is overstated by up to that amount.

## What I built

| What you asked for | Status | Evidence |
|---|---|---|
| Numbers you can trust | Every record accounted for, none unexplained | `data_findings.md` |
| A report Adwoa can run | Runs within her laptop's limits in about 10 seconds; not yet tried on her own machine | `improvement.md` |
| Rebuild within the time limits | All history about 17 minutes (limit 20); one month about 2.3 (limit 3) | `runtime_report.md` |

Adwoa's version lacks the comparison with ordinary days, and its data copy must be refreshed after each rebuild.

## What I recommend

Work from revenue excluding cancelled and returned orders (GHS 447.7 million), with delivered-only revenue (GHS 380.1 million) shown as a floor. This is provisional until Finance approves the definition.

Do not automatically repeat or discontinue the 13 promotions that did not improve; review their extra sales, discount spend and objectives first. Promotions attract shoppers; the evidence does not yet show the extra sales cover the cost of discounts and gifts.

**Decision requested:** approve the provisional revenue definition, confirm the comparison method with Adwoa, and review the 13 promotions. I will ask Sales about customer 100001 and Finance about the 55,371 lines.

## What I could not stand behind

- The revenue Finance will approve, and product costs (free gifts are worth about GHS 808,262 at list price, not cost).
- Whether the comparison periods are appropriate: the same hours on the same weekday, 7 to 28 days either side.
- 435 order lines dated before their product's recorded launch date.
- About two days missing in July 2025 (12 and 13 July); outages under 12 hours would not be detected.
- The four November 2025 promotions depend on orders exported twice with different statuses; I used the later export.
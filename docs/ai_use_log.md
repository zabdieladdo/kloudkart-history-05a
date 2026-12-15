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

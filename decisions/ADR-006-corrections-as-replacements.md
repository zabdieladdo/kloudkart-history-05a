# ADR-006: Apply Finance corrections as idempotent replacements with the original kept and unmatched rows quarantined

- **Status:** Accepted
- **Date:** 2026-12-15
- **Decision owner:** Zabdiel

## Context

Finance's file has 1,891 rows (header excluded; parsed with a CSV reader and with Spark, both 1,891) with columns `order_id, line_no, correct_discount_ghs, reason, raised_on` [Observed].
- 1,889 distinct keys; 2 keys repeat as exact copies (no conflicting values).
- 5 rows ("customer complaint refund") match no order line.
- 1,884 lines match: all promo FS2603A, app orders on 2026-03-17 19:00 to 21:00 (order time), all with exported discount 0, and the correct value is exactly 25% of the line (the promo percentage). 116 are cancelled and 75 returned.
- Applying as a replacement twice changes 0 lines the second time; applying as an added amount doubles the total (347,582.51 to 695,165.02). A plain join of all rows to deduped orders returns 1,886 rows for 1,884 lines, so corrections must be deduped first.
- Effect: -0.34M GHS in one promotion, but only 198,484 of 337,040 GHS lands in the window if the app clock is not fixed first.

The brief requires the correction list applied with a before/after view, and (mid-lab) every corrected line saying why.

## Decision

Treat each correction as a replacement of the line's discount: dedupe the corrections on `(order_id, line_no)`, apply after order dedupe and the clock fix, keep `discount_ghs_original`, set `discount_ghs` to the corrected value, assert the corrected discount does not exceed the line value. Quarantine the 2 repeats (`duplicate_correction_key`) and the 5 unmatched (`no_matching_order_line`) and report them to Finance. Apply regardless of order status. Add `correction_reason` as a nullable column after the first build and fill it for corrected rows only (the mid-lab change; metadata operation plus one commit).

## Alternatives considered

### Alternative A: add the value to the exported discount
- **Why it is attractive:** reads like a "correction".
- **Why rejected:** not safe to rerun (doubles on the second run); the column name and the 25% result say replacement.

### Alternative B: edit the raw orders
- **Why rejected:** raw is read-only evidence and the auditor needs before and after.

### Alternative C: drop unmatched rows silently
- **Why rejected:** the refunds are real requests Finance must see.

## Consequences

- **What this buys:** run-twice safety; before and after per line; a clean list for Finance.
- **What this costs:** a second discount column and a reason column.
- **What it costs the client if I am wrong:** if corrections were meant as increments, the effect is the same on the first run (the exported value is 0 on every matched line) but a future correction on a non-zero line would be wrong; guarded by an assertion and a Finance question.
- **What would make me revisit this:** a correction on a line with a non-zero exported discount; a correction naming a different field.

## What this survives

Applying the corrections twice (hash unchanged); a corrections file with the same row repeated; a correction for a line that does not exist (quarantined); a correction raised for a re-exported line (applied to the surviving version).

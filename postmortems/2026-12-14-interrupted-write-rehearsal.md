# Postmortem: Interrupted Iceberg Write

**REHEARSAL on a practice table, not a graded drill**

**Date:** 14 December 2026  
**Project:** Kloud Kart — Lab 05A  
**Incident type:** Controlled failure injection  
**Environment:** Spark 4.1.2, Iceberg 1.11.0  
**Affected table:** `lake.learning.orphan_test_v3`  
**Owner:** Data Engineering  
**Status:** Resolved

This rehearsal provides recovery evidence and a template for the two required Lab 05A pipeline drill postmortems. It does not replace either graded drill.

## 1. Incident summary

A Spark application attempting to append 20 million synthetic records to an isolated Iceberg table was deliberately terminated during its write stage.

Four of sixteen write tasks completed before the driver was terminated with exit status 137.

The interrupted write left four unreferenced Parquet files occupying 362,432,167 bytes. The original committed snapshot remained intact, and the table continued to return its single baseline record.

## 2. Timeline and recovery duration

All times are UTC on 14 December 2026.

| Time | Event |
|---|---|
| 15:08:30 | Baseline snapshot committed |
| 15:08:50 | Practice write application launched |
| 15:09:38 | Iceberg write stage started |
| 15:09:44 | First partition completed |
| 15:09:46 | Spark driver deliberately terminated |
| Immediately after 15:09:46 | Failure detected through application termination and exit status 137; exact detection timestamp not recorded |
| 15:09:47 | Orphan-cleanup cutoff selected, one second after writer termination |
| Between termination and discovery | Writer absence confirmed, snapshot inspected, physical files identified, SQL retention restriction encountered and Action API compatibility established |
| Approximately 15:16:50 | Non-deleting Action API discovery performed |
| 15:17:48 | Controlled cleanup application launched |
| After 15:17:52 | Four orphan files removed and snapshot integrity verified; exact completion timestamp not captured |

### Recovery duration

| Measurement | Duration |
|---|---|
| Termination to orphan discovery | Approximately 7 minutes 4 seconds |
| Termination to cleanup application launch | 8 minutes 2 seconds |
| Termination to verified clean state | More than 8 minutes 6 seconds; exact duration unavailable |

A substantial portion of the recovery interval was spent investigating the SQL retention restriction, identifying an alternative recovery mechanism and validating the Action API.

The individual investigation steps were not timed separately, so their precise contribution cannot be established.

The recovery cost was therefore not simply the time required to remove four files. Diagnosis, safety checks and verification were significant parts of the operation.

**Measurement limitation:** The final successful validation message did not contain a timestamp. Future drills must record detection, recovery start and verified completion times explicitly.

## 3. Impact

### Data and operational impact

- No committed records were lost.
- No incomplete records were published through a new committed snapshot.
- Four unreferenced files remained after interruption.
- Approximately 362.43 MB of storage required reclamation.
- No production tables or raw exports were targeted.
- No rollback was required.

### Impact on Nana's numbers

**None: synthetic data, no production table or raw export involved.**

No promotion budget decisions, revenue calculations or Finance corrections were affected.

### Reader visibility — could Adwoa have seen a half-written result?

**[Inference from table history]**

The latest snapshot was committed at 15:08:30, before the interrupted write started at 15:08:50.

The snapshot history and current table reference showed no subsequent committed snapshot from the failed write.

| Evidence | Observed result |
|---|---|
| Latest committed snapshot | 6971722433511694755 |
| Snapshot commit time | 15:08:30.965 UTC |
| New snapshot from failed write | None |
| Visible records after interruption | 1 |
| Visible baseline record | `id=1, payload=baseline` |
| Unreferenced files | 4 |

A reader querying the committed Iceberg table could therefore not have seen rows from the failed append.

This conclusion is inferred from table history, snapshot references and logical record validation. A concurrent reader was not tested during this successful interrupted-write rehearsal.

The conclusion applies to the tested single-table, single-commit operation. It does not automatically extend to pipelines publishing multiple tables or performing multiple independent commits.

## 4. Detection

The failure was detected through the Spark application's exit status, process inspection and Iceberg metadata queries.

The application returned exit status 137 after deliberate driver termination.

The following evidence was inspected:

- Current snapshot.
- Snapshot history.
- Current table reference.
- Committed data files.
- Visible records.
- Physical Parquet files.

Filesystem inspection revealed five physical Parquet files, while the committed snapshot referenced only one.

The Iceberg Action API subsequently identified the exact four orphan files.

The discrepancy between physical files and committed table metadata established that storage artifacts remained from the interrupted write without becoming part of the visible table state.

## 5. Root cause and contributing factors

The immediate cause was deliberate termination of the Spark driver before the table-level commit completed.

The completed write tasks had already produced physical data files, but the application did not commit a new table snapshot.

An earlier manual interruption attempt occurred after the table-level commit. Automated interruption triggered by the first completed write task resolved this timing problem.

The runbook assumed that the SQL orphan-removal procedure permitted an immediate cleanup cutoff.

The installed Iceberg version rejected this cutoff because the SQL procedure enforces a minimum retention interval of 24 hours.

This restriction required additional investigation and validation of the Action API.

## 6. Recovery actions

1. Confirmed the failed writer had stopped.
2. Verified the original committed snapshot.
3. Confirmed the baseline record remained readable.
4. Compared physical files with committed metadata.
5. Tested the default SQL orphan-discovery procedure.
6. Established that SQL rejects retention intervals below 24 hours.
7. Recorded the controlled cutoff as `2026-12-14T15:09:47Z`.
8. Verified Action API compatibility.
9. Discovered orphan candidates using a non-deleting callback.
10. Removed only the four explicitly approved orphan files through Iceberg FileIO.
11. Revalidated the committed snapshot, baseline record and remaining physical files.
12. Confirmed zero remaining orphan candidates under the tested cutoff.

No warehouse files were deleted manually using shell commands.

## 7. What the runbook got right

- Verify snapshot integrity before recovery.
- Stop active writers before orphan maintenance.
- Preserve the original committed data.
- Review orphan candidates before deletion.
- Avoid unnecessary rollback.
- Validate data after cleanup.
- Preserve recovery evidence.
- Distinguish physical files from logically visible records.

## 8. What the runbook got wrong

The proposed immediate SQL cleanup procedure was incompatible with the installed Iceberg version's minimum retention restriction.

The default SQL dry run returned no eligible files because the newly created orphan files were younger than the default three-day retention threshold.

An empty dry run did not establish that no orphan files existed.

The runbook needed to distinguish:

- Routine orphan maintenance from exceptional, isolated recovery.
- Business-data recovery from physical storage reclamation.
- Practice-specific recovery experiments from reusable operational procedures.
- Inferred reader visibility from directly observed concurrent-reader behaviour.

The rehearsal also exposed a measurement gap: the exact verified completion timestamp was not captured.

The retention instructions and operational guidance were corrected in the subsequent runbook revisions and consolidated into version 1.4.

## 9. Final validation

| Metric | Before cleanup | After cleanup |
|---|---:|---:|
| Physical Parquet files | 5 | 1 |
| Orphan candidates | 4 | 0 |
| Committed data files | 1 | 1 |
| Visible records | 1 | 1 |
| Physical Parquet storage | 362,432,867 bytes | 700 bytes |
| Current snapshot | 6971722433511694755 | 6971722433511694755 |

| Final check | Result |
|---|---|
| Files removed | 4 |
| Bytes reclaimed | 362,432,167 |
| Storage reclaimed | 362.43 MB |
| Remaining orphan candidates under tested cutoff | 0 |
| Original baseline record preserved | PASS |
| Snapshot integrity | PASS |
| Controlled orphan cleanup | PASS |

**Overall rehearsal result: PASS.**

The result establishes successful recovery and orphan removal in the isolated practice environment. Production pipeline recovery validation remains outstanding.

## 10. Follow-up actions

| Action | Owner | Target date | Status |
|---|---|---|---|
| Correct retention instructions and distinguish routine from exceptional cleanup | Data Engineering | 2026-12-14 | Done in revised guidance, consolidated in v1.4 |
| Add explicit reader-visibility assessment to the runbook | Data Engineering | 2026-12-14 | Documented in v1.4 |
| Add recovery fallback when the run ledger is unavailable | Data Engineering | 2026-12-14 | Documented in v1.4 |
| Document single-writer maintenance requirements | Data Engineering | 2026-12-14 | Done: documented; the single-writer lock is implemented (runbook Section 9) |
| Commit a parameterised `work/tools/orphan_cleanup.py` supporting discovery, approved-candidate removal, UTC cutoff and expected snapshot validation | Data Engineering | 2026-12-15 | Done: 13 of 13 scratch checks |
| Test the tracked cleanup utility from a clean clone | Data Engineering | 2026-12-15 | Open: only the scratch test (13 of 13) has passed; the clean-clone test is listed as open in runbook Section 9 |
| Implement routine orphan maintenance | Data Engineering | 2026-12-16 | Done as a job (`work/jobs/maintenance.py`); `--apply` is not used on the full tables until the first drill is over |
| Capture explicit detection and verified completion timestamps during recovery | Data Engineering | 2026-12-17 | Open: to be done in the first graded drill, which has not been received |
| Perform both required recovery drills against the completed pipeline | Data Engineering | 2026-12-17 | Open: neither graded drill has been received from the instructor |
| Complete separate postmortems and incorporate drill findings into the runbook | Data Engineering | 2026-12-18 | Open: due within a day of each graded drill |

The follow-up dates are planned engineering targets rather than independently confirmed module deadlines. Statuses are as of 18 December 2026; the detail is in `runbooks/recovery.md`, Section 9.

## 11. Conclusion

The experiment demonstrated snapshot-level atomicity and controlled orphan reclamation in the isolated learning environment.

Based on the table's snapshot history, Adwoa could not have received rows from the uncommitted append through the committed Iceberg table. This is an inference from metadata and logical validation, not an observation from a concurrent-reader test.

No production data or business metrics were affected.

The rehearsal also demonstrated that restoring access to verified business data and reclaiming physical storage are separate recovery activities.

Immediate orphan removal is an exceptional recovery operation, not the default production maintenance policy.

The remaining work is to implement a reusable, tracked cleanup utility and validate the recovery procedures against the completed Kloud Kart pipeline during the two required graded drills.
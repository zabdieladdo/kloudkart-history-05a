# Kloud Kart — Batch Pipeline Recovery Runbook

**Version:** 1.4  
**Status:** Pre-drill — scratch-table rehearsal passed; production dependencies pending  
**Owner:** Data Engineering  
**Scope:** Lab 05A historical batch pipeline  
**Last updated:** 14 December 2026

## Quick reference — both drills

Run from the repository root. Commands containing placeholders or marked pending must be adapted before execution.

Do not start Spark SQL alongside another Spark application.

Timestamp every stage (private, git-ignored):

```bash
mkdir -p evidence/incidents
mark() { echo "$(date -u +%FT%TZ) $*" | tee -a evidence/incidents/drill_log.txt; }
mark "detected: <what you saw>"
mark "recovery started"
mark "verified clean"
```

`mark` exists only in the terminal where its definition line was run. In every new terminal, run the `mark() { … }` line again before using it.

### Drill 05A-1 — Interrupted write

```bash
date -u
git rev-parse HEAD
docker compose ps
docker compose top spark
# Only after all writers and other Spark sessions stop:
docker compose exec spark spark-sql
```

```sql
SELECT * FROM lake.kk.curated_orders.history ORDER BY made_current_at DESC;
SELECT * FROM lake.kk.curated_orders.snapshots ORDER BY committed_at DESC;
SELECT * FROM lake.kk.curated_orders.refs;
SELECT COUNT(*) FROM lake.kk.curated_orders;
CALL lake.system.remove_orphan_files(table => 'lake.kk.curated_orders', dry_run => true);
```

Repeat for all affected tables. Record reader visibility, reconcile against the last verified run (or fallback evidence), and follow Section 4 for rollback only if necessary. Orphan cleanup: Section 4, Step 8 (`work/tools/orphan_cleanup.py`). Exit SQL before reprocessing. Monthly job and publication controls are **[To be built]**. Never delete files by hand.

### Drill 05A-2 — Unexpected schema

```bash
date -u
docker compose top spark
docker compose exec -T spark python -c 'import pyarrow; print(pyarrow.__version__)'
```

Set SOURCE_FILE in this terminal to the affected file's container path (under /home/jovyan/data/), then run:

```bash
: "${SOURCE_FILE:?set SOURCE_FILE to the container path under /home/jovyan/data/}"
docker compose exec spark sha256sum "$SOURCE_FILE"
docker compose exec spark python -c 'import sys, pyarrow.parquet as pq; print(pq.read_schema(sys.argv[1]))' "$SOURCE_FILE"
```

Compare against the tracked contract, preserve the raw file, quarantine and block affected publication. Approve the mapping, test old and new formats, reprocess and reconcile using Section 5. Contract, quarantine and reprocessing jobs are **[To be built]**. If unavailable, record the failure and keep publication blocked.

## 1. Purpose

This runbook describes how to identify, contain and recover from a failed curated-table write or an unexpected source schema change.

The recovery must preserve raw exports, prevent duplicate processing and ensure that Nana Adjei, Adwoa and Finance receive trustworthy numbers.

Another engineer must be able to follow these procedures without relying on the original developer.

## 2. Operating Rules and Security

- Preserve original raw exports.
- Allow only one pipeline writer at a time.
- Record the incident time, affected tables, source files, processing month and run ID.
- Preserve logs and snapshot IDs before changing anything.
- Do not publish unverified promotion results.
- Do not assume that a successful process exit proves business correctness.

### 2.1 Secret protection

Container logs may contain the Jupyter token.

Before sharing or attaching any incident evidence, run:

```bash
grep -il token evidence/incidents/*
```

For nested incident directories:

```bash
grep -ril token evidence/incidents/
```

These commands identify potentially sensitive files without printing the token itself.

An empty result does not guarantee that other secrets are absent. Review and redact all evidence before sharing.

The `evidence/incidents/` directory is git-ignored. Never commit it.

Verify:

```bash
git check-ignore -v evidence/incidents/spark-incident.log
git ls-files evidence/incidents/
```

The second command must return no tracked incident files.

If credentials have already been exposed, rotate them and report the exposure.

### 2.2 Concurrent writers

The `lake` catalog is a Hadoop catalog.

Concurrent writers are not permitted in this lab. Competing writes can conflict and may risk lost updates depending on the storage and commit implementation.

The pipeline must enforce a single-writer policy.

Spark applications also compete for the container's pinned 4 CPUs and 6 GB of memory.

Do not start another Spark application while a pipeline job is running.

## 3. Initial Incident Checks

### Step 1 — Identify the incident

From the project root:

```bash
date -u
git status -sb
git rev-parse HEAD
docker compose ps
docker compose top spark
```

Record:

- Incident detection time.
- Failed application ID.
- Failed job and run ID.
- Affected processing month.
- Every table the job writes.
- Last known successful run.
- Current repository commit.

### Step 2 — Confirm no competing jobs

No scheduler exists in this lab.

Confirm that no SparkSubmit job is running:

```bash
docker compose top spark | grep -c SparkSubmit
```

Expected output:

```text
0
```

Inspect the full process list:

```bash
docker compose top spark
```

The SparkSubmit count is an initial check, not proof that every Spark application has stopped.

Check for active Spark SQL sessions, notebook Spark contexts and other Spark-related processes.

If a job is still running, identify and stop that specific application gracefully.

Do not kill unrelated processes or restart the entire environment unnecessarily.

### Step 3 — Preserve incident evidence

Verify that the incident directory is ignored before capturing logs.

```bash
git check-ignore -v evidence/incidents/spark-incident.log
```

Create a private evidence directory:

```bash
umask 077
mkdir -p evidence/incidents
```

Capture available container logs:

```bash
docker compose logs --timestamps spark \
  > evidence/incidents/spark-incident.log 2>&1
```

Check for potentially exposed tokens:

```bash
grep -ril token evidence/incidents/
```

Never share or commit unredacted logs.

Preserve the failed spark-submit job's own output and application ID where available.

Container logs may not include output from jobs launched using `docker compose exec`.

### Step 4 — Identify the last verified run

The pipeline appends one ledger row per affected table for every successfully verified run.

The ledger contains:

- Run ID.
- Processing month or full-rebuild scope.
- Table name.
- Snapshot ID after commit.
- Reconciliation result.
- Verification timestamp.

The last verified snapshot means the latest applicable ledger row with reconciliation equal to `PASS`.

Proposed ledger table:

```text
lake.kk.run_ledger
```

**[To be built in the pipeline stage.]**

All related table snapshots must be associated with the same run ID.

A run is publishable only when every required table has passed reconciliation.

A failed or interrupted run must not be recorded as successfully verified.

The ledger must retain the snapshot IDs needed for recovery and Finance audits.

#### Fallback when the ledger is unavailable

Inspect `.history`, `.snapshots` (including summaries) and `.refs` for every affected table. Identify candidate snapshots from the last successful job output, recorded snapshot IDs and dated reconciliation evidence. Query each candidate using `VERSION AS OF` and compare business keys, counts, financial totals and corrections for the same scope. A timestamp or successful commit alone does not establish correctness. Record the verified snapshot set, run scope and supporting evidence in a sanitized incident record. If no consistent verified set can be established, block publication and rebuild from preserved raw exports using approved contracts. Do not invent ledger entries; backfill only after the ledger exists and evidence is validated.

## 4. Drill 05A-1 — Job Stopped Mid-Write

### Step 1 — Establish the affected table state

An Iceberg commit is atomic: a killed job leaves either the old committed snapshot or the new committed snapshot, never half of one.

However, it can leave orphan files that were written but never committed.

If the job commits more than once, such as writing a curated table followed by a promotion table, or deleting records followed by inserting replacements, some commits may succeed while others fail.

Check every table the job writes, not only `curated_orders`.

**Pipeline design rule:** Each month's reprocessing must use a single atomic commit per affected table.

Do not implement monthly replacement using separate DELETE and INSERT commits.

Iceberg does not automatically provide atomic transactions across multiple tables. Publication must remain blocked until all dependent tables reconcile.

Before opening Spark SQL:

```bash
docker compose top spark | grep -c SparkSubmit
docker compose top spark
```

Run `spark-sql` only after confirming that no other Spark application is running.

`spark-sql` starts its own Spark session and competes for the same 6 GB memory limit. Running it alongside another job could cause memory exhaustion or exit-137 failures.

Open Spark SQL:

```bash
docker compose exec spark spark-sql
```

Inspect snapshot history:

```sql
SELECT made_current_at,
       snapshot_id,
       parent_id,
       is_current_ancestor
FROM lake.kk.curated_orders.history
ORDER BY made_current_at DESC;
```

The `.history` metadata table records when each snapshot became current.

A repeated snapshot ID indicates that an existing snapshot became current again, for example through rollback or `set_current_snapshot`.

The `.snapshots` metadata table lists the snapshots themselves.

After a rollback, snapshots that are no longer ancestors of the current snapshot show `is_current_ancestor = false`.

Inspect snapshots:

```sql
SELECT committed_at,
       snapshot_id,
       parent_id,
       operation,
       summary
FROM lake.kk.curated_orders.snapshots
ORDER BY committed_at DESC;
```

Inspect the current table reference:

```sql
SELECT name,
       type,
       snapshot_id
FROM lake.kk.curated_orders.refs
WHERE name = 'main';
```

Record the current snapshot ID before performing any recovery operation.

Compare it with the last verified snapshot recorded in the run ledger.

Proposed ledger query:

```sql
SELECT run_id,
       processing_month,
       table_name,
       snapshot_id,
       reconciliation_result,
       verified_at
FROM lake.kk.run_ledger
WHERE table_name = 'lake.kk.curated_orders'
  AND reconciliation_result = 'PASS'
ORDER BY verified_at DESC
LIMIT 1;
```

**[To be built in the pipeline stage.]**

Inspect currently referenced files:

```sql
SELECT spec_id,
       COUNT(*) AS file_count,
       SUM(record_count) AS physical_records,
       SUM(file_size_in_bytes) AS total_bytes
FROM lake.kk.curated_orders.files
GROUP BY spec_id;
```

Physical file counts are diagnostic information. They do not replace logical row counts because delete files may affect visible records.

Repeat these checks for every affected curated and downstream table.

#### Reader visibility — could Adwoa have seen a half-written result?

Compare the failure interval in UTC with `committed_at`, `made_current_at`, current references and the last verified publication record for every affected table. Record the snapshot IDs visible before, during and after the incident. If no new snapshot became current, a reader using the committed table could not see uncommitted files. If a new snapshot became current, inspect its logical contents and reconciliation; a complete commit can still contain incomplete business results. Multiple commits or tables can expose intermediate or inconsistent results unless publication is gated. Check query logs or recorded reader observations if available; otherwise report possible visibility, not actual access. Record a yes/no/unknown conclusion, evidence and affected period. In the scratch rehearsal, no new snapshot became current and the baseline remained readable; actual Adwoa access was not tested.

**[Verify]** Production table names remain provisional until Stage 3.

### Step 2 — Reconcile logical records against raw exports

Count the current curated records:

```sql
SELECT COUNT(*) AS curated_rows
FROM lake.kk.curated_orders;
```

Count source rows directly from the original raw export files for the same processing scope.

Do not assume that a `raw_orders` Iceberg table exists.

For Parquet exports, source row counts can be obtained from file metadata or an explicitly defined source read.

Example Python code:

```python
from pathlib import Path
import pyarrow.parquet as pq

source_files = list(
    Path(SOURCE_DIRECTORY).rglob("*.parquet")
)

source_rows = sum(
    pq.ParquetFile(path).metadata.num_rows
    for path in source_files
)

print("Source files:", len(source_files))
print("Source rows:", source_rows)
```

**[Verified]** PyArrow 24.0.0 is installed in the Spark container.

**[Verify]** Replace `SOURCE_DIRECTORY` with the actual raw export path and select files belonging to the affected processing scope.

If files contain records spanning multiple months, use the approved month-filtering logic rather than whole-file metadata counts.

Check quarantined records, duplicate removals and other exclusions.

Required reconciliation:

```text
Raw source rows
= Accepted source rows
+ Quarantined rows
+ Duplicate rows removed
+ Other explicitly excluded rows
```

Each source row must belong to exactly one outcome.

Finance corrections must be reconciled separately, including inserts, updates and deletes.

### Step 3 — Decide whether rollback is necessary

**Scenario A — Snapshot unchanged**

The failed write did not replace the committed table state.

If the previous result remains valid, no rollback is required.

Safely reprocess the affected scope.

**Scenario B — Snapshot changed and reconciliation passes**

The job committed successfully before it stopped.

Retain the valid snapshot and recover unfinished downstream steps.

Do not blindly repeat an append operation.

**Scenario C — Snapshot changed and reconciliation fails**

A complete Iceberg commit exists, but the business result is incorrect or incomplete.

Identify the last verified good snapshot.

Check whether rollback would remove legitimate later commits or Finance corrections.

Roll back only after establishing that doing so is safe.

**Scenario D — Some tables committed and others did not**

Block publication.

Inspect the run ledger (or fallback evidence) and every affected table.

Restore or rebuild the affected tables until they represent the same verified processing run.

### Step 4 — Inspect the known-good snapshot

Replace the placeholder with the recorded snapshot ID:

```sql
SELECT COUNT(*) AS historical_rows
FROM lake.kk.curated_orders
VERSION AS OF <KNOWN_GOOD_SNAPSHOT_ID>;
```

Compare historical records, business keys and financial totals against previously verified reconciliation evidence.

Task 9 demonstrated that a historical snapshot can be queried independently of the current table state.

Do not select a snapshot simply because it is older.

### Step 5 — Roll back only if required

Before rollback, record the previous current snapshot ID:

```sql
SELECT snapshot_id
FROM lake.kk.curated_orders.refs
WHERE name = 'main';
```

Preserve this ID in the incident record as `PREVIOUS_CURRENT_ID`.

After confirming that the rollback target is valid and that legitimate subsequent changes will not be lost:

```sql
CALL lake.system.rollback_to_snapshot(
    table => 'lake.kk.curated_orders',
    snapshot_id => <KNOWN_GOOD_SNAPSHOT_ID>
);
```

Use fully qualified three-part table names in Iceberg procedure calls.

The target must be an available ancestor snapshot.

Verify the current reference:

```sql
SELECT name, type, snapshot_id
FROM lake.kk.curated_orders.refs
WHERE name = 'main';
```

Verify the history:

```sql
SELECT made_current_at,
       snapshot_id,
       is_current_ancestor
FROM lake.kk.curated_orders.history
ORDER BY made_current_at DESC;
```

Verify the logical row count:

```sql
SELECT COUNT(*)
FROM lake.kk.curated_orders;
```

Rollback normally changes the current snapshot reference without rewriting historical data files.

Its direct processing cost should therefore be lower than rebuilding the dataset.

However, rollback can remove legitimate later changes from the current visible state. Those changes may need to be reapplied.

Rollback requires the target snapshot and its referenced files to remain available.

#### Undo an incorrect rollback

If the rollback was incorrect, restore the previous current snapshot using the ID recorded before rollback:

```sql
CALL lake.system.set_current_snapshot(
    table => 'lake.kk.curated_orders',
    snapshot_id => <PREVIOUS_CURRENT_ID>
);
```

Unlike `rollback_to_snapshot`, `set_current_snapshot` can restore an available snapshot that is not an ancestor of the current snapshot.

Before restoring it, confirm that no legitimate new commits have occurred since the rollback.

Verify the restored reference:

```sql
SELECT name, type, snapshot_id
FROM lake.kk.curated_orders.refs
WHERE name = 'main';
```

Verify the restored history:

```sql
SELECT made_current_at,
       snapshot_id,
       is_current_ancestor
FROM lake.kk.curated_orders.history
ORDER BY made_current_at DESC;
```

Verify the restored logical records and financial totals.

Restoring a snapshot does not necessarily reverse schema evolution or other table metadata changes.

#### Practice-table recovery evidence

The recovery procedures were tested on `lake.learning.snap`, the practice table created in Task 9 and evolved in Task 10.

The original table contained six records:

- Partition specification 0: four files containing four records.
- Partition specification 1: two files containing two records.

The following rollback was tested:

```sql
CALL lake.system.rollback_to_snapshot(
    table => 'learning.snap',
    snapshot_id => 8517386055338168844
);
```

The rollback succeeded and returned the table to three records.

The following undo was subsequently tested:

```sql
CALL lake.system.set_current_snapshot(
    table => 'lake.learning.snap',
    snapshot_id => 1010183427767047942
);
```

The table was restored to six records.

The history table contained seven history entries representing five distinct snapshots. The repeated snapshot IDs represented the rollback and restoration events.

After restoration, all history entries showed `is_current_ancestor = true` because the original snapshot chain had been restored.

Observed practice-table timings:

| Operation | Observed time |
|---|---:|
| Rollback | Approximately 2 seconds |
| Undo rollback | Approximately 2 seconds |
| Metadata queries | 0.1–2.7 seconds |

These are practice-table measurements, not production recovery benchmarks.

The initial two-part procedure arguments produced a `CatalogNotFoundException` for `learning`, although rollback completed successfully.

The suspected cause was ambiguous identifier resolution. Fully qualified three-part names are used in this runbook to avoid that ambiguity.

### Step 6 — Reprocess the affected month

Exit Spark SQL:

```sql
EXIT;
```

Confirm that the Spark application has stopped:

```bash
docker compose top spark
```

Run the idempotent monthly reprocessing command.

Proposed command:

```bash
docker compose exec -T spark spark-submit \
  /home/jovyan/work/jobs/reprocess_month.py \
  --month YYYY-MM
```

**[Verify]** Confirm the actual job path and arguments after implementation.

The job must replace or merge the intended month's data using a single atomic commit per affected table.

Do not perform separate DELETE and INSERT commits.

Rebuild affected downstream promotion metrics and verify Finance corrections.

If the failure cannot be isolated to one month, use the documented full rebuild command.

### Step 7 — Prove recovery

Record reconciliation evidence:

| Check | Expected | Actual | Difference |
|---|---|---|---|
| Raw source rows | | | |
| Accepted source rows | | | |
| Quarantined rows | | | |
| Duplicate rows removed | | | |
| Other excluded rows | | | |
| Unaccounted source rows | 0 | | |
| Missing curated records | 0 | | |
| Unexpected curated records | 0 | | |
| Unexpected duplicate business keys | 0 | | |
| Incorrect matching-key values | 0 | | |
| Revenue difference | 0 | | |
| Promotion metric differences | 0 | | |

Use left anti joins in both directions between the expected accepted dataset and the recovered curated dataset.

Use the correct business keys for each dataset.

Compare quantities, prices, discounts and other relevant values for matching keys.

Matching row counts alone do not prove correctness.

Run the same monthly reprocessing command again.

Verify that logical records, duplicate counts and financial totals remain unchanged.

Different snapshot IDs or physical file layouts are acceptable if the logical result is identical.

Verify that unaffected months remain unchanged.

Append successful verification records to the run ledger only after all required checks pass; use the documented fallback if unavailable.

### Step 8 — Identify and safely remove orphan files

Orphan cleanup is storage maintenance, not a prerequisite for restoring verified data. Never use `rm`, a file browser or ad hoc filesystem deletion against warehouse files.

#### Routine discovery

With all writers stopped and new writes prevented, run:

```sql
CALL lake.system.remove_orphan_files(
    table => 'lake.kk.curated_orders',
    dry_run => true
);
```

The default retention is three days. Iceberg 1.11.0 rejects SQL intervals below 24 hours, even for dry runs. An empty result does not establish that no orphans exist. Record the failed writer's stop time and repeat after the approved retention interval. Preserve sanitized candidate evidence. Do not shorten retention to force routine cleanup.

#### Approved removal and exceptional immediate recovery

Tracked utility: `work/tools/orphan_cleanup.py` (container path `/home/jovyan/work/tools/orphan_cleanup.py`). Its test script `work/tools/test_orphan_cleanup.sh` passed 13 of 13 checks on a scratch table on 14 December 2026 (copied files standing in for orphans, not a killed write): discovery deletes nothing; removal refuses an unapproved manifest, a wrong snapshot, a future cutoff, a manifest that differs from rediscovery, and a path outside the table location; refusals delete nothing; approved removal deletes only the approved files and leaves the snapshot and visible rows unchanged.

Discover (non-deleting). The cutoff is the UTC time just after the failed writer stopped:

```bash
docker compose exec -T spark spark-submit /home/jovyan/work/tools/orphan_cleanup.py \
  --mode discover --table lake.<ns>.<table> \
  --cutoff-utc <YYYY-MM-DDTHH:MM:SSZ> --expected-snapshot <current snapshot id> \
  --manifest /home/jovyan/work/incidents/<name>.json
```

Review the manifest on the host at `work/incidents/<name>.json`. Confirm every path belongs to the failed run, then set `approved_by` to your name. Remove with the same arguments and `--mode remove`.

Exit codes: 0 success, 2 refused, 1 error. After exit 2 or 1, read the message and do not rerun blindly. Manifests live in `work/incidents/` (git-ignored); logs live in `evidence/incidents/`.

Procedure for the reviewed utility:

1. Establish exclusive access and prevent new writers, including notebook sessions and maintenance jobs.
2. Record writer termination time, table location, current snapshot and retained references; reconcile the visible data.
3. For routine cleanup use the approved retention cutoff. For exceptional immediate cleanup obtain explicit approval and use a UTC cutoff just after the failed writer stopped. The cutoff alone does not identify ownership.
4. Discover using the Iceberg Action API with a non-deleting callback. Check all retained metadata, not only current files. Record exact canonical candidate paths, sizes, cutoff, table and snapshot in a manifest.
5. Review each candidate for failed-run ownership and approve the exact list. Stop on unexpected paths, ambiguous ownership or changed metadata.
6. Rediscover without deletion and require an exact match with the approved manifest. Verify the expected snapshot and retained references again. Remove only approved paths through the reviewed utility's Iceberg FileIO callback. No unrestricted deletion or manual file removal is permitted.
7. Verify snapshot, retained references, visible business records and reconciliation; repeat non-deleting discovery under the same cutoff. Record actual reclaimed bytes and remaining candidates.
8. If deletion fails partway, stop and inspect remaining files; do not blindly rerun. If exclusive access or ownership cannot be established, defer cleanup.

Do not expire snapshots needed for recovery or Finance audits.

#### Verified rehearsal evidence

On 14 December 2026, a deliberately interrupted scratch-table append left four unreferenced Parquet files (362,432,167 bytes). SQL default discovery returned no eligible files; a short-cutoff SQL dry run was rejected. Action API discovery independently identified all four without deleting them. Controlled allowlisted removal reclaimed all four; physical files fell from five to one, visible rows remained one, and snapshot `6971722433511694755` was unchanged. No rollback was needed.

Rehearsal postmortem: `postmortems/2026-12-14-interrupted-write-rehearsal.md`. This is not one of the two required production-pipeline drill postmortems.

**Result:** Scratch rehearsal PASS; cleanup utility passed 13 of 13 scratch checks. Production retention policy and production recovery validation remain pending.

### Step 9 — Expected recovery time

| Operation | Estimate or target | Practice evidence |
|---|---|---|
| Initial diagnosis | [Assumption] 5–10 minutes | Metadata queries: 0.1–2.7 seconds |
| Snapshot rollback | [Assumption] Under 1 minute | Approximately 2 seconds |
| Undo rollback | [Assumption] Under 1 minute | Approximately 2 seconds |
| Monthly reprocessing | Lab target: under 3 minutes | Not yet measured |
| Full rebuild | Lab target: under 20 minutes | Not yet measured |
| Reconciliation | [Assumption] 5–10 minutes | Not yet measured |
| Isolated monthly recovery | [Assumption] 15–25 minutes | Not yet measured |

The practice-table rollback and undo results support the preliminary estimate that snapshot-reference changes are inexpensive.

They do not establish production recovery duration.

Measure actual end-to-end recovery time during the drill, including diagnosis, reprocessing, validation and publication.

## 5. Drill 05A-2 — Unexpected Source Schema Change

### Step 1 — Detect the change before curation

Every incoming export must pass a schema-contract check before it reaches a curated table.

For Parquet files, inspect each file's actual schema and compare it with the approved source schema.

A renamed column in a Parquet export can be interpreted as a missing column during an explicit name-based read, producing NULL for every row without an error.

The schema-contract check must compare actual column names and types rather than relying on the read succeeding.

For CSV files, validate headers, field counts, expected types and required values.

Do not use schema inference or automatic schema merging to conceal incompatible source changes.

The expected schema must be version-controlled and defined independently of the incoming file.

**[Verified]** PyArrow 24.0.0 is available in the Spark container.

Schema policy: accept top-level Parquet column-order changes only when names, types and nullability match the approved contract. Reject duplicate names, missing or unexpected fields, incompatible types and nullability changes pending review. Nested type structure remains strict. Ignore Arrow metadata in this structural comparison, but review business meaning and units separately. CSV header order remains part of its positional contract. Required values must also be validated at row level; schema nullability alone is insufficient.

`schema.equals(..., check_metadata=False)` is order-sensitive and checks field types and nullability. Normalize top-level order before comparing so that harmless Parquet reordering does not trigger rejection.

Example Parquet schema validation (proposed; not yet pipeline-tested):

```python
import pyarrow.parquet as pq

def check_schema(path, expected_schema):
    actual_schema = pq.read_schema(path)

    import pyarrow as pa

    def normalized(schema):
        if len(schema.names) != len(set(schema.names)):
            raise ValueError("SCHEMA_CONTRACT_VIOLATION: duplicate names")
        return pa.schema(sorted(schema, key=lambda field: field.name))

    if not normalized(actual_schema).equals(
        normalized(expected_schema), check_metadata=False
    ):
        raise ValueError(
            "SCHEMA_CONTRACT_VIOLATION\n"
            f"File: {path}\n"
            f"Expected: {expected_schema}\n"
            f"Observed: {actual_schema}"
        )
```

The pipeline must catch this exception, persist quarantine evidence and block affected publication.

**[To be built in the pipeline stage.]**

Record:

- Source file path and checksum.
- Expected schema version.
- Observed schema.
- Changed, missing or unexpected columns.
- Type differences.
- Detection timestamp.
- Affected processing period.
- Number of affected source records, where available.

### Step 2 — Preserve and quarantine the unexpected file

The original file must remain in the raw export directory.

Create a quarantine registry entry containing:

- Original source path.
- File checksum.
- Expected schema.
- Observed schema.
- Rejection reason.
- Affected processing month.
- Detection timestamp.
- Resolution status.

Proposed quarantine registry:

```text
lake.kk.quarantine_files
```

**[To be built in the pipeline stage.]**

The registry must prevent unresolved incompatible files from silently entering subsequent processing runs.

If a physical quarantine copy is required, copy the file without moving, editing or deleting the original.

Example commands, executed where the source file is accessible:

```bash
mkdir -p evidence/incidents/schema-change

sha256sum "$SOURCE_FILE" \
  > evidence/incidents/schema-change/source.sha256
```

Keep all incident evidence outside Git tracking.

For malformed individual records, preserve the original record and specific rejection reasons using the Task 14 quarantine pattern.

Distinguish file-level rejection from row-level rejection to prevent double-counting during reconciliation.

### Step 3 — Stop or continue?

**Decision:** Quarantine the incompatible file and stop publication of affected business results.

Unaffected files may be staged or validated if their processing is independent.

The affected month or promotion must not be marked complete.

**Rejected alternative:** Silently skip the incompatible file and publish the remaining results as though the dataset were complete.

This could distort order counts, revenue, revenue per order, conversion rates and promotion lift without producing an execution error.

The pipeline must return a non-zero status for an unresolved incompatible schema.

Example error:

```text
SCHEMA_CONTRACT_VIOLATION

Source: <file path>
Expected: <expected schema>
Observed: <observed schema>
Affected period: <month>
Action: Quarantined; publication blocked.
```

### Step 4 — Classify the schema change

Determine whether the change is:

- An approved additional nullable column.
- A missing required column.
- A renamed column.
- An incompatible data type.
- A change in the meaning or units of a column.

An additional column may be compatible after review.

A renamed column must be mapped explicitly to its approved business meaning.

A missing or incompatible financial field must not be silently replaced with NULL or zero.

A change in meaning requires confirmation from the source owner or Finance even if the physical data type remains unchanged.

### Step 5 — Apply an approved correction

Update the version-controlled source schema contract and transformation logic.

If the curated Iceberg schema requires an approved additional nullable column, use schema evolution:

```sql
ALTER TABLE lake.kk.curated_orders
ADD COLUMNS (approved_new_column STRING);
```

This is an example for an approved additive change, not a generic solution to every schema change.

Do not drop and recreate the curated table merely to accommodate a changed export.

Test the updated contract against both old and new export formats.

Confirm that no other Spark application is running before starting the reprocessing job.

Reprocess the affected month from the preserved raw source.

### Step 6 — Validate recovery

Confirm that:

- The changed file is accepted under the approved schema contract.
- Every source record has an accounted-for outcome.
- File-level and row-level quarantine counts do not overlap.
- Required financial fields are valid.
- Historical records remain correct.
- Unaffected months remain unchanged.
- No unexpected duplicate records were introduced.
- Promotion counts and financial totals reconcile.
- Reprocessing the same input produces the same logical result.

Mark the quarantine incident as resolved while retaining its original evidence and rejection reason.

Append verified snapshot records to the run ledger after successful reconciliation, or preserve fallback evidence if unavailable.

### Step 7 — Client impact during the incident

Adwoa and Nana Adjei should continue to receive the last verified published result, clearly marked with its data freshness and affected period.

The affected new period must be identified as delayed or incomplete.

Do not present partial results as complete.

If no previous verified result exists, mark the affected metrics as unavailable rather than reporting zero.

A missing price can exclude revenue from SUM while the affected order is still counted. This can distort revenue per order without producing an execution error.

The publication mechanism must prevent incomplete or inconsistent table states from being presented as verified results.

**[To be built in the pipeline stage.]**

- [Assumption] Detection and quarantine should occur before any affected curated-table commit.
- [Assumption] Diagnosis and correction may take 15–30 minutes for a straightforward schema change.
- [Assumption] Changes requiring business clarification may take longer.

Record the actual client impact and recovery duration during the drill.

## 6. Communication

### Data Engineering

Provide incident details, affected jobs, source files, snapshot IDs, sanitized logs and recovery actions.

### Adwoa — Analyst

Provide affected tables and periods, last verified data timestamp, and whether the results remain safe to query.

### Finance

Provide affected revenue, order counts, corrections and reconciliation status.

Explain whether financial sign-off must be delayed.

### Nana Adjei — Promotion Budget Decision-Maker

Provide business impact, affected promotion decisions, last trustworthy results and the estimated time of the next update.

Avoid unnecessary technical terminology.

### Instructor

Provide sanitized drill evidence, recovery outcomes and unresolved limitations.

### Initial incident message

Processing for [affected period] has been interrupted. The last verified results remain available as of [timestamp]. New results are not yet confirmed. We are investigating [brief reason] and will provide an update by [time].

### Resolution message

Processing for [affected period] has been recovered. Reconciliation accounts for all source records, and repeat processing introduced no unexpected duplicates. The affected promotion results have been validated and are available as of [timestamp].

Send the resolution message only after these claims have been verified.

## 7. Prohibited Actions

Never:

- Edit, move or delete original raw exports.
- Run `docker compose down -v` during recovery.
- Use `rm`, file browsers or ad hoc filesystem deletion on Iceberg warehouse files. Only `work/tools/orphan_cleanup.py` may remove orphan candidates, and only those in an approved manifest.
- Drop or purge production tables to resolve an incident.
- Blindly rerun an append operation.
- Perform monthly replacement using separate DELETE and INSERT commits.
- Run concurrent pipeline writers against the Hadoop catalog.
- Start Spark SQL while another Spark application is running.
- Roll back to an unverified snapshot.
- Roll back without recording the previous current snapshot ID.
- Restore a snapshot without checking for intervening legitimate commits.
- Roll back legitimate Finance corrections without a recovery plan.
- Expire snapshots required for recovery or audit.
- Remove orphan files while relevant writers may still be active.
- Treat an empty orphan-file dry run as proof that no orphan files exist.
- Replace missing financial values with zero without an approved business rule.
- Publish incomplete or unreconciled results as final.
- Commit credentials, Jupyter tokens, incident logs or sensitive raw records to Git.
- Share incident evidence without reviewing and redacting sensitive information.

## 8. Incident Closure

Close an incident only when:

- The correct state of every affected table is established.
- Source-to-curated reconciliation passes.
- Duplicate and unexpected-row checks pass.
- Financial totals and promotion metrics are validated.
- Repeat processing is proven safe.
- Unaffected months remain unchanged.
- Successful verification is recorded in the run ledger, or in the documented fallback evidence while the ledger is unavailable.
- Failed-write artifacts are cleaned up or scheduled for safe cleanup.
- Stakeholders have received a recovery update.

Within one day, create a blameless post-mortem under repository-root `postmortems/`. Label scratch rehearsals separately; complete distinct postmortems for both required pipeline drills.

Record:

- Incident timeline with timestamps.
- Detection method.
- Actual recovery duration.
- Impact on Nana's numbers and explicit reader-visibility assessment for Adwoa.
- Contributing factors.
- What the runbook got right and wrong.
- Follow-up actions with owners.

Update this runbook using the lessons from the drill.

## 9. Pre-Drill Verification and Outstanding Dependencies

### Verified on the practice table

- [x] Snapshot inspection using `.snapshots`.
- [x] Current reference inspection using `.refs`.
- [x] File and partition inspection using `.files`.
- [x] Snapshot history inspection.
- [x] Snapshot rollback.
- [x] Undo rollback using `set_current_snapshot`.
- [x] Logical row-count restoration.
- [x] Orphan-file dry-run procedure.
- [x] Practice-table recovery timings recorded.
- [x] PyArrow 24.0.0 available in Spark container.
- [x] SQL orphan cleanup rejects intervals below 24 hours.
- [x] Immediate orphan discovery and cleanup via Action API on a scratch table; four files removed, baseline preserved.
- [x] Guarded cleanup utility refuses five unsafe cases and removes only approved files (13/13 scratch checks).

### Outstanding pipeline dependencies

- [ ] Verify actual production table names.
- [ ] Verify raw export paths and processing scope.
- [ ] Implement full rebuild and monthly reprocessing commands.
- [ ] Implement single-commit monthly replacement.
- [ ] Implement run ledger.
- [ ] Implement schema-contract validation.
- [ ] Implement file-level and row-level quarantine.
- [ ] Implement single-writer enforcement.
- [ ] Implement reconciliation queries and business-key checks.
- [ ] Implement last-verified publication mechanism.
- [ ] Verify production snapshot rollback and restoration.
- [ ] Verify production orphan-file retention and cleanup policy.
- [x] Build, track, review and test parameterised orphan cleanup utility (13/13 scratch checks).
- [x] Save rehearsal postmortem under repository-root `postmortems/`.
- [ ] Test schema normalization and reader-visibility checks on the completed pipeline.
- [ ] Complete both required pipeline drills and their separate postmortems.
- [ ] Verify fully qualified identifiers across all required procedures.
- [ ] Measure production recovery duration.
- [ ] Verify incident evidence exclusion from Git.

All proposed production commands must be tested against the implemented pipeline.

All estimated recovery times must be replaced or supplemented with actual drill measurements.

## 10. Revision History

| Version | Date | Changes |
|---|---|---|
| 1.0 | 2026-12-14 | Initial pre-drill recovery procedures |
| 1.1 | 2026-12-14 | Secret protection, atomic commit explanation, single-writer policy, run ledger, direct source reconciliation, schema rename detection and Spark session resource checks |
| 1.2 | 2026-12-14 | Fully qualified procedure identifiers, rollback undo, snapshot ancestry checks, history interpretation, orphan-file retention clarification and measured practice-table recovery evidence |
| 1.3 | 2026-12-14 | Intermediate draft: immediate cleanup proposal and scratch rehearsal safeguards; SQL short-cutoff assumption subsequently disproved |
| 1.4 | 2026-12-14 | Corrected retention policy, scratch Action API evidence, pending tracked utility, root rehearsal postmortem path, quick reference, ledger fallback, reader visibility and schema policy |
| 1.5 | 2026-12-14 | Tracked, tested orphan cleanup utility (work/tools); manifest approval step; tool and manifest paths |

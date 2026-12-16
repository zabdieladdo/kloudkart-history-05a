# Kloud Kart — Batch Pipeline Recovery Runbook

**Version:** 1.6.3
**Status:** Pre-drill. Built pipeline; commands taken from the code and the facts sheet of 15 December 2026. No production drill has been run yet.
**Owner:** Data Engineering
**Scope:** Lab 05A historical batch pipeline (Spark 4.1.2, Iceberg 1.11.0, container 4 CPU / 6 GB)
**Last updated:** 16 December 2026

Labels: **[Observed]** seen in output; **[Code]** read in the code, not run; **[Inference]** follows from the two; **[Assumption]** not yet verified.

## Quick reference — both drills

Run from the repository root. Commands with `<...>` placeholders must be adapted before execution. Job prefix used below:

```bash
RUN="docker compose exec -T spark spark-submit /home/jovyan/work"
```

**Never run `rebuild.py --help` or `reconcile.py --help`. Neither has an argument parser, so `--help` starts the real job.** [Observed]

Timestamp every stage (private, git-ignored):

```bash
mkdir -p evidence/incidents
mark() { echo "$(date -u +%FT%TZ) $*" | tee -a evidence/incidents/drill_log.txt; }
mark "detected: <what you saw>"
mark "recovery started"
mark "verified clean"
```

`mark` exists only in the terminal where its definition was run. Run the definition again in every new terminal.

### Drill 05A-1 — Interrupted write

```bash
date -u
git rev-parse HEAD
docker compose ps
docker compose top spark
docker compose top spark | grep -c SparkSubmit      # must print 0
$RUN/jobs/ledger.py                                  # who holds the lock, if anyone
$RUN/jobs/promo_table.py --check                     # exit 0 current, 3 stale
```

Then Section 4. Spark SQL only after the SparkSubmit count is 0 and no job is started meanwhile.

### Drill 05A-2 — Unexpected schema

```bash
date -u
docker compose top spark | grep -c SparkSubmit      # must print 0
: "${SOURCE_FILE:?set SOURCE_FILE to the container path under /home/jovyan/data/}"
docker compose exec spark sha256sum "$SOURCE_FILE"
docker compose exec spark python -c 'import sys, pyarrow.parquet as pq; print(pq.read_schema(sys.argv[1]))' "$SOURCE_FILE"
```

Then Section 5.

## 1. Purpose

This runbook describes how to identify, contain and recover from a failed write to a curated table or an unexpected change in a source file's schema.

Recovery must preserve raw exports, prevent duplicate processing and make sure Nana Adjei, Adwoa and Finance receive trustworthy numbers. Another engineer must be able to follow it without the original developer.

## 2. Operating rules and security

- Preserve original raw exports. They are read-only evidence.
- One pipeline writer at a time.
- Record the incident time, affected tables, source files, processing month and run ID.
- Preserve logs and snapshot IDs before changing anything.
- Do not publish unverified promotion results.
- A successful exit is not proof of business correctness. In the ledger, `SUCCEEDED` means the job ended without error; it does not mean reconciled.

### 2.1 Secret protection

Container logs may contain the Jupyter token. Before sharing or attaching evidence:

```bash
grep -ril token evidence/incidents/
```

An empty result does not prove other secrets are absent; review and redact before sharing. `evidence/incidents/` is git-ignored. Verify:

```bash
git check-ignore -v evidence/incidents/spark-incident.log
git ls-files evidence/incidents/        # must return nothing
```

If credentials have been exposed, report it and rotate them. Do not rotate quietly.

### 2.2 Concurrent writers and memory

The `lake` catalog is a Hadoop catalog. Concurrent writers are not permitted. The pipeline enforces one writer with a lock file, `/home/jovyan/lake/pipeline.lock` (JSON: `run_id`, `pid`, `start_ticks`, `since`), which covers the whole catalog. [Observed]

Jobs that take the lock: `rebuild.py`, `reprocess_month.py`, `promo_table.py` (build), `reconcile.py`, `maintenance.py` (dry run too).
Tools that do not: `promo_table.py --check`, `ledger.py`, `orphan_cleanup.py`, `spark-sql`. [Code]

The lock does not protect against `spark-sql` or a second Spark session. The container has 4 CPU and 6 GB. In the Stage 6 runs a one-month run peaked at 4.70 to 5.13 GiB of 6 GiB, reconcile at 5.78 GiB and the full rebuild at 5.90 to 5.98 GiB (the figure includes page cache; see `runtime_report.md`, Section 4) [Observed], so **never start a second Spark application while a job runs**.

### 2.3 Traps found while reading the code

1. `rebuild.py --help` and `reconcile.py --help` run the job. [Observed]
2. `reconcile.py` is not read-only: it takes the lock, writes a ledger row and overwrites `work/out/reconciliation.csv`. Copy that file into `evidence/incidents/` before running it during an incident. [Code]
3. Nothing in the code blocks publication. Every table is readable the moment it commits. The runbook's "publication blocked" means a procedure: tell Adwoa and Nana not to use the results, and use the three signals in Section 3 (exit code, ledger status, `promo_table.py --check`).
4. `promo_table.py --check` compares only the `curated.events` and `curated.order_lines` snapshots. It does not notice new promotions or products. After a rebuild stopped between R5 and R9 it can say CURRENT while promotions or products are new. [Code]
5. A failure before the promo step is recorded as `FAILED`, not `PROMO_STALE`, even if the promo table is stale too. Use `--check`, not the status.
6. A killed job (exit 137) writes no `FAILED` or `PROMO_STALE` row. Run `--check` after any crash.
7. `ledger.py --release-stale` marks only the outer job row `INTERRUPTED`; the inner job row stays `RUNNING`. If the lock file is already gone, no row changes. A `RUNNING` row with no lock means a dead job. [Code]
8. Any new snapshot of `curated.events` or `curated.order_lines`, including compaction, marks the promo table stale. It costs one refresh.

## 3. Initial incident checks

### Step 1 — Identify the incident

```bash
date -u
git status -sb
git rev-parse HEAD
docker compose ps
docker compose top spark
```

Record: detection time; failed job and run ID; affected processing month; every table the job writes (Section 4, Step 1); last known successful run; repository commit.

### Step 2 — Confirm no competing jobs

No scheduler exists. Confirm no SparkSubmit is running:

```bash
docker compose top spark | grep -c SparkSubmit     # expected: 0
docker compose top spark
```

The count is an initial check, not proof that every Spark application has stopped. Also check for open `spark-sql` sessions and notebook contexts. If a job is running, stop that specific application gracefully. Do not kill unrelated processes and do not restart the environment unnecessarily.

Look at the lock:

```bash
$RUN/jobs/ledger.py
```

If a job died and left the lock, release it only when the holder is gone:

```bash
$RUN/jobs/ledger.py --release-stale
```

It refuses (exit 1) while the holder is still running. It detects a dead holder by comparing the process start time in `/proc/<pid>/stat` with the stored `start_ticks`; age is not used. [Code]

Exit 137 means the job was killed from outside, normally by the 6 GB limit. No script returns it. [Code]

### Step 3 — Preserve incident evidence

```bash
git check-ignore -v evidence/incidents/spark-incident.log
umask 077
mkdir -p evidence/incidents
docker compose logs --timestamps spark > evidence/incidents/spark-incident.log 2>&1
grep -ril token evidence/incidents/
```

Never share or commit unredacted logs. Container logs may not include output from jobs started with `docker compose exec`; keep that job's own output and run ID.

### Step 4 — Identify the last verified run

The ledger is `lake.ops.run_ledger`: one row per job (a month run writes 3 rows, a full rebuild writes 6, current code 12 commits per rebuild). Columns: `run_id, job, args, started_at, ended_at, status, rows_in, rows_out, rows_quarantined, snapshot_ids` (JSON), `error`. [Observed]

| Status | Set by |
|---|---|
| RUNNING | the job starts |
| SUCCEEDED | the job body ends without error |
| FAILED | any exception, Ctrl-C included, with the error text |
| PROMO_STALE | outer row, when the promo refresh failed and the table no longer matches curated; the inner `promo_table` row is FAILED |
| INTERRUPTED | `ledger.py --release-stale`, on the row whose run_id is in the lock file |

There is no `reconciliation_result` column and no PASS value. The outer row's `snapshot_ids` leave out the promo tables, which are on the `promo_table` row; the last rebuild row has `{}` and its ids are on its curate row and in `.snapshots`. [Observed]

**Last verified run** means all three of:
1. the latest `SUCCEEDED` row for the job in question;
2. a later `SUCCEEDED` `reconcile` row with 0 unexplained rows (read `work/out/reconciliation.csv` copied at that time);
3. `promo_table.py --check` exits 0.

```sql
SELECT run_id, job, args, started_at, ended_at, status, snapshot_ids, error
FROM lake.ops.run_ledger
ORDER BY started_at DESC LIMIT 15;
```

Latest reconcile row (the job value is exactly `reconcile`, with empty `args`) [Observed]:

```sql
SELECT run_id, started_at, ended_at, status, error
FROM lake.ops.run_ledger
WHERE job = 'reconcile' AND status = 'SUCCEEDED'
ORDER BY started_at DESC LIMIT 1;
```

That row vouches only for data runs that ended before it started. A rebuild or month run after it has not been reconciled.

Rows still `RUNNING` with no lock file are dead jobs. Record them in the incident note; do not edit ledger rows by hand without approval.

#### Fallback when the ledger cannot answer

Inspect `.history`, `.snapshots` (with `summary['kk-run-id']`) and `.refs` for every affected table. Query candidate snapshots with `VERSION AS OF` and compare business keys, counts, financial totals and corrections for the same scope. A timestamp or a successful commit alone does not establish correctness. If no consistent verified set can be found, block use of the results and rebuild from the preserved raw exports. Do not invent ledger entries.

## 4. Drill 05A-1 — Job stopped mid-write

### Step 1 — Establish the state of every affected table

An Iceberg commit is atomic: a killed job leaves a table entirely old or entirely new, never half of one. It can leave orphan files that were written but never committed.

Every table write in both jobs is **one overwrite commit**: no delete-then-insert and no MERGE. The exceptions are the ledger (INSERT, then UPDATE) and `quarantine.source_files` (append, only on drift). `delete` in `.snapshots` on `quarantine.events` and `quarantine.orders` is Iceberg's label for an overwrite that adds no rows; it is not data loss. [Observed]

**Month run** (`reprocess_month-20261215T154952Z-991e18`, month 2026-03) [Observed]:

| # | Table | Replaces | Committed (UTC) |
|---|---|---|---|
| M1 | curated.events | the month | 15:50:10.750 |
| M2 | quarantine.events | the month | 15:50:12.919 |
| M3 | curated.order_lines | the month | 15:50:27.463 |
| M4 | quarantine.orders | the month | 15:50:28.275 |
| M5 | curated.corrections_applied | the month | 15:50:29.601 |
| M6 | quarantine.corrections | whole table | 15:50:35.269 |
| M7 | ops.coverage_gaps | whole table | 15:50:41.202 |
| M8 | curated.promo_report | whole table | 15:51:17.626 |

After M8 the job writes `work/out/promo_report.csv`. Durations are gaps between commit times in one run, not benchmarks.

**Full rebuild** (`rebuild-20261215T120024Z-c8f4bb`, whole tables, one commit each) [Observed R1–R15; R16–R17 Code]:
R1 raw.products, R2 raw.promotions, R3 raw.corrections, R4 quarantine.reference_lines, R5 curated.promotions, R6 curated.products, R7 raw.orders, R8 raw.events, R9 curated.events, R10 quarantine.events, R11 curated.bulk_customers, R12 curated.order_lines, R13 quarantine.orders, R14 curated.corrections_applied, R15 quarantine.corrections, R16 ops.coverage_gaps, R17 curated.promo_report. R16 and R17 were added after that run and are not yet observed in a rebuild.

Before opening Spark SQL:

```bash
docker compose top spark | grep -c SparkSubmit     # must print 0
docker compose top spark
docker compose exec spark spark-sql
```

`spark-sql` takes no lock: start no job while it is open. It competes for the same 6 GB.

```sql
SET TIME ZONE 'Etc/UTC';

-- history: when each snapshot became current
SELECT * FROM lake.curated.events.history       ORDER BY made_current_at DESC;
SELECT * FROM lake.curated.order_lines.history  ORDER BY made_current_at DESC;
SELECT * FROM lake.curated.promo_report.history ORDER BY made_current_at DESC;

-- snapshots, with the run that wrote each one
SELECT committed_at, snapshot_id, parent_id, operation, summary['kk-run-id'] AS run_id FROM lake.curated.events.snapshots       ORDER BY committed_at DESC;
SELECT committed_at, snapshot_id, parent_id, operation, summary['kk-run-id'] AS run_id FROM lake.curated.order_lines.snapshots  ORDER BY committed_at DESC;
SELECT committed_at, snapshot_id, parent_id, operation, summary['kk-run-id'] AS run_id FROM lake.curated.promo_report.snapshots ORDER BY committed_at DESC;

-- refs (each table has one ref, branch main, and no tags)
SELECT * FROM lake.curated.events.refs;
SELECT * FROM lake.curated.order_lines.refs;
SELECT * FROM lake.curated.promo_report.refs;

-- files (diagnostic only; delete files can hide rows, so these are not logical counts)
SELECT content, file_path, record_count, file_size_in_bytes FROM lake.curated.events.files;
SELECT content, file_path, record_count, file_size_in_bytes FROM lake.curated.order_lines.files;
SELECT content, file_path, record_count, file_size_in_bytes FROM lake.curated.promo_report.files;
```

Repeat for `curated.corrections_applied`, `curated.bulk_customers` (rebuild), `quarantine.events`, `quarantine.orders`, `quarantine.corrections`, `ops.coverage_gaps`. Record the current snapshot ID of each before doing anything else, and the run ID found in `kk-run-id`.

Table snapshot IDs change with every run; never copy them into this runbook.

#### Reader visibility — could Adwoa have seen a half-written result?

Adwoa reads `curated.promo_report` and the curated tables. Compare the failure interval (UTC) with `committed_at` and `made_current_at` for every affected table.

**A single table is never half-written** [Inference]: each is entirely old or entirely new. The risk is tables that disagree with each other. If the raw data and code did not change since the last run, no number moves.

| Stopped between | What is left | What Adwoa sees |
|---|---|---|
| start and M1 | nothing changed | last good result |
| M1 and M2 | events new; quarantine.events, orders and promo old | new events against old orders; previous promo report |
| M2 and M3 | events side complete; orders old | same; revenue and suspect flags old (16.7 s from M1 to M3) |
| M3 and M4 | events and order lines new; quarantine.orders old | curated tables agree; promo report previous; reconcile may fail |
| M4 and M5 | corrections_applied old | order lines carry the new corrections, the applied list does not |
| M5 and M6 | quarantine.corrections old | curated complete; rejected-corrections list old |
| M6 and M7 | curated complete; promo not started | promo report does not match order_lines |
| M7 and M8 | gap list new | same |
| M8 and the CSV | all tables new | table correct, CSV old |
| R1 to R8 | some raw tables new; curated events and orders old; after R5/R6 promotions and products new | previous events, orders and report, but possibly new promotion dates or prices if joined |
| R9 and R12 | events new, order lines old; after R11 the bulk list is new but its flag in order_lines is old | new events against old orders, whole history (130.7 s) |
| R12 to R17 | as M3 to M8, whole history | as M3 to M8 |

`promo_table.py --check` says STALE from M1 until M8 (66.9 s in the last run) and from R9 until R17. [Inference from observed commit times]

Conclusion to record: yes / no / unknown, with evidence and the affected period. If no new snapshot became current, a reader could not see uncommitted files. If one did, inspect its logical contents and reconciliation: a complete commit can still be an inconsistent set. Without query logs, report *possible* visibility, not actual access.

### Step 2 — Reconcile logical records against raw

`raw.orders`, `raw.events`, `raw.corrections`, `raw.products` and `raw.promotions` exist. `reconcile.py` covers the first three; products and promotions get only a row count in `ingest_reference.py`. [Observed]

```bash
cp work/out/reconciliation.csv evidence/incidents/reconciliation_before.csv
$RUN/jobs/reconcile.py
```

It takes the lock. Last run (Stage 6, 16 December): 321.2 s, one cold run, peak 5.78 GiB, 1.787 GB spilled; an earlier cold run took 279.6 s [Observed]; run it alone. It exits 0 when nothing is unexplained and 1 on unexplained rows or an error. Joins (left anti, in both directions):

- `kept` = raw LEFT ANTI quarantine on `(src_file, src_row)`.
- `kept` LEFT ANTI curated on the key must be 0; curated LEFT ANTI `kept` on the same key must be 0.
- Counts: `kept` = curated, and raw minus each quarantine reason = curated.

| Raw | Curated | Quarantine | Key |
|---|---|---|---|
| raw.orders | curated.order_lines | quarantine.orders | order_id, line_no, src_file |
| raw.corrections | curated.corrections_applied | quarantine.corrections | order_id, line_no |
| raw.events (old and new layout separately) | curated.events | quarantine.events | event_id |

Last run 2026-12-16 about 11:13 UTC (`reconcile-20261216T111255Z-e89f89`): SUCCEEDED, 113,235,569 raw rows, 0 unexplained. [Observed]

Required outcome: every source row belongs to exactly one outcome (curated, quarantined with a reason, or superseded). Finance corrections are reconciled separately (1,884 applied, 2 repeats, 5 unmatched in the full history).

### Step 3 — Decide whether rollback is necessary

- **A. Snapshots unchanged.** The failed write did not replace the committed state. If the previous result is valid, no rollback: rerun the job.
- **B. Snapshots changed and reconciliation passes.** The job committed before it stopped. Keep the snapshots and finish the downstream steps (promo refresh). Both jobs replace data, so a rerun does not add anything twice.
- **C. Snapshots changed and reconciliation fails.** Identify the last verified snapshots (Section 3, Step 4). Check that rollback would not remove legitimate later commits or Finance corrections.
- **D. Some tables committed and others did not** (the usual case after a kill). Do not use the results. Either rerun the same job (normally enough), or restore every table of the run to the same verified state.

### Step 4 — Inspect the known-good snapshot

```sql
SELECT COUNT(*) FROM lake.curated.order_lines VERSION AS OF <KNOWN_GOOD_SNAPSHOT_ID>;
```

Compare counts, business keys and revenue totals against the verified reconciliation. Do not choose a snapshot because it is older. Rollback works only while the target snapshot has not been expired.

### Step 5 — Roll back only if required

**Roll back all tables of one run together**, including `quarantine.*`, `curated.corrections_applied` and `ops.coverage_gaps`. Rolling back only events or only order_lines makes `--check` STALE. [Inference]

Before each rollback record the current snapshot as `PREVIOUS_CURRENT_ID`:

```sql
SELECT snapshot_id FROM lake.curated.order_lines.refs WHERE name = 'main';
```

**DO NOT RUN without an approved target ID:**

```sql
CALL lake.system.rollback_to_snapshot(table => 'lake.curated.events',       snapshot_id => <KNOWN_GOOD_ID>);
CALL lake.system.rollback_to_snapshot(table => 'lake.curated.order_lines',  snapshot_id => <KNOWN_GOOD_ID>);
CALL lake.system.rollback_to_snapshot(table => 'lake.curated.promo_report', snapshot_id => <KNOWN_GOOD_ID>);
```

Repeat for every other table the run wrote (the Step 1 list): curated.corrections_applied, quarantine.events, quarantine.orders, quarantine.corrections, ops.coverage_gaps, and curated.bulk_customers after a rebuild. Use the snapshot whose kk-run-id is the last verified run for each table.

Use three-part names. The target must be an ancestor of the current snapshot. After a rollback the promo table is stale: leave Spark SQL and run `$RUN/jobs/promo_table.py`, then `--check`.

Verify refs, history (`is_current_ancestor`) and logical row counts. Rollback does not reverse schema evolution.

#### Undo an incorrect rollback

```sql
CALL lake.system.set_current_snapshot(table => 'lake.curated.order_lines', snapshot_id => <PREVIOUS_CURRENT_ID>);
```

`set_current_snapshot` can restore an available snapshot that is not an ancestor. Confirm first that no legitimate commit happened since the rollback, then verify refs, history and totals.

#### Practice-table evidence (scratch, not production)

Rollback and undo were tested on `lake.learning.snap` (six records; rollback to three, undo back to six; history showed seven entries for five distinct snapshots). Observed: rollback about 2 s, undo about 2 s, metadata queries 0.1 to 2.7 s. These are practice-table timings, not production recovery benchmarks. Two-part names in a procedure call produced a `CatalogNotFoundException` on one run; three-part names avoid it.

### Step 6 — Reprocess

Exit Spark SQL (`EXIT;`) and confirm the Spark application has stopped (`docker compose top spark`). Then:

```bash
# one month (path and argument verified)
$RUN/jobs/reprocess_month.py --month YYYY-MM

# whole history, if the failure cannot be isolated to one month
$RUN/jobs/rebuild.py
```

- `reprocess_month.py` writes M1–M8 above and ends by refreshing the promo table under the same lock. Exit 0; 1 error; 2 bad or missing argument; 1 also when the lock is held (no ledger row is written then). [Code]
- `rebuild.py` has no arguments (0 ok, 1 any error). **Full rebuild** here means raw → curated and quarantine → promo table. Reconcile is separate. The order and the `day(order_ts)` note are in `docs/final_rebuild_order.md`.
- Last measured (Stage 6, 16 December 2026, promo refresh included): month 2025-11 warm median 137.3 s (cold 136.1 s, slowest 147.1 s); full rebuild warm median 1,018.4 s (cold 1,046.7 s, slowest 1,157.6 s) [Observed, `runtime_report.md`, Section 2]. Earlier figures taken before the promo refresh was added to rebuild.py are not used for recovery planning.
- Repair after any stop: run the same command again. Both jobs replace data, so nothing is added twice. [Observed: run twice, identical hashes]

If the job exits 1 with `PROMO_STALE`, the promo table is behind curated: run `$RUN/jobs/promo_table.py` and then `--check`.

### Step 7 — Prove recovery

| Check | Expected | Actual | Difference |
|---|---|---|---|
| Raw source rows (orders, corrections, events) | | | |
| Curated rows | | | |
| Quarantined rows by reason | | | |
| Superseded / duplicate rows | | | |
| Unexplained rows, both anti joins | 0 | | |
| Duplicate business keys | 0 | | |
| Revenue difference against the verified run | 0 | | |
| Promo table vs curated (`--check`) | exit 0 | | |

Matching counts alone do not prove correctness. Run the same command a second time: logical content must be identical (content hash), even though snapshot IDs and file layout differ. Check that unaffected months are unchanged. Run `reconcile.py`, and only then treat the run as verified (Section 3, Step 4).

### Step 8 — Orphan files and maintenance

Orphan cleanup is storage maintenance, not a step in restoring data. Never use `rm`, a file browser or any ad hoc deletion on warehouse files.

Discovery with all writers stopped:

```sql
CALL lake.system.remove_orphan_files(table => 'lake.curated.order_lines', dry_run => true);
```

The default retention is three days, and Iceberg 1.11.0 rejects SQL intervals under 24 hours even for dry runs. An empty result does not prove there are no orphans.

Tool: `work/tools/orphan_cleanup.py` (container path `/home/jovyan/work/tools/orphan_cleanup.py`). [Observed usage]

```text
orphan_cleanup.py [-h] --mode {discover,remove} --table TABLE --cutoff-utc CUTOFF_UTC
                  --expected-snapshot EXPECTED_SNAPSHOT --manifest MANIFEST
```

Exit 0 success; 1 unexpected error; 2 refused or bad argument. It does not take the writer lock: establish exclusive access first.

Discover (non-deleting). The cutoff is the UTC time just after the failed writer stopped:

```bash
docker compose exec -T spark spark-submit /home/jovyan/work/tools/orphan_cleanup.py \
  --mode discover --table lake.<ns>.<table> \
  --cutoff-utc <YYYY-MM-DDTHH:MM:SSZ> --expected-snapshot <current snapshot id> \
  --manifest /home/jovyan/work/incidents/<name>.json
```

Review the manifest on the host at `work/incidents/<name>.json`. Confirm every path belongs to the failed run, then set `approved_by` to your name. Remove with the same arguments and `--mode remove`. Manifests live in `work/incidents/` (git-ignored); logs live in `evidence/incidents/`. After exit 2 or 1, read the message and do not rerun blindly.

Tested as a reusable tool on 14 December 2026 (about 15:54 to 15:56 UTC) on the scratch table `lake.learning.orphan_util_155414`: 13 of 13 checks passed [Observed; output in `work/incidents/orphan_test_run.txt`, which is git-ignored, so the output is not in the repository; the test script is `work/tools/test_orphan_cleanup.sh`]. It found and removed 2 planted files, and refused an unapproved manifest, a wrong snapshot, a future cutoff, an incomplete manifest and a path outside the table. **Not covered:** a pipeline table, a partitioned table, real orphans from a killed write (the planted files were copies) and a clean clone. Use `discover` first on any curated table and review every path.

Procedure: (1) exclusive access, no writers, notebooks or maintenance jobs; (2) record writer stop time, table location, current snapshot, references; (3) routine cleanup uses the approved retention cutoff, exceptional immediate cleanup needs explicit approval and a UTC cutoff just after the writer stopped; (4) `--mode discover` and keep the manifest; (5) review each path for failed-run ownership and approve the list; (6) rediscover and require an exact match, then `--mode remove`; (7) verify snapshot, refs, visible records and reconciliation, and record reclaimed bytes; (8) if deletion fails partway, stop and inspect, do not blindly rerun.

`maintenance.py` (`[-h] [--table] [--action {rewrite,expire,orphans}] [--older-than-days] [--apply]`): dry run by default. **Do not use `--apply` on the full tables until drill 1 is over.** Compaction marks the promo table stale (Section 2.3, trap 8). Do not expire snapshots needed for recovery. Retention policy (7 days, at least 5 snapshots) is set in the code; snapshots serve rollback and drill evidence, not Finance audit.

Rehearsal evidence (scratch, 14 December 2026): an interrupted scratch-table append left four unreferenced Parquet files (362,432,167 bytes); SQL discovery returned none, a short-cutoff SQL dry run was rejected, Action API discovery found all four and a controlled removal reclaimed them; visible rows and snapshot `6971722433511694755` were unchanged. Postmortem: `postmortems/2026-12-14-interrupted-write-rehearsal.md` (rehearsal, not one of the two required drills).

### Step 9 — Expected recovery time

| Operation | Time | Source |
|---|---|---|
| Initial diagnosis | 5 to 10 minutes | [Assumption]; metadata queries took 0.1 to 2.7 s on the practice table |
| Snapshot rollback or undo | about 2 s per table | practice table only; not measured on production tables |
| One-month reprocess | warm median 137.3 s (2.3 min), slowest 147.1 s, promo refresh included | [Observed, Stage 6]; target under 3 minutes |
| Full rebuild | warm median 1,018.4 s (17.0 min), cold 1,046.7 s, slowest 1,157.6 s, promo refresh included | [Observed, Stage 6]; target under 20 minutes |
| Reconcile | 321.2 s, one cold run (earlier cold run 279.6 s) | [Observed, Stage 6]; counted separately from the full rebuild |
| Isolated monthly recovery (diagnosis + reprocess + reconcile + checks) | 15 to 25 minutes | [Assumption]; replace with the drill measurement |

Measure the real end-to-end recovery time during the drill.

### Exit 137 (killed from outside)

[Code and Inference; not tested on this pipeline, only in the scratch rehearsal of 14 December 2026.] Expect: tables committed before the kill are new and the rest old; the table being written is unchanged; there may be orphan data files (the rehearsal left four); the outer and active inner ledger rows stay `RUNNING` with no FAILED or PROMO_STALE row; the lock file stays if Python died (if only the JVM was killed, Python can still remove it). Then: Section 3 Step 2, `ledger.py --release-stale`, `promo_table.py --check`, rerun the job.

## 5. Drill 05A-2 — Unexpected source schema change

### Step 1 — Detect the change before curation

Every source file is checked against a tracked contract before it reaches a table. The contract is `work/jobs/schema_contract.py`. A renamed Parquet column would otherwise read as NULL for every row without an error.

Observed on a copy of one new-layout file (pyarrow only, no Spark, copy deleted, raw sha256 unchanged) [Observed]:

| Copy | Result |
|---|---|
| unchanged | no problem |
| `price_pesewas` renamed to `price_minor` | missing `price_pesewas`; unexpected `price_minor` |
| columns in reverse order | no problem (order is not checked) |

On a changed column in a source file the pipeline behaves as follows [Code; the same path was proven in the `drift_` test namespace]:

- exit code 1 with `SchemaDrift: N file(s) break contract X; first: <path>: missing a; unexpected b or c: expected t, found u`;
- one row per bad file in `lake.quarantine.source_files` (`src_file, contract, detail, reason = schema_drift, run_id, quarantined_at`); each retry appends again; there is no checksum column, so record `sha256sum` yourself;
- ledger `FAILED` on the ingest job and on the outer rebuild;
- no table is written by the failing job. A clickstream drift leaves R1–R7 new and a drift in orders leaves R1–R6 new; curated events, curated order lines and the promo report are unchanged;
- `check_prices` also raises `SchemaDrift`, after `raw.events` is already written.

Limits [Code]: `reprocess_month.py` reads raw tables, not files, so it never checks source files; only a rebuild or an ingest job does. The two CSV files are not covered by the contract: bad lines go to `quarantine.reference_lines`, and a changed CSV header has not been tested. `schema_contract.py` run on its own checks the 19 live tables, not files (exit 0 all match, 1 mismatch, no ledger row).

Detection and quarantine therefore happen **before any curated-table commit**, but after some raw tables have been replaced. That is why the state after a drift stop must be checked with Section 4, Step 1 as well.

### Step 2 — Preserve and quarantine the file

The raw file stays where it is. Do not move, edit or delete it. Record its checksum and schema:

```bash
mkdir -p evidence/incidents/schema-change
docker compose exec spark sha256sum "$SOURCE_FILE" > evidence/incidents/schema-change/source.sha256
```

Distinguish file-level rejection (`quarantine.source_files`) from row-level rejection (`quarantine.events`, `.orders`, `.corrections`) so reconciliation does not double count.

### Step 3 — Stop or continue?

**Decision:** stop loudly. The unresolved incompatible file blocks the run (exit 1, ledger FAILED); the last verified results stay in place.

**Rejected alternative:** skip the incompatible file and publish the rest as if the data were complete. It would distort orders, revenue, conversion and promotion lift without an error. **Cost if wrong:** a blocked run delays new data until the contract is resolved. **What would change it:** an agreed rule for a partial run, set with Finance.

### Step 4 — Classify the change

An additional nullable column may be compatible after review. A renamed column must be mapped explicitly to its approved business meaning. A missing or incompatible financial field must not be replaced with NULL or zero. A change in meaning or unit (for example pesewas versus cedis) needs confirmation from the source owner or Finance even if the type is unchanged.

### Step 5 — Apply an approved correction

Update the tracked contract and the transform in code. If the curated table needs an approved additive column, use schema evolution (`ALTER TABLE lake.curated.order_lines ADD COLUMNS (...)`); do not drop and recreate a table. Test the contract against old and new formats (including `price_ghs` / `price_pesewas` and the naive / UTC timestamps). Confirm no Spark application is running, then run `rebuild.py`, the only path verified end to end for ingesting source files.

**Shorter route [Verify, not tested as a chain].** No job loads a single export. `ingest_orders.py` runs on its own but takes no arguments and reloads every order export, replacing all of `raw.orders` (it ran standalone once, 2026-12-15 about 10:19 UTC, 44.6 s by ledger times, 5,310,290 rows). Each step below has run successfully on its own, but never as a chain with a corrected export:

```bash
$RUN/jobs/ingest_orders.py
$RUN/jobs/reprocess_month.py --month YYYY-MM     # every month the export touches
$RUN/jobs/reconcile.py
```

Limits [Code]: for duplicate order lines the latest `exported_at` wins, so a corrected file without a later `exported_at` may not replace the old rows; the bulk-customer list is not recalculated (only a full rebuild does that); the lock is released between steps, so until the month step runs `promo_table.py --check` can say CURRENT although `raw.orders` is newer. `ingest_events.py` (clickstream) and `ingest_reference.py` (products, promotions, Finance corrections) also reload everything; changed products or promotions affect the promo report for all months, so use `rebuild.py` for those.

### Step 6 — Validate recovery

- The changed file is accepted under the approved contract.
- Reconcile passes (Section 4, Step 2): every source row has one outcome; file-level and row-level quarantine do not overlap.
- Required financial fields are valid; historical records are unchanged.
- No new duplicates; rerunning the same input gives the same content hash.
- `promo_table.py --check` exits 0 and promo counts and revenue match the curated tables.

Mark the quarantine incident resolved in the incident record. Retain the original `quarantine.source_files` rows and reasons.

### Step 7 — Client impact during the incident

Adwoa and Nana keep using the last verified result, marked with its freshness and the affected period. The new period is delayed or incomplete. If no earlier verified result exists, show the metric as unavailable, not zero. A missing price can drop revenue from a SUM while the order is still counted.

Nothing in the code stops a reader. The control is the message below plus the three signals in Section 2.3, trap 3.

## 6. Communication

- **Data Engineering:** incident details, affected jobs, source files, run and snapshot IDs, sanitized logs, recovery actions.
- **Adwoa (analyst):** affected tables and periods, last verified data time, and whether the results are safe to query.
- **Finance:** affected revenue, order counts, corrections, reconciliation status, and whether sign-off must be delayed.
- **Nana Adjei:** business impact, affected promotion decisions, last trustworthy results, time of the next update. Avoid technical terms.
- **Instructor:** sanitized drill evidence, outcomes and unresolved limitations.

**Initial message:** Processing for [affected period] has been interrupted. The last verified results remain available as of [timestamp]. New results are not yet confirmed. We are investigating [brief reason] and will update you by [time].

**Resolution message:** Processing for [affected period] has been recovered. Reconciliation accounts for all source records, and repeat processing introduced no unexpected duplicates. The affected promotion results have been validated and are available as of [timestamp]. Send it only after these claims are verified.

## 7. Prohibited actions

Never:

- edit, move or delete original raw exports;
- run `docker compose down -v`;
- use `rm`, a file browser or ad hoc deletion on warehouse files (only the reviewed `orphan_cleanup.py` removes approved candidates);
- drop or purge production tables to resolve an incident;
- run `rebuild.py --help` or `reconcile.py --help`;
- run a second Spark application, `spark-sql` included, while a job is running;
- run concurrent pipeline writers;
- use `maintenance.py --apply` on the full tables before drill 1 is over;
- roll back to an unverified snapshot, without recording `PREVIOUS_CURRENT_ID`, or one table of a run on its own;
- restore a snapshot without checking for intervening legitimate commits, or roll back Finance corrections without a recovery plan;
- expire snapshots needed for recovery;
- remove orphan files while a writer may be active, or treat an empty dry run as proof that none exist;
- edit ledger rows by hand without approval;
- replace missing financial values with zero without an approved business rule;
- publish incomplete or unreconciled results as final;
- commit credentials, Jupyter tokens, incident logs or sensitive raw records;
- share incident evidence without reviewing and redacting it.

## 8. Incident closure

Close an incident only when: the state of every affected table is established; reconciliation passes; duplicate and unexpected-row checks pass; revenue and promotion metrics are validated; `promo_table.py --check` exits 0; repeat processing is proven safe; unaffected months are unchanged; a later `SUCCEEDED` reconcile row is recorded; failed-write artifacts are cleaned up or scheduled for safe cleanup; stakeholders have the recovery update.

Within one day, write a blameless post-mortem under `postmortems/`. Label scratch rehearsals separately; complete distinct post-mortems for both required drills. Record: timeline with UTC timestamps; detection method; actual recovery duration; impact on Nana's numbers and the reader-visibility assessment for Adwoa; contributing factors; what the runbook got right and wrong; follow-up actions with owners. Update this runbook with the lessons.

## 9. Status and open items

### Verified (scratch or observed on the built pipeline)

- [x] Snapshot inspection (`.history`, `.snapshots`, `.refs`, `.files`) on the practice table.
- [x] Rollback and undo on the practice table; timings recorded.
- [x] Orphan-file discovery and cleanup on a scratch table (Action API); four files removed, baseline preserved.
- [x] Production table names, write order and commits per table read and observed (Section 4).
- [x] Month job and full rebuild implemented; one month and full rebuild run twice with identical hashes.
- [x] Run ledger, single-writer lock and stale-lock release implemented.
- [x] Schema-contract detection tested on a copy of one file (pyarrow only).
- [x] Reconcile by left anti joins in both directions: 0 unexplained on full history. Ledger job value `reconcile` confirmed (latest SUCCEEDED row `reconcile-20261216T111255Z-e89f89`, Stage 6, 0 unexplained).
- [x] `orphan_cleanup.py` scratch test, 13 of 13 (Section 4, Step 8).
- [x] Stale promo table detected (`--check`), tested on the dev copy.

### Still open

- [ ] Rollback and undo on the real curated tables (commands listed, not run).
- [ ] Exit 137 behaviour on this pipeline (only inferred from code and the scratch rehearsal).
- [ ] `orphan_cleanup.py` on a pipeline table, a partitioned table, real orphans from a killed write, and a clean clone (scratch test 13 of 13 passed on 14 December; its output is git-ignored).
- [ ] The shorter ingest route (`ingest_orders.py`, month reprocess, reconcile) as a chain with a corrected export. `rebuild.py` stays the verified route.
- [ ] CSV header drift behaviour.
- [ ] A publication gate. None exists; the signals are the exit code, the ledger status and `--check`.
- [ ] `--check` blind spot for promotions and products (trap 4); `--release-stale` leaves the inner row `RUNNING` (trap 7).
- [ ] Both required drills run and written up in separate post-mortems.
- [ ] Measured end-to-end recovery time.

## 10. Revision history

| Version | Date | Changes |
|---|---|---|
| 1.0 | 2026-12-14 | Initial pre-drill procedures |
| 1.1 | 2026-12-14 | Secret protection, atomic commit explanation, single-writer policy, direct source reconciliation, schema rename detection |
| 1.2 | 2026-12-14 | Three-part names, rollback undo, snapshot ancestry checks, practice-table timings |
| 1.3 | 2026-12-14 | Intermediate draft: immediate cleanup proposal; SQL short-cutoff assumption disproved |
| 1.4 | 2026-12-14 | Retention policy, scratch Action API evidence, quick reference, ledger fallback, reader visibility, schema policy |
| 1.5 | 2026-12-14 | Pre-drill version with provisional `lake.kk.*` names and pending items |
| 1.6 | 2026-12-15 | Rewritten against the built pipeline: real table, job and ledger names; write order, commits and interruption table; lock and exit 137; schema-contract behaviour; reconcile joins; traps found in the code; measured timings; open items |
| 1.6.1 | 2026-12-16 | Full-rebuild estimate aligned with `runtime_report.md` (an estimate, replaced by measured figures in 1.6.3); typo and whitespace fixes |
| 1.6.2 | 2026-12-16 | Restored from v1.5: orphan-cleanup discover/remove example, manifest approval step (`approved_by`), manifest and log locations, placeholder note |
| 1.6.3 | 2026-12-16 | Stage 6 measured figures replace the pre-promo-refresh and estimated timings (Section 2.2, Section 4 Steps 2 and 6, Step 9 table, Section 9); reconcile last-run details updated |
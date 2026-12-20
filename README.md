# Kloud Kart history pipeline (Lab 05A)

Two years of Kloud Kart clickstream and order exports, curated into Iceberg tables with PySpark, so that the analyst's promotion report runs reliably and Nana Adjei gets numbers she can trust.

The report as supplied could not be trusted. For 43 of 74 promotions it counted no views or cart adds, the app's order clock ran an hour ahead for 14 months, and November 2025 revenue was counted twice. The pipeline fixes or flags each of these and accounts for every source row: 113,235,569 raw rows in, 112,584,673 curated, 650,896 removed with a stated reason, 0 unexplained. Measured on the supplied 4 CPU / 6 GB container with the full two-year history, the full rebuild takes 17.0 minutes and one month 2.3 minutes (warm medians), against targets of 20 and 3 minutes. Cold runs, CPU, memory and the open questions are in [runtime_report.md](runtime_report.md).

## Read in this order

| Question | File |
|---|---|
| What is wrong with the data, and what does it do to the report? | [data_findings.md](data_findings.md) |
| Why was each design choice made? | [decisions/](decisions/) (six ADRs, below) |
| What does Nana need to know? | [client_memo.md](client_memo.md) |
| How fast is it, and does it meet the targets? | [runtime_report.md](runtime_report.md) |
| What was added beyond the brief? | [improvement.md](improvement.md) |
| What do I do when a job fails or a source file changes? | [runbooks/recovery.md](runbooks/recovery.md), [postmortems/](postmortems/) |
| What is still unanswered, and who must answer it? | [docs/questions.md](docs/questions.md) |

### Decisions

| ADR | Decision |
|---|---|
| [ADR-001-spark-justified.md](decisions/ADR-001-spark-justified.md) | Spark and Iceberg for curation, pandas for reporting; the single-machine alternative was run; flip point stated |
| [ADR-002-read-design-and-formats.md](decisions/ADR-002-read-design-and-formats.md) | How the two source layouts are read and stored |
| [ADR-003-duplicates-and-versions.md](decisions/ADR-003-duplicates-and-versions.md) | Resent events and the twice-exported month |
| [ADR-004-time-window-gap-and-app-clock.md](decisions/ADR-004-time-window-gap-and-app-clock.md) | Time window, the migration gap and the app clock fix |
| [ADR-005-metric-definitions.md](decisions/ADR-005-metric-definitions.md) | How each promotion metric is defined |
| [ADR-006-corrections-as-replacements.md](decisions/ADR-006-corrections-as-replacements.md) | Finance corrections applied as idempotent replacements |

## Pipeline at a glance

```
raw exports (read-only)
  -> ingest_reference / ingest_orders / ingest_events   raw.* tables
  -> curate.py                                          curated.* and quarantine.* tables
  -> promo_table.py                                     curated.promo_report
reconcile.py checks every source row against curated and quarantine (left anti joins, both directions)
```

- Catalog `lake` (Hadoop catalog), namespaces `raw`, `curated`, `quarantine`, `ops`.
- One writer at a time: a lock file covers the whole catalog. Every job writes a row to `lake.ops.run_ledger`.
- `rebuild.py` rebuilds everything from the raw files. `reprocess_month.py --month YYYY-MM` rebuilds one month and refreshes the promo table. Running either again gives the same content.
- `promo_table.py --check` exits 0 when the promo table matches the curated tables and 3 when it is stale.
- Every source file is checked against a schema contract before it reaches a table. A changed file stops the run; nothing is skipped silently.

## Setup and run

**Prerequisites:** Docker Desktop (or Docker Engine with Compose v2), about 8 GB of free RAM and about 12 GB of free disk. The supplied image `quay.io/jupyter/pyspark-notebook:2026-07-13` holds Python, Spark and the tools the jobs need, so there is nothing else to install. [`requirements.txt`](requirements.txt) lists the Python, `pyspark`, `pyarrow`, `pandas` and `numpy` versions that image provides, read from the image on 18 December 2026.

```bash
cp .env.example .env            # set COHORT and a JUPYTER_TOKEN of your own; never commit .env
docker compose up -d
docker compose ps               # iceberg-jar should show "exited (0)", spark "running"
```

Generate the history inside the container (the output folder must be empty):

```bash
# small copy for development
docker compose exec spark bash -c 'python /home/jovyan/tools/generate_history.py --cohort "$COHORT" --out /home/jovyan/data/dev --scale 0.02'
# full two-year history (20 to 40 minutes)
docker compose exec spark bash -c 'python /home/jovyan/tools/generate_history.py --cohort "$COHORT" --out /home/jovyan/data/history'
```

Run the jobs:

```bash
RUN="docker compose exec -T spark spark-submit /home/jovyan/work"
$RUN/jobs/rebuild.py                          # full rebuild, no arguments
$RUN/jobs/reprocess_month.py --month 2025-11  # one month
$RUN/jobs/reconcile.py                        # verification run, separate from the rebuild
$RUN/jobs/promo_table.py --check              # exit 0 current, 3 stale
$RUN/jobs/ledger.py                           # who holds the lock, recent runs
```

`rebuild.py` and `reconcile.py` have no argument parser. `--help` starts the real job, so do not use it.

Adwoa's laptop report (a lean copy of the report that runs inside her 2 CPU / 2 GB limit) needs Python with pandas and pyarrow. The export and report commands, the manual sha256 check and the tested limits are in `improvement.md`.

### Tests

The tests are in `work/tests/`. The first lines of each file give its `spark-submit` command. Run them one at a time and never while another job is running, because the container has only 6 GB and the lock covers the whole catalog.

Stop the stack with `docker compose down`. `docker compose down -v` also deletes the generated data and the warehouse; do not use it unless you mean to regenerate everything.

## Where things live

| Path in the container | Stored in | What goes there |
|---|---|---|
| `/home/jovyan/work` | `./work` on your disk | code, notebooks, reports |
| `/home/jovyan/data` | Docker volume `kk-data` | generated exports (read-only evidence) |
| `/home/jovyan/lake/warehouse` | Docker volume `kk-lake` | the Iceberg catalog `lake` |

## Repository map

| Path | What it holds |
|---|---|
| `data_findings.md`, `client_memo.md`, `improvement.md`, `runtime_report.md` | Deliverables |
| `decisions/` | The six ADRs |
| `runbooks/`, `postmortems/` | Recovery procedure and blameless post-mortems |
| `docs/` | Open questions (`questions.md`) and the rebuild order (`final_rebuild_order.md`) |
| `work/jobs/` | The pipeline: ingest, curate, promo table, reconcile, ledger, maintenance, schema contract, curated export |
| `work/tests/` | Acceptance and reprocess tests |
| `work/tools/` | Guarded orphan-file cleanup and its test script |
| `work/diagnosis/` | Read tests and counts behind `data_findings.md`, outputs in `out/` |
| `work/bench/` | Benchmarks: `out/` (run logs and tables), `probes/` (Spark vs pandas tests), `promo/` (report benchmarks), `baseline/` (the supplied pandas baseline: run record and memory samples) |
| `work/out/` | Outputs of pipeline runs and reprocess proofs |
| `work/laptop_report.py` | The analyst's lean report; it runs on her laptop, not in Spark, so it sits outside `work/jobs/` |
| `requirements.txt` | Python and package versions of the supplied image, read from the image |
| `docker-compose.yml`, `spark-defaults.conf`, `generate_history.py`, `analyst_promo_report.py`, `.env.example` | Supplied with the lab bundle |

## Limits and versions

- Spark container: 4 CPU / 6 GB, no swap. Analyst laptop for the pandas baseline: 2 CPU / 2 GB, no swap. Both are as supplied; they have not been changed.
- Iceberg 1.11.0. The supplied Spark image is 4.1.2, while the module text says 4.1.3; the difference is recorded in `runtime_report.md`. Spark documentation for the version in use: https://spark.apache.org/docs/4.1.2/
- Raw exports and landed files are read-only evidence; nothing in this repository edits them.
- Timelines, drills and open items are in `runtime_report.md` (sections 7 and 8) and `docs/questions.md`.

## Tested on

- **Timings:** 16 December 2026, the supplied container (Spark 4.1.2, Iceberg 1.11.0, 4 CPU / 6 GB). The Stage 6 runs started from commit `d378edd`, and the job code did not change during them. Afterwards the Python files were reformatted with `ruff format` (ruff 0.17.7) and unused imports and comments were removed from tests, probes and diagnosis scripts. The files in `work/jobs` changed in layout and comments only, and their syntax trees were checked identical. The timings were not repeated.
- **Code under test:** commit `55f77d6` on `main`, the last commit that changed code. Later commits change documents, add `requirements.txt` and tidy the scripts in `work/tests`, `work/diagnosis` and `work/tools` (descriptive names, paths taken from the script's own location or `KK_DATA`, run commands in the docstrings, `main()` guards, scratch cleanup in a `finally` block). No file in `work/jobs` changed. Eight of the tidied test scripts were run on small synthetic data or with stand-ins for the lake. Seven gave the same output as the earlier version, apart from one added or relabelled line in each of `edge_months`, `drop_order_day` and `restore_events_layout`; the earlier `drift.py` reads a fixed container path, so only the new one was run. None was re-run on the full lake, and the files in `work/out/` are the outputs of the earlier versions.
- **Clean clone:** 16 December 2026, commit `67e2b55` cloned into a new folder: all 363 tracked files present, every file named in this README exists, `docker compose config` validates, every Python file compiles, and the repository scan reports no secret. The full data generation and rebuild were not repeated from the clone; the Stage 6 runs used the same job code in the working copy.
- **Laptop report:** tested under the laptop's limits (2 CPU / 2 GB), not on Adwoa's own machine.

## Submission checks

A scripted scan of the repository was run before submission and every real finding was fixed. Findings left as they are, with the reason:

- **Dependency file.** The lab bundle supplies none. `requirements.txt` was added from the versions inside the supplied image (Python 3.13.14, pyspark 4.1.2, pyarrow 24.0.0, pandas 2.2.3, numpy 2.4.6). The image is pinned to a dated tag and is what runs. The laptop report's package needs are described in `improvement.md`.
- **ADR headers** (`- **Status:**`, `- **Date:**`, `- **Decision owner:**`) follow the supplied house template.
- **Order status words** such as those in `data_findings.md` and the ADRs are values in the data, not placeholders.
- **Acceptance tests read the real tables** because the brief's checks are about the real history.
- **`.env`** holds the lab's own local token; it is git-ignored and not in the history.
- **Linter findings.** `ruff format` was applied to the project's own Python files. Rule findings that remain are strict-rule items in benchmark and probe scripts, and the two supplied bundle files were not edited; the pipeline code in `work/jobs` is clean for unused imports, unused variables and empty f-strings.
- **Measurement probes.** The scripts in `work/bench/probes/*.sh` use fixed container paths and plain variables. They are kept exactly as they were run for the Stage 6 measurements, so they were not edited. `work/bench/out/stage6/raw_size.txt` shows an `ls` of the lock file that found none, which means no job held the lock at that moment.
- **`work/learning/`** holds module exercises, two of which use UDFs on purpose. The pipeline does not use or import them.
- **`docker-compose.yml`** is the supplied file, with no healthchecks and the supplied limits (4 CPU / 6 GB). It was not changed.
- **One early merge commit** has a non-conventional message, and one unmerged branch, `docs/data-findings`, holds an earlier draft of the recovery runbook; the current runbook is on `main`.
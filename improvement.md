# Improvement beyond the brief: curated export for Adwoa's laptop

Lab 05A only. Facts are marked [Observed], [Inference], [Brief fact] or [Open question].

## The problem it solves

Adwoa's original reporting script exceeds the memory available on her 2 CPU / 2 GB laptop. Even when a leaner implementation completes, reporting directly from the raw exports reproduces incorrect business totals. A useful improvement must allow Adwoa to produce reliable promotion figures within her existing hardware limits and give Nana results consistent with the curated data used for budgeting.

## What I built

### Attempt 1 (rejected): project only the key columns in reconcile.py

**Prediction (before the run):** I expected projecting only the required columns before the left anti joins to reduce shuffle volume, memory consumption and disk spill, resulting in faster reconciliation without changing its output. The idea was proposed by Claude and I adopted it without first checking the query plan.

**Change:** Two lines in `trace()`: select only the join keys and the reason before each left anti join.

The tested file is `work/bench/probes/reconcile_after_attempt.py` (SHA-256 `cb154aeea1a732e5ce70fb92c05196dc2f7409661877ab65fcf8603afd668fa7`).

The job file `work/jobs/reconcile.py` was reverted to the original (SHA-256 `186492164c9bff135b36f710dcd198e5901a090a47ac14a64206abcb5c02063a`).

**Result** (4 CPU / 6 GB; 113,235,569 raw rows in, 112,584,673 curated rows, 650,896 removed with a reason, zero unexplained; cold plus three warm runs, 16 December 2026, 04:09–04:47 UTC, nothing else running) [Observed]:

| Measure | Before: cold | After: cold | Before: warm median | After: warm median |
|---|---:|---:|---:|---:|
| Wall time | 279.6 s | 285.6 s | 278.3 s | 281.1 s |
| CPU | 355% | 360% | 357% | 355% |
| Peak memory | 5.70 GiB | 5.71 GiB | 5.77 GiB | 5.82 GiB |
| Spill to disk | 1.787 GB | 1.787 GB | 1.787 GB | 1.787 GB |
| Shuffle written | 3.539 GB | 3.538 GB | 3.538 GB | 3.538 GB |

Warm peak memory is the highest of three runs, not the median.

The output is identical: 11 rows with the same SHA-256 hash, `7202238a3067a82ef7f46d9975420f90b1926d6ecd978846595bc742b7a63e42`.

The change increased the warm median runtime by approximately 1%, with no reduction in disk spill or shuffle. The measured results do not justify adopting it.

**Why it failed:** Spark already prunes unused columns. All 12 anti-join queries read and shuffle the same columns before and after the change (`work/bench/out/reconcile_plan_columns.txt`).

Next time, I would inspect the optimised and physical query plans before proposing a change, checking whether Spark already performs the intended optimisation. I would then use measured shuffle, spill and execution metrics to establish whether there is a genuine opportunity for improvement.

**Not taken:** One full outer join to cover both directions. This would conflict with the brief's requirement to reconcile using left anti joins. It was not tested, and any expected reduction in shuffle remains an inference.

### Improvement 2 (delivered): exported curated files and a lean laptop report

**What it is:** `work/jobs/export_curated.py` copies exactly the data files listed by the current snapshots of the curated tables into a new folder and writes a manifest. `work/laptop_report.py` builds the report from that folder using pandas and pyarrow, without requiring Spark.

#### Checks that passed [Observed]

- The delete-file guard in `export_curated.py` stopped with exit 4 on a scratch table containing a real delete file. Reading its Parquet files directly would have returned 10 rows instead of nine. The scratch table and namespace were subsequently dropped without changing other tables or files.
- `export_curated.py` returned exit 5 for an extra file, a missing file, a changed manifest, a missing manifest and a damaged data file (a changed byte, truncation, unreadable content), tested on throwaway folders. An unchanged rerun exits 0. This check runs where Spark and the lake are available, not on Adwoa's laptop.
- Export row counts match the curated table counts at the manifest snapshots: 107,493,310 events and 5,089,479 order lines.
- Reading the entire table folder rather than the files referenced by the current snapshot produces incorrect totals: 35,662,049 views instead of 5,548,101. This demonstrates why snapshot-aware export is necessary.

#### How Adwoa uses it

Adwoa needs Python, pandas and pyarrow, together with `laptop_report.py` and the complete exported folder, including its manifest. She must keep the original folder structure and the manifest when copying.

From the directory containing the reporting script, she runs:

`python laptop_report.py --export <export folder> --out promo_report_laptop.csv`

**What the script checks:** before it writes the output it checks that every listed file exists with the size the manifest records, and that the rows read from each table equal the manifest's row count [Observed from the code, not tested]. It stops with exit 1 if either check fails, and with exit 1 for any other error, such as a missing manifest or a broken Parquet file. Exit 2 means missing arguments. Exit 0 means the report was written.

**What it does not check:** the sha256 values in the manifest. A file damaged without changing its size or row count could give wrong numbers with exit 0. After each copy, Adwoa must compare the sha256 of the files with the values in the manifest (for example with `sha256sum` or `Get-FileHash`) before trusting the output.

The snapshot IDs in the manifest identify the source table versions. The report output does not carry them, so Adwoa must confirm from the manifest that they match the intended reporting versions.

#### Limits

[Observed unless otherwise marked.]

- The laptop report reproduces 17 of the 67 columns: promotion ID, 14 metrics and two view-to-buy columns. Baseline, lift, gift value, suspected missing discounts, promotion names and dates, coverage flags and snapshot IDs remain outputs of the main pipeline.
- `laptop_report.py` checks file sizes and row counts but not sha256 (see above); the sha256 check is manual.
- Testing was performed in a container configured with the laptop's resource limits, not on Adwoa's physical laptop.
- Transfer time for the approximately 1.58 GB export has not been measured.
- A source file in the lake that cannot be opened causes exit 1 and a traceback. The export fails closed.
- The export becomes stale when a rebuild changes the source snapshots. The manifest's snapshot IDs identify its source versions.
- Exports are not recorded in the run ledger; the manifest is their record.
- The export rejects snapshots containing delete files rather than attempting to reproduce their deletion semantics.

## What it is worth to Adwoa and Nana

Adwoa gets reliable promotion figures within her existing hardware limits, and Nana gets results consistent with the curated data used for budgeting.

### Before and after

Adwoa's laptop limits: 2 CPU / 2 GB, no swap [Observed].

| Measure | Before: original script on raw files | After: laptop report on curated export |
|---|---|---|
| Data size | 107,923,388 events, 2,157 MB | 107,493,310 events, 5,089,479 order lines, 1,577 MB, 219 files |
| Cold run | Killed after 22.7 s, exit 137, single run | 11.6 s |
| Warm median | Not measured | 9.1 s (8.8, 9.1, 9.2) |
| CPU | 150% | 122% cold, 131% warm |
| Peak memory | 2,033 MiB | 350 MiB cold, 345 MiB warm |
| Result | No report | 74 promotions; zero differences across 1,036 compared values |

Two things changed together: the reporting implementation and the input data.

The lean implementation addresses the memory problem. A lean script on the raw files also completes using 277 MiB, demonstrating that the original crash was not an unavoidable consequence of the data volume.

The curated input addresses the correctness problem. Curation removes duplicate events, maps the delivered event names to the standard ones (`curate.py`; names it does not know go to quarantine), applies the timestamp and Finance corrections, and flags the bulk buyer. The snapshot-aware export ensures that Adwoa reads only the files belonging to the intended table versions.

The delivered report matches all 1,036 compared values from `curated.promo_report`.

Cold peak memory fell from 2,033 MiB at the failed run to 350 MiB in the successful report, approximately 82.8% lower. This compares a failed execution with a successful one, not two completed equivalent workloads.

A runtime speedup against the original script cannot be calculated because the original never completed.

## What it cost

**Export cost:** 16.5 seconds, 229% CPU, 861 MiB peak on 4 CPU / 6 GB, producing 1,577,238,236 bytes [Observed, single run].

A second run took 13.2 seconds, rewrote no files and produced the same manifest hash:

`c1184973c4d47850814665924a9c69badc380fbd415e72edf750afb65370584d`


**Running cost [Observed unless marked]:** the export must be regenerated and recopied after every rebuild or correction; after each copy Adwoa compares the sha256 values by hand; the 1.58 GB copy needs storage and transfer, and transfer time has not been measured.

## Judgement note

- **Decision:** Adopt the snapshot-aware curated export and lean laptop report because they provide Adwoa with verified reporting results within her existing resource limits.
- **Rejected alternative:** Give Adwoa a read-only mount of the warehouse. The table folders hold 797 and 206 Parquet files outside the current snapshots, and reading the whole folder gave wrong totals (888 compared values different). The supplied Pandas service also has no such mount. A mount would need an Iceberg-aware reader on her side, which the 2 GB laptop was not tested with.
- **Cost if wrong:** An outdated or damaged export could lead Adwoa and Nana to use incorrect figures, and the damaged case is only caught if Adwoa runs the manual sha256 check. The export also introduces additional storage, transfer and refresh costs.
- **What would change it:** A requirement for fresher data, the full 67-column report on the laptop, unacceptable transfer costs, copies that arrive damaged (which would justify adding a sha256 check to `laptop_report.py` and re-measuring it), or an Iceberg-aware reader that provides equivalent correctness and performance without requiring a separate export.

## Evidence

- `work/bench/out/improvement2/` — runs, `checks.log`, `exit5_test_v2.log`
- `work/bench/out/reconcile_compare.txt`
- `work/bench/out/reconcile_plan_columns.txt`
- `work/bench/out/runs.csv`
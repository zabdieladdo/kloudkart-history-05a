# ADR-001: Use Spark and Iceberg for historical curation and Pandas for reporting

- **Status:** Accepted
- **Date:** 2026-12-16
- **Decision owner:** Zabdiel
- **Lab:** 05A only

## Context

Nana must choose next quarter's promotion budget. Adwoa's Pandas script is killed on her laptop (2 CPU / 2 GB, no swap). Someone suggested a cluster, someone else a bigger laptop. The brief asks for a straight answer at today's volume and at triple it, with the cheaper alternative actually run.

Facts [Observed]: 107,923,388 clickstream rows, 107,493,893 distinct `event_id` (429,495 duplicates, all across files, none inside one file: the 16 February 2026 resend file repeats rows from 9 to 15 February); 5,310,290 order lines.

The supplied baseline script is killed (exit 137) at the 2 GiB limit. On the full history it was killed after 22.7 s having read 9,265,060 events (peak 2,033 MiB, 150% CPU, one run). On a 3,103,474-event test dataset it completed (peak 1.926 GiB, one run); on a 3,463,179-event test dataset it was killed (exit 137) in two runs (peak 2,027 MiB in the second). CPU and cold/warm were not recorded for the Stage 4 runs.

Volume is about 4,000 orders a day, expected to triple.

Targets: a full rebuild under 20 minutes and one month reprocessed under 3 minutes, on the supplied 4 CPU / 6 GB container. There is no cloud budget [Brief fact].

## Decision

I decide to build and maintain the curated tables with Spark and Iceberg, and to produce Adwoa's promotion report with Pandas from an export of the curated files. Spark is not justified for the report and is not justified by volume or speed (at equal resources, 4 CPU / 6 GB, Pandas deduplicated the full history faster and with less memory); it is justified for curation because the brief requires it and because Iceberg provides atomic commits and snapshots for recovery.

The numbers, the flip point and the tests behind this are in the Appendix.

## Alternatives considered

### Alternative A: Leaner Pandas, also for curation

- **How it would work:** Run the work in Pandas at 2 CPU / 2 GB and 4 CPU / 6 GB on raw files, and at 2 CPU / 2 GB on curated data.
- **Why it is attractive:** Reading tables that Spark has already built, lean Pandas at 2 CPU / 2 GB reproduces `curated.promo_report` exactly (0 of 1,036 compared values differ). A test script that deduplicated again took 15.5 seconds warm and 611 MiB. `laptop_report.py`, which reads the exported, already deduplicated files, takes 9.1 seconds warm and 350 MiB (see Measurements in the Appendix). This is accepted for reporting.
- **Why rejected (for curation):**
  1. The brief requires a PySpark and Iceberg pipeline.
  2. Curation has to run on the larger machine, not on Adwoa's laptop. Global event deduplication is the step that does not fit comfortably in 2 GB: 1,827 of 2,048 MiB in one pass at 1x, and three passes taking 528 seconds at 3x. This is a reason to curate centrally in the 4 CPU / 6 GB environment. It is not a reason for Spark: at those resources Pandas deduplicated faster and with less memory (1x: 79.8 s and 1,916 MiB against Spark's 158.1 s and 4,855 MiB; 3x: 237.1 s and 3,709 MiB against Spark's 404.5 s and 4,879 MiB, with 3.5 to 3.7 GB spilled to disk).
  3. The curated pipeline provides Finance corrections, bulk-buyer identification, quarantine and reconciliation by anti join. Iceberg provides atomic table commits and snapshots for rollback and recovery-drill evidence. The raw-file report provides none of these.
  4. Not tested: the whole curation (Finance corrections, quarantine and single-month reprocessing) in Pandas. The decision does not claim that Pandas cannot do it.
- **Handover to Adwoa (decided):** a handover copy of an export folder, not a mount of the warehouse. The tests are in the Appendix.

### Alternative B: Bigger laptop

- **How it would work:** Adwoa gets a machine of about 4 GiB, which would run the 3x single-pass deduplication [Inference: 3,709 MiB measured peak, including about 100 MiB of idle Jupyter].
- **Why it is attractive:** Single-pass global deduplication uses 1,827 MiB at 1x, leaving 221 MiB of headroom. A single pass at 3x peaked at 3,709 MiB when run with 6 GB, so it does not fit in 2 GiB; the three-pass version completes at 1,916 MiB with 132 MiB of headroom.
- **Why rejected:** Not needed as an immediate requirement. Extra hardware is not needed to run the measured reporting workload; it would only remove the need for passes in curation.

### Alternative C: Rented cluster

- **How it would work:** Rent a cluster to run the curation and the report.
- **Why it is attractive:** Capacity would not be limited to one machine.
- **Why rejected:** The brief requires ordinary hardware and no cloud budget. The measured reporting results also give no evidence that a multi-machine cluster is needed at current or triple volume.

## Consequences

- **What this buys:** a measured split between reporting and historical curation, data correctness preserved, recovery through Iceberg snapshots, a laptop report that runs on correct data in about 10 seconds, and a Spark pipeline that meets both processing targets in the Stage 6 clean run (full rebuild 17.0 min, one month 2.3 min, warm medians).
- **What this costs:** two engines to maintain; an export folder that must be regenerated and recopied after every rebuild or correction, otherwise Adwoa's copy is stale; and the manifest's sha256 values must be checked by hand after each copy, because `laptop_report.py` checks file sizes and row counts but not sha256.
- **What it costs the client if I am wrong:** if the curation could be done in Pandas with less complexity, keeping Spark adds processing and maintenance for nothing. If the Pandas report outgrows the laptop, Adwoa's report needs another execution plan. If the exported copy goes stale unnoticed, the laptop shows old numbers; the manifest's snapshot ids are the way to detect that, because the laptop report itself carries none.
- **What would make me revisit this:**
  - global deduplication no longer fits the available resources or time targets;
  - reporting volume or requirements exceed the demonstrated single-machine capability;
  - a future consumer needs more than the current reporting workload, including Lab 05B requirements;
  - a single-machine columnar engine such as DuckDB (not benchmarked here) demonstrates equivalent curation, reconciliation and recovery while meeting both pipeline targets;
  - Adwoa needs the lift columns on her laptop, which would mean exporting the promotion table or recomputing the baseline there.

## What this survives

- **At 3x volume (323.8M events, synthetic and labelled):** the raw-file report with the old logic ran in Pandas at 2 CPU / 2 GB in 42.4 s warm and 434 MiB, and in Spark at 4 CPU / 6 GB in 76.1 s and 3,084 MiB. Global event deduplication in Pandas at 2 CPU / 2 GB needs three passes (528 s, 1,916 MiB, single run, 132 MiB of headroom); in Spark at 4 CPU / 6 GB it took 404.5 s warm. The exported-files report (`laptop_report.py`) was measured at 1x only (9.1 s warm, 350 MiB).
- **Not measured, no claim made:** the full Spark rebuild at 3x, and the whole curation in Pandas.
- **Where the answer flips [Inference]:** Pandas deduplication inside 2 GiB at about 123M events (about 1.2 times today), a step the export route takes off the laptop; the 6 GiB container at about 615M events (about 5.7 times today).
- **Next requirements:** Adwoa needs the lift columns on her laptop (export the promotion table or recompute the baseline there); the exported copy goes stale after every rebuild or correction and is regenerated and recopied, with the manifest's snapshot ids showing a stale copy; a future consumer, including Lab 05B requirements, may need more than the reporting workload.
- An instructor can repeat the measurements from the recorded resources, data sizes and procedures. Single-run cells and unavailable metrics are labelled. The decision does not claim that unequal-resource runs show an engine-only performance advantage.

## Appendix: evidence

### Prediction (written before any run) and result

(a) Lean Pandas at 1x peaks at 1.9 to 2.0 GiB; (b) with dedupe at 3x it hits the 2 GiB limit first; (c) Spark at 3x misses 20 minutes first; (d) the decision favours Spark.

**Result:**

- (a) Closer to right than the first report benchmark suggested. The report itself peaks at 277 MiB, but full-history deduplication peaks at 1,827 MiB (1.78 GiB): it fits, with 221 MiB to spare.
- (b) Right about the constraint. A single pass at 3x peaks at 3,709 MiB when given 6 GB, so it cannot fit in 2 GiB (the run at 2 GB itself was not done). At 2 GB, three hash-partitioned passes complete at 3x using 1,916 MiB, at a cost in time.
- (c) Not measured as a rebuild. The full Spark rebuild at 3x was not run, so this prediction is unverified and no claim is made. Only parts were measured at 3x: global deduplication (404.5 s warm median, 4 CPU / 6 GB) and the old-logic report (76.1 s); neither is the rebuild.
- (d) Wrong for the report. I expected Spark to be justified for reporting. Pandas reproduces the curated report on Adwoa's limits. The evidence supports using Pandas for reporting and keeping Spark and Iceberg for curation.

### Measurements

Full table: `work/bench/out/adr001_table.md`; 168 runs in `promo_runs.csv`; export and laptop runs in `work/bench/out/improvement2/`.

Targets: full rebuild under 20 minutes; one-month reprocess under 3 minutes [Brief fact].

Report runtime target: not specified [Open question].

Cold run, three warm runs, warm median where available. CPU 100% is one core. Single-run cells are labelled.

| Case | Engine | Resources | Data | Cold / single run | Warm median | CPU | Peak memory |
|---|---|---|---|---|---|---|---|
| Report, raw files, old logic, no dedupe, 1x | Pandas | 2/2 | 107.9M events / 5.31M lines | 20.6 s | 14.2 s | 115% | 277 MiB |
| Same | Spark | 4/6 | Same | 39.8 s | 38.6 s | 341% | 2,229 MiB |
| Same, 3x, synthetic and salted | Pandas | 2/2 | 323.8M events / 15.9M lines | 47.8 s | 42.4 s | 118% | 434 MiB |
| Same | Spark | 4/6 | Same | 76.8 s | 76.1 s | 365% | 3,084 MiB |
| Report, raw files, Adwoa's current script | Pandas | 2/2 | 107.9M events, 2,157 MB | Killed, exit 137, after 22.7 s (single run) | Not measured | 150% | 2,033 MiB |
| Report on curated data, listed files, 1x | Pandas | 2/2 | 1,577 MB | 18.3 s | 15.5 s | 130% | 611 MiB |
| Report on exported files, `laptop_report.py` | Pandas | 2/2 | 107,493,310 events, 5,089,479 lines, 1,577 MB | 11.6 s | 9.1 s | 122% cold, 131% warm | 350 MiB cold, 345 MiB warm |
| Export of the curated files | Spark | 4/6 | Same | 16.5 s (first run); 13.2 s (second run, nothing rewritten) | Not measured | 229% | 861 MiB |
| Global event dedupe, 1x, one pass | Pandas | 2/2 | 107.9M events | 80 s, single run | Not measured | Not recorded | 1,827 MiB |
| Global event dedupe, 3x, three passes | Pandas | 2/2 | 323.8M events (322.5M distinct) | 528 s, single run | Not measured | Not recorded | 1,916 MiB |
| Global event dedupe, 1x, one pass | Pandas | 4/6 | 107.9M events (107.5M distinct) | 89.2 s | 79.8 s | 107% | 1,916 MiB |
| Global event dedupe, 3x, one pass | Pandas | 4/6 | 323.8M events (322.5M distinct) | 252.3 s | 237.1 s | 107% | 3,709 MiB |
| Global event dedupe, 1x | Spark | 4/6 | 107.9M events (107.5M distinct) | 152.5 s | 158.1 s | 376% | 4,855 MiB |
| Global event dedupe, 3x | Spark | 4/6 | 323.8M events (322.5M distinct) | 419.0 s | 404.5 s | 387% | 4,879 MiB |
| Full rebuild including promo refresh | Spark | 4/6 | 113,235,569 raw rows, 2.16 GB in 9,257 files | 1,046.7 s | 1,018.4 s | 370 to 378% | 6,044 to 6,124 MiB |
| One-month reprocess including promo refresh (2025-11) | Spark | 4/6 | One month, 5,112,169 rows in | 136.1 s | 137.3 s | 342 to 350% | 4,809 to 5,250 MiB |

The two Spark pipeline rows above are from the Stage 6 clean run of 16 December 2026 (one cold and three warm runs each, all exit 0; `work/bench/out/stage6/summary.md`). Both processing targets are met in every run: the slowest full rebuild took 1,157.6 s against 1,200 s, and the slowest month run 147.1 s against 180 s. The full rebuild plus a separate reconcile (321.2 s cold) adds up to 22.3 minutes, which is over 20 minutes; the definition of full rebuild excludes reconcile (`runtime_report.md`, Sections 1 and 2). Peak memory is the container figure from `docker stats`, which includes page cache; headroom against 6,144 MiB was 20 to 100 MiB for the rebuild (`runtime_report.md`, Section 4). The full rebuild was about 26% slower than the 15 December rebuild, which had no promo refresh; the cause is not established (`runtime_report.md`, Section 2).

The dedupe rows only count distinct event IDs (Pandas compares 64-bit hashes, Spark the full IDs); neither wrote a deduplicated table. At 1x Spark shuffled 804 MB and spilled about 1.1 GB to disk; at 3x (standalone session, cold plus three warm) it shuffled 2.4 GB and spilled 3.5 to 3.7 GB. The 4/6 Pandas runs include about 100 MiB of idle Jupyter.

The two curated-data report rows are different scripts. The 15.5 s row is the earlier test script, which deduplicated the events again. `laptop_report.py` does not, because the curated tables hold each event and order line once. Its cold figure comes from one run; the warm median is of three runs (8.8, 9.1, 9.2 s).

The old-logic rows run without deduplication. A variant that deduplicated only inside promotion windows removed zero events and changed only orders (180,607 to 180,135); it is not the cost of deduplicating the history and is not reported as such.

### Raw-file report versus curated promotion report

74 promotions [Observed].

| Metric | Raw files | Curated |
|---|---:|---:|
| Views | 1,924,257 | 5,548,101 |
| Cart additions | 264,640 | 761,842 |
| Purchases | 372,519 | 372,519 |
| Orders | 180,607 | 201,990 |
| Revenue GHS | 450,929,603 | 462,415,402 |
| Revenue excluding bulk buyer GHS | Not produced | 300,452,082 |

The old script ignores the new `view` and `add_to_cart` event names, so views and cart additions are about 2.9 times too low.

Revenue looks close (2.5% apart) only because errors offset [Observed, read_tests6 X5; rows I02, I03 and I06 of work/diagnosis/out/issues_register.csv]. Starting from the raw figure: removing re-exported orders lowers revenue by 40,721,447.91 GHS, applying the app-clock fix raises it by 52,544,285.97, and applying Finance corrections lowers it by 337,039.56. These three add up exactly to the 11,485,798.50 GHS gap between 450,929,603.28 and 462,415,401.78.

### Flip point

Memory, global event deduplication, one pass, Pandas. Peak memory at 4/6 is 1,916 MiB at 107.5M distinct events and 3,709 MiB at 322.5M: about 8.3 MiB per million events on top of about 1,020 MiB fixed [Inference, two points].

- **2 GiB (Adwoa's laptop):** flip at about 123M events, about 1.2 times today [Inference]. The 2/2 run at 1x (1,827 MiB) is consistent with it. Hash-partitioned passes extend the range at a cost in time: 80 s at 1x (one pass) against 528 s at 3x (three passes), both single runs, with headroom of 221 and 132 MiB. This flip point applies to deduplicating inside Pandas. The exported route removes that step from the laptop, because Spark has already deduplicated: the laptop report peaked at 350 MiB, so the laptop path itself has no measured flip point.
- **6 GiB (the Spark container):** flip at about 615M events, about 5.7 times today [Inference]: 1.9 times beyond the largest size measured. Spark's memory stayed near 4.9 GiB from 1x to 3x (it spilled to disk), so Spark could start to win on memory beyond this point if that flatness holds. It was measured only to 3x.
- Up to 3x, Pandas was faster than Spark and used less memory at equal resources. Nothing measured favours Spark on performance. Spark's time grew by about 123 s per extra 1x of data, against about 79 s for Pandas (158.1 to 404.5 s and 79.8 to 237.1 s, 1x to 3x), so no time crossover toward Spark appears [Inference, two points].

No scalability flip point is claimed for the curated-data report beyond its measured sizes. No report-time flip point can be set until a report runtime target is agreed.

The earlier estimate of 1.6 billion events is withdrawn: it came from the promotion-window deduplication on raw files and extrapolated about five times beyond the measured data.

### Handing the curated files to Adwoa: tests

- Cost: Adwoa needs a consistent curated dataset. The current snapshots of `curated.events` (163 data files) and `curated.order_lines` (54) have no delete files, so plain Parquet reads work, but only for the files the current snapshot lists: the table folders also hold 797 and 206 Parquet files outside it, and reading a whole folder gives wrong totals.

  Tested [Observed]: reading only the files the current snapshot lists (1,577 MB, 107,493,310 event rows) reproduces `curated.promo_report` with 0 of 1,036 values different, in 15.1 s warm median (16.8 s cold) at 616 MiB, at 2 CPU / 2 GB. Reading the whole folder (631,825,692 event rows) is wrong: 35,662,049 views instead of 5,548,101 and 2,901,714,418 GHS revenue instead of 462,415,402, with 888 values different. Adding dedupe hides the difference today, because the old copies still hold the same report values, but after a correction changes a line it could keep the old value, so it is not a safe fix.

  **How Adwoa gets the files (decided):** a handover copy of an export folder, not a mount of the warehouse. `work/jobs/export_curated.py` copies exactly the data files the current snapshots list (163 events, 54 order lines, 1 promotions, 1 products: 219 files, 1,577,238,236 bytes) into a new folder and writes a manifest with the snapshot ids, file list, sizes, sha256 per file and row counts. It stops with exit 4 if a snapshot has delete files, exits 5 if an existing export folder does not match its manifest, and is safe to run twice. Adwoa runs `python laptop_report.py --export <export folder> --out promo_report_laptop.csv` with Python, pandas and pyarrow, no Spark. The supplied Pandas service has no mount of the warehouse, so a mount is not available without a change [Open question, not pursued].

  Tested [Observed]:
  - The delete-file guard was run against a scratch Iceberg table with a real delete file and stopped with exit 4. Plain Parquet would have returned 10 rows instead of 9. The scratch table and its namespace were dropped, and no other table or file changed. No live table has delete files; the `order_lines` folder still holds an old delete file of 1,884 rows from an earlier snapshot.
  - Export: 16.5 s, 229% CPU, 861 MiB peak (4 CPU / 6 GB). A second export took 13.2 s, rewrote no file and gave the same manifest hash (`c1184973c4d47850814665924a9c69badc380fbd415e72edf750afb65370584d`). Neither export added a row to the run ledger.
  - After the Stage 6 rebuild the live snapshots are 1258444642405507365 (`curated.events`) and 500813223619876342 (`curated.order_lines`). The export in `work/exports/` was made before that rebuild and was not regenerated, so its manifest still records the earlier snapshot ids. That is the stale-copy case under Costs, and the manifest's snapshot ids are how it is detected. The manifest hash and the report timings above are for that earlier export [Observed].
  - The export's row counts equal `count(*)` of the curated tables at the manifest snapshots: 107,493,310 events and 5,089,479 order lines, with 0 difference. The 1,884 rows between 112,582,789 and reconcile's 112,584,673 are `curated.corrections_applied`, which reconcile counts and the export leaves out.
  - `export_curated.py` exit 5 was tested on throwaway folders for an extra file, a missing file, a changed manifest, a missing manifest and a damaged data file (one byte changed, truncated, unreadable). All exit 5 with one message line and no traceback, and an unchanged rerun exits 0. The real export folder was unchanged afterwards.
  - Report on the exported files at 2 CPU / 2 GB: 9.1 s warm median, 350 MiB, 0 of 1,036 values different from `curated.promo_report`.

  Not tested: the report on a real laptop, and the transfer time of the 1.58 GB copy (no bandwidth figure exists). A source file in the lake that cannot be opened still fails with exit 1 and a traceback; it fails closed.

  Limits of the laptop report: `laptop_report.py` checks file sizes and row counts against the manifest, not sha256; a damaged file with unchanged size and row count would not be caught. It writes 17 of the 67 report columns (promotion id, 14 metrics and two view-to-buy columns). Baseline, lift, gift value, suspected missing discounts, promotion names and dates, coverage flags and snapshot ids come from the main pipeline. The export includes the promotions and products tables, so names and dates can be joined on `promo_id` [Inference, not tested].

### Caveats on the measurements

The 3x dataset is synthetic: the file list is repeated and `event_id` is salted per copy. Repeated reads may be served from cache, so it does not reproduce independently generated future data.

The resent events fall outside every promotion window. Global event deduplication therefore changes no current promotion result but is needed for curated-table integrity and for any future promotion that overlaps a resend.

### Conditions at acceptance


- The Stage 6 clean rebuild and one-month timings: done (the two Spark pipeline rows above).
- A run of `laptop_report.py` on Adwoa's own laptop: not done. It was tested only at the laptop's limits (2 CPU / 2 GB), and `runtime_report.md` (Section 5) says so. If she runs it before submission, record the result here.
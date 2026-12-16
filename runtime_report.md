# Runtime report (Lab 05A)

Lab 05A only. Facts are marked [Observed], [Inference], [Brief fact] or [Open question]. Table figures are [Observed] unless marked, from `work/bench/out/stage6/summary.md` and `work/bench/out/runs.csv`.

## 1. Setup and method: what is measured

- **Spark:** 4.1.2 in the supplied compose file; the module and brief specify 4.1.3. The difference is recorded rather than hidden [Observed]. The measurements apply to the supplied 4.1.2 environment. Performance and behavioural equivalence with 4.1.3 have not been tested.
- **Iceberg:** 1.11.0, Hadoop catalog `lake`. The Iceberg 1.11.0 release notes list support for Spark 4.1.
- **Resources:** Spark container 4 CPU / 6 GB (6,144 MiB). Pandas laptop configuration 2 CPU / 2 GB, no swap. Limits remain unchanged from the supplied files [Observed].
- **Targets:** Full rebuild under 20 minutes; one-month reprocess under three minutes [Brief fact]. Report runtime target is not specified [Open question].
- **Definition of full rebuild:** Raw data to curated and quarantine tables, followed by promotion-table refresh. This definition was fixed on 15 December 2026, before any Stage 6 figure existed. `reconcile.py` is a separate verification run and is reported separately; Section 2 also gives the sum of both.
- **Cold and warm:** Each run is a new Spark process (`measure.py`, unchanged for Stage 6). For a cold run, the raw and lake files are first evicted from the operating-system page cache (`drop_cache.py` calls `posix_fadvise` with `POSIX_FADV_DONTNEED` on each file; this is a request to the operating system and the script does not confirm that the files left the cache). Warm runs follow straight after. The full rebuild and the one-month run each have one cold run and three warm runs, and the median of the three warm runs is reported. The container is not restarted, so only the operating-system file cache can carry over between runs. Reconcile, the promo check and the reprocess-twice proof in Stage 6 were single runs. The ingest runs were cold only.
- **What was timed:** the wall-clock seconds recorded by `measure.py` for one run, which is one new Spark process (`summary.md` lists start, end and seconds for every run). How to reproduce: follow the run order in `docs/final_rebuild_order.md`, one cold run then three warm runs, and compare with `work/bench/out/stage6/summary.md`.
- **Data size:** 107,923,388 clickstream rows, 5,310,290 order lines and 1,891 raw corrections, totalling 113,235,569 raw rows, plus 74 promotions and 1,200 products; 9,257 raw files, 2,156,991,958 bytes [Observed].
- **Row counts in the run records:** The ledger and `summary.md` show rows in 113,236,843, rows out 112,582,789 and quarantined 650,889 for the full rebuild. They reconcile with the raw and curated counts: rows in = 113,235,569 raw rows + 1,274 reference rows (74 promotions, 1,200 products); rows out = curated events and order lines only (107,493,310 + 5,089,479); quarantined excludes the 7 corrections removed (2 repeat corrections, 5 with no order line). The 1,884 corrections applied bring the curated total to 112,584,673. The match is exact [Inference from the arithmetic].

### Documentation references

Version-pinned to the versions in use:

- Apache Spark 4.1.2 documentation: https://spark.apache.org/docs/4.1.2/
- Apache Iceberg 1.11.0 release announcement: https://iceberg.apache.org/blog/apache-iceberg-1.11.0-release/
- Apache Iceberg 1.11.0 Javadoc: https://iceberg.apache.org/javadoc/1.11.0/

## 2. Results

Every measurement identifies its workload, data size and resource configuration. Unavailable measurements and single-run results are explicitly distinguished from warm medians.

### Stage 6 clean run, 16 December 2026

Run between 09:52 and 11:23 UTC, in the order below.

| Job | Resources | Data | Cold | Warm median | CPU | Peak memory (headroom to 6,144 MiB) | Source |
|---|---|---|---|---|---|---|---|
| Full rebuild with promo refresh | 4 CPU / 6 GB | 113,235,569 raw rows, 2.16 GB in 9,257 files | 1,046.7 s (17.4 min) | 1,018.4 s (17.0 min) | 370–378% | 6,044–6,124 MiB (5.90–5.98 GiB); headroom 20–100 MiB | One cold and three warm runs; all exit 0 |
| One month (2025-11) with promo refresh | 4 CPU / 6 GB | 5,112,169 rows in, 4,891,358 out, 220,811 quarantined | 136.1 s | 137.3 s (2.3 min) | 342–350% | 4,809–5,250 MiB (4.70–5.13 GiB); headroom 894–1,335 MiB | One cold and three warm runs; all exit 0 |
| Reconcile | 4 CPU / 6 GB | 113,235,569 raw rows | 321.2 s | Not measured in Stage 6 | 355% | 5,923 MiB (5.78 GiB); headroom 221 MiB | Single cold run; 0 unexplained rows |
| Promo check (`promo_table.py --check`) | 4 CPU / 6 GB | Curated tables | Not applicable | 16.8 s | 182% | 871 MiB; headroom 5,273 MiB | Single warm run; CURRENT, exit 0 |
| Reprocess 2025-11 twice | 4 CPU / 6 GB | One month, two reprocess runs and comparisons | Not applicable | 248.4 s for the whole proof | 343% | 5,640 MiB; headroom 504 MiB | Single warm run; PASS |

Every run is listed in `work/bench/out/stage6/summary.md` with start and end times, spill, shuffle, bytes read and written and the ledger `run_id`. The full rebuild runs were 1,046.7 s (cold), 1,157.6 s, 953.2 s and 1,018.4 s (warm 1 to 3); the one-month runs were 136.1 s (cold), 147.1 s, 137.3 s and 132.6 s. No run was killed.

Full rebuild task metrics were the same in all four runs: shuffle 3.090 GB, spill 0.142–0.152 GB, read 1.659 GB, written 3.511 GB. The reconcile run spilled 1.787 GB and wrote 3.537 GB of shuffle data.

### Earlier measurements

| Job | Resources | Data | Cold | Warm median | CPU | Peak memory | Source |
|---|---|---|---|---|---|---|---|
| Full rebuild, before promo refresh | 4 CPU / 6 GB | Full history | 836.7 s | 809.7 s | 372–374% | 5.85–5.99 GiB | 15 December rebuild, one cold and three warm runs (836.7, 809.7, 807.3, 840.6 s); see the note on the `other_spark` flag below |
| One month 2025-11, before promo refresh | 4 CPU / 6 GB | One month | 77.2 s | 77.9 s | Not recorded here | 3.72–4.60 GiB | Stage 3 |
| Promo table | 4 CPU / 6 GB | Curated tables | 79.9 s | 70.4 s | Not recorded here | Not recorded here | Stage 3 |
| Reconcile | 4 CPU / 6 GB | 113,235,569 raw rows | 279.6 s | 278.3 s | 355–357% | 5.70–5.77 GiB | 16 December, earlier in the day; one cold and three warm runs; no concurrent workloads |
| Export to Parquet | 4 CPU / 6 GB | 1,577 MB, 219 files | 16.5 s | Not measured | 229% | 861 MiB | Single run; unchanged rerun 13.2 s |
| Laptop report | 2 CPU / 2 GB | 1,577 MB | 11.6 s | 9.1 s | 122–131% | 350 MiB | One cold and three warm runs |

The reconciliation job in that earlier measurement spilled 1.787 GB to disk and wrote approximately 3.538–3.539 GB of shuffle data.

The rejected reconciliation optimisation reached 5.82 GiB peak memory. That figure belongs to the rejected implementation, not the retained baseline.

The `other_spark` flag in `measure.py` counts how often the text `org.apache.spark.deploy.SparkSubmit` appears in `docker top` samples taken about every 2 seconds. It counts text, not applications, and the short-lived launcher that starts spark-submit can match [Inference]. The flag was set on the 15 December warm 1 run (809.7 s) and on Stage 6 warm 3 (1,018.4 s), the median run of each group. The Spark event logs for Stage 6 warm 3 show one application (`spark_apps.txt`). The other two 15 December warm runs (807.3 s and 840.6 s) bracket the flagged run, so the comparison below does not depend on it.

### Target assessment

**Full rebuild, 20 minutes (1,200 s), under the definition in Section 1.** Met in every run. The warm median is 1,018.4 s (17.0 min), 181.6 s under the target. The cold run is 1,046.7 s (17.4 min). The slowest run is warm 1 at 1,157.6 s (19.3 min), 42.4 s under the target.

**Full rebuild plus reconcile.** If a reader counts reconcile as part of the rebuild, the target is not met. Reconcile was measured as a separate run. The sum is 1,018.4 s + 321.2 s = 1,339.6 s (22.3 min) using the Stage 6 reconcile run, or 1,018.4 s + 278.3 s = 1,296.7 s (21.6 min) using the earlier warm reconcile median. Both are sums of two separate runs, not one measured run [Inference]. The definition was fixed before any Stage 6 figure existed; the sums are given so the reader can decide.

**One month, 3 minutes (180 s), including the promo refresh.** Met in every run. The warm median is 137.3 s (2.3 min), 42.7 s under the target. The slowest run is warm 1 at 147.1 s, 32.9 s under the target.

### Before / after: the 15 December rebuild against Stage 6

The Stage 6 full rebuild is slower than the 15 December rebuild, which did not include the promo refresh. Median run against median run, wall seconds and Spark task CPU seconds (task CPU seconds are summed from the saved Spark event logs; driver, garbage-collection and compiler threads are not included):

| Step | Wall, 15 Dec | Wall, Stage 6 | Change | Task CPU s, 15 Dec | Task CPU s, Stage 6 |
|---|---:|---:|---:|---:|---:|
| Reference | 7.3 | 7.7 | +0.4 | 2 | 2 |
| Orders | 33.8 | 41.4 | +7.6 | 76 | 90 |
| Events | 304.9 | 359.2 | +54.3 | 973 | 1,165 |
| Curate | 448.9 | 540.8 | +91.9 | 1,461 | 1,747 |
| Promo | not in job | 50.1 | +50.1 | not in job | 116 |
| Overhead | 14.8 | 19.2 | +4.4 | not measured | not measured |
| Total | 809.7 | 1,018.4 | +208.7 | 2,512 | 3,120 |

- The total rose by 208.7 s (+25.8%). The promo step, added to `rebuild.py` after the 15 December runs (commit `95d0120`), accounts for 50.1 s. The other 158.6 s (+19.6%) is spread across the steps that existed before.
- Average container CPU was the same (370–378% against 372–374%), and Spark task CPU seconds rose by about the same proportion as wall time (2,512 s to 3,004 s without the promo step, +19.6%). The extra time is extra CPU work for the same rows, not waiting [Inference].
- The rise is not limited to changed code. `ingest_orders` has had no code change since 15 December and is 22% slower in wall time and 18% higher in task CPU seconds. The reconcile job was reverted to its original file (identical hash) and its cold run went from 279.6 s earlier on 16 December to 321.2 s in Stage 6 (+14.9%). Commit `0d8c032` (curate partition check and the `correction_reason` column) is a plausible contributor to the curate step, but its effect was not measured and it does not explain orders or reconcile [Inference].
- The cause of the common slowdown is not established [Open question]. Candidates are host load or CPU speed differing between the sessions and memory pressure near the 6 GiB limit. None was tested.
- The 204.4 s spread between the fastest (953.2 s) and slowest (1,157.6 s) warm run sits almost entirely in curate (489.7 s against 686.0 s, a 196.3 s difference). Curate task CPU seconds were 1,597 s in the fastest run and 2,157 s in the slowest, at the same average CPU. The slow run did more CPU work for the same rows. The cause is not established [Open question].
- Local git activity: HEAD moved only during the cold rebuild (a commit at 09:52:20, a checkout, a pull and a checkout at 09:56:41–09:56:48 that moved tracked files under `work/`, and a commit at 09:59:48). Job, test and benchmark code was identical before and after the runs (`git diff` of `work/jobs`, `work/tests`, `work/bench/measure.py`, `work/laptop_report.py` and `work/tools` is empty). The cold run (1,046.7 s) lies inside the warm range (953.2–1,157.6 s), so no effect is visible, but an effect cannot be excluded [Inference]. There was no HEAD movement during warm 1 to 3, the month runs, reconcile or the reprocess proof. Pushes, fetches and other load on the host are not recorded.

### Promo and reprocess checks

- **Reprocess 2025-11 twice (`--against-existing`):** PASS. The content hashes of run 1 and run 2 are identical and also identical to the state before the first run. The promo report removed as many rows as it added, and the month equals the same month from the earlier build. `promo_is_current` after run 2 is CURRENT, built from the live snapshots (1258444642405507365, 500813223619876342 at that time).
- **`promo_report.csv`:** 74 rows and 67 columns before and after. Only `events_snapshot_id` and `order_lines_snapshot_id` differ in value, on all 74 rows, because a rebuild creates new snapshots. The content hash matches the 15 December hash in `work/out/promo_checks.txt`. Line endings differ in the working copy (the CSV writer ends lines with CRLF); Git stores LF.
- **`reconciliation.csv`:** same content, line endings only.
- **`reprocess_proof_2025-11.txt`:** the `curated.order_lines` content hash for the month differs from the committed proof, with the same row count (220,811). The other five tables are unchanged. The committed proof was made before the `correction_reason` column was added to `order_lines`, and the hash covers every column, so the new column would change it. That explanation was not proved [Inference].

## 3. Ingest change

[Observed, single cold runs, from `runs.csv`.]

| Measure | Before | After |
|---|---:|---:|
| Runtime | 442.5 s | 298.6 s |
| Peak memory | 5,903 MiB | 3,793 MiB |
| Shuffle | 9.08 GB | about 6 KB |
| Spill to disk | 7.55 GB | 0 |

The change reduced ingest runtime by 143.9 seconds, approximately 32.5%, and peak memory by approximately 35.7%.

**What changed:** before, `raw.events` was written partitioned by layout and source month with the table's distributed-by-partition setting, so Iceberg shuffled and sorted every row before writing. After, each folder month is its own read, so a task holds rows of one partition only, and the write uses `as_is=True` (`common.py`, lines 254–255), which turns off the redistribution and sort. The option removes the shuffle; the monthly reads make it safe. Commits `f48d221` (monthly reads) and `c6edc4d` (the `as_is` option).

**What is not separated:** not all of the gain comes from the shuffle. An intermediate run already had almost no shuffle at 385.8 s, and the drop to 298.6 s came after other changes in the same commits, including task sizing and replacing a slow regex. The logs do not separate their effects.

Because these are single cold runs, they are not presented as warm-median benchmarks.

## 4. Memory headroom and risks

- **What the memory figure is:** `mem_peak_mib` is the highest `docker stats` MemUsage sample for the whole container, taken about every 2 seconds. On cgroup v2 that is `memory.current` minus `inactive_file`. It includes active page cache and kernel memory as well as process (anonymous) memory. Anonymous memory was not recorded in these runs, so the headroom figures are against this mixed figure, not against process memory. A peak shorter than the sampling interval can be missed.
- **Full rebuild (Stage 6):** Peak memory was 6,044–6,124 MiB (5.90–5.98 GiB) of 6,144 MiB, so headroom was 20–100 MiB; the smallest was 20 MiB, on the cold run. No run was killed in any of the 11 Stage 6 runs. Because the figure includes reclaimable file cache, the 20 MiB is not the distance to an out-of-memory kill, and this report does not claim it is. It is a narrow margin on the measured metric.
- **One month (Stage 6):** Peak memory was 4,809, 4,937, 5,059 and 5,250 MiB in four identical runs, rising each time. Each run is a new process, so the job itself does not accumulate memory; the pattern fits file cache building up in the container [Inference, not tested].
- **Reconciliation:** The earlier warm runs peaked at 5.70–5.77 GiB (about 236 MiB headroom, calculated from the rounded figure). The Stage 6 cold run peaked at 5,923 MiB (5.78 GiB), leaving 221 MiB.
- **Rejected reconciliation optimisation:** Peak memory reached 5.82 GiB, leaving approximately 184 MiB of headroom. The change did not reduce the 1.787 GB disk spill and was reverted.
- **Laptop report:** Cold peak memory of 350 MiB leaves 1,698 MiB of headroom within the 2,048 MiB limit.

The narrow Spark memory margin remains an operational risk. A successful run demonstrates completion under the tested conditions, not immunity to memory pressure during future workloads.

No resource limit was raised. Spark remains at 4 CPU / 6 GB, and the laptop benchmark remains at 2 CPU / 2 GB with no swap. Any future increase must be recorded as a separate architectural decision and must not be silently introduced into the benchmark comparison.

## 5. Caveats: single-run labels and what is not claimed

- Single runs include the Stage 6 cold runs of each group, the Stage 6 reconcile, promo check and reprocess-twice proof, the Stage 4 baseline kills, the full-history raw-script kill after 22.7 seconds, the 2 CPU / 2 GB global deduplication runs at 1x and 3x, the ingest comparison and the export run.
- The ingest cases were cold only. Stage 6 has no warm median for reconcile.
- Synthetic 3x data repeats the file list and salts `event_id` for each copy. Repeated reads may benefit from caching.
- No full Spark pipeline rebuild at 3x was measured.
- The analyst-report benchmarks do not establish the runtime of the complete curation pipeline.
- The reconciliation optimisation produced identical results but no performance benefit and was reverted.
- Reconciliation runs added eight rows to the run ledger on 16 December before Stage 6. The Stage 6 runs are in the ledger under the `run_id` values in `summary.md`; the promo check is read-only and has no ledger row. Exports are recorded through their manifests rather than the ledger.
- The Stage 6 rebuild is about 26% slower than the 15 December rebuild; 50 s of that is the added promo step and the cause of the rest is not established (Section 2). Cold and warm runs overlapped with no concurrent workload that was recorded, apart from the git activity listed in Section 2.
- Spark task CPU seconds exclude driver, garbage-collection and compiler threads, so they do not add up to the container CPU.
- The laptop report was tested under simulated laptop resource limits, not on Adwoa's physical laptop.
- After Stage 6, the project's Python files were reformatted (`ruff format` 0.17.7) and unused imports and comments were removed from tests, probes and diagnosis scripts. In `work/jobs` only layout and comments changed, and the syntax trees were checked identical. The timings were not repeated.
- The laptop export in `work/exports/` was made from earlier snapshots than the live ones after Stage 6. Snapshot ids quoted in ADR-001 and `improvement.md` are the ids at the time of each measurement.

## 6. Spark versus single machine

See ADR-001.

**Answer:** Spark is not necessary for the measured analyst-report workload. Lean Pandas completes the raw-file report at current and triple volume, and the delivered curated export reproduces all 1,036 compared report values at current volume. Spark and Iceberg are retained for the required curation pipeline and operational recovery capabilities.

**Estimated flip points:** Approximately 123 million events at 2 GiB and 615 million events at 6 GiB for single-pass global deduplication in Pandas [Inference]. They come from a line through two measured points (1,916 MiB at 107.5 million distinct events and 3,709 MiB at 322.5 million, both at 4 CPU / 6 GB): about 8.3 MiB per million events on top of about 1,020 MiB fixed. They are extrapolations, not measured failure boundaries. Three-pass Pandas deduplication completes at 3x using 1,916 MiB in 528 seconds [Observed, single run].

**What would change the decision:** Evidence that the complete single-machine curation pipeline meets both processing targets with equivalent correctness and recovery guarantees, or that future workloads exceed the demonstrated single-machine reporting capability.

## 7. Timeline of the mid-lab change

A rehearsal was reported as taking place early on 15 December 2026.

As of 16 December 2026 the actual mid-lab request has not arrived [Open question]. No rehearsal is presented as completion of the actual requested change. If the request arrives before submission, this section records when it arrived, what was changed and the elapsed time.

## 8. Recovery drills

As of 16 December 2026 neither unannounced drill (a job stopped mid-write, and a schema change) has been triggered [Open question]. The recovery runbook (`runbooks/recovery.md`) was written before any drill; its revision table records the versions. After each drill, the blameless post-mortem goes in `postmortems/` within a day, and this section records the date, what was seen and how recovery went.
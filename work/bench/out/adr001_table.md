# ADR-001 measurement table

Lab 05A. Runs made 2026-12-15 and 2026-12-16, one at a time, with no other container and no other Spark job running. All values [Observed] unless marked.

- **Resources:** CPU / memory limit of the container, as supplied. 2/2 = `pandas` service, 4/6 = `spark` service.
- **Dedupe kind:** *none*; *promo-window-only* = event ids are compared only for rows inside a promotion window, which removed 0 events, plus latest export per order line; *global* = distinct `event_id` over the whole history. The promo-window-only rows are not the cost of deduplicating the history.
- **Cold:** raw and lake files evicted from the page cache first. **Warm median:** 3 runs straight after.
- **CPU:** mean over the case's runs, 100% = one core. **Peak memory:** highest process memory of any run, whole container, cached files excluded. The 4/6 figures include what idles in that container (Jupyter, roughly 100 MiB).
- **3x** is synthetic: the file list is read three times with ids salted per copy, so repeated reads may come from cache.

| # | Case | Engine | Resources | Dedupe kind | Data size | Cold | Warm median | CPU | Peak memory | n runs | Source |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | Report, raw files, old logic, 1x | Pandas | 2/2 | none | 107.9M events / 5.31M lines, 2,157 MB | 20.6 s | 14.2 s | 115% | 277 MiB | 4 | A |
| 2 | same | Pandas | 4/6 | none | same | 17.0 s | 13.7 s | 129% | 367 MiB | 4 | A |
| 3 | same | Spark | 4/6 | none | same | 39.8 s | 38.6 s | 341% | 2,229 MiB | 4 | A |
| 4 | same | Pandas | 2/2 | promo-window-only | same | 27.5 s | 20.3 s | 116% | 381 MiB | 4 | A |
| 5 | same | Pandas | 4/6 | promo-window-only | same | 25.2 s | 19.9 s | 132% | 522 MiB | 4 | A |
| 6 | same | Spark | 4/6 | promo-window-only | same | 53.3 s | 52.3 s | 354% | 2,660 MiB | 4 | A |
| 7 | Report, raw files, old logic, 3x | Pandas | 2/2 | none | 323.8M events / 15.9M lines, 2,157 MB read 3 times | 47.8 s | 42.4 s | 118% | 434 MiB | 4 | A |
| 8 | same | Pandas | 4/6 | none | same | 48.2 s | 45.8 s | 133% | 562 MiB | 4 | A |
| 9 | same | Spark | 4/6 | none | same | 76.8 s | 76.1 s | 365% | 3,084 MiB | 4 | A |
| 10 | same | Pandas | 2/2 | promo-window-only | same | 63.7 s | 59.6 s | 117% | 623 MiB | 4 | A |
| 11 | same | Pandas | 4/6 | promo-window-only | same | 63.9 s | 57.5 s | 133% | 796 MiB | 4 | A |
| 12 | same | Spark | 4/6 | promo-window-only | same | 105.5 s | 104.8 s | 373% | 3,668 MiB | 4 | A |
| 13 | Global event dedupe, 1x, one pass | Pandas | 2/2 | global | 107.9M events (`event_id` only), 2,059 MB of files | not run | 80 s (1 run) [a] | 107% (1 run) [a] | 1,827 MiB (1 run) [a] | 1 | B |
| 14 | same, one pass | Pandas | 4/6 | global | same | 89.2 s | 79.8 s | 107% | 1,916 MiB | 4 | C |
| 15 | same | Spark | 4/6 | global | same | 152.5 s | 158.1 s | 376% | 4,855 MiB | 4 | D |
| 16 | Global event dedupe, 3x, three passes | Pandas | 2/2 | global | 323.8M events (`event_id` only), 2,059 MB read 3 times | not run | 528.9 s (1 run) [b] | 108% (1 run) | 1,916 MiB (1 run) | 1 | B |
| 17 | same, **one pass** | Pandas | 4/6 | global | same | 252.3 s | 237.1 s | 107% | 3,709 MiB | 4 | C |
| 18 | same | Spark | 4/6 | global | same | 419.0 s | 404.5 s | 387% | 4,879 MiB | 4 | E |
| 19 | Report on curated data, counts and revenue, 1x | Pandas | 2/2 | promo-window-only, on data Spark had already deduplicated globally | 107.5M events / 5.09M lines, 1,577 MB | 18.3 s | 15.5 s | 130% | 611 MiB | 4 | B |

**Sources**

- A: `work/bench/out/promo_runs.csv` (Spark UI numbers: `promo_spark_evidence.txt`)
- B: `work/bench/probes/full.log`
- C: `work/bench/probes/pandas_distinct_4cpu_6gb.log`
- D: `work/bench/probes/spark_distinct_1x.log`
- E: `work/bench/probes/spark_distinct_3x.log`

**Notes**

- [a] 80 s is the count alone. CPU and peak memory cover the whole 1,243.5 s process, which also named the duplicated files. Page cache not cleared first.
- [b] Page cache not cleared first.
- Every global run gives the same counts in both engines: 107,493,893 distinct of 107,923,388 at 1x (429,495 removed); 322,481,679 distinct of 323,770,164 at 3x.
- Rows 13, 14, 16, 17: Pandas compares 64-bit hashes of the ids and reads with at most 2 threads, also at 4/6. Spark compares the ids themselves. Both only count distinct ids; neither writes a deduplicated table.
- Row 15 in the Spark UI: 804 MB shuffle write and about 1.1 GB spilled to disk per run.
- Row 18 in the Spark UI: 2.4 GB shuffle write and 3.5-3.7 GB spilled to disk per run. Each run had its own Spark session.
- Row 17: one pass fits at 3x in 6 GB. It needs 3,709 MiB, more than the 2,048 MiB of the 2/2 limit; one pass at 2/2 was not run at 3x [Inference: it would not fit].
- Row 19: all 1,036 compared values (74 promotions, 14 count and revenue columns) equal `curated.promo_report`. Baseline, lift, ratio, gift-value and suspect-discount columns were not computed.

## Raw-file report versus curated promotion report

Totals over 74 promotions [Observed]. Raw columns: rows 1 and 4 (`promo_results/`). Curated: `curated.promo_report`, saved in `work/bench/probes/out/promo_live.csv`.

| Metric | Raw files, no dedupe | Raw files, promo-window-only dedupe | Curated |
|---|---:|---:|---:|
| Views | 1,924,257 | 1,924,257 | 5,548,101 |
| Cart adds | 264,640 | 264,640 | 761,842 |
| Purchases | 372,519 | 372,519 | 372,519 |
| Orders | 180,607 | 180,135 | 201,990 |
| Revenue (GHS) | 450,929,603.28 | 410,208,155.37 | 462,415,401.78 |
| Revenue excluding bulk buyer (GHS) | not produced | not produced | 300,452,082.13 |

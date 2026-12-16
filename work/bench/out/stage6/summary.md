# Stage 6: final clean timing run, 2026-12-16

All figures [Observed] unless marked. Spark 4.1.2, Iceberg 1.11.0, container limit 4 CPU / 6 GiB (6,144 MiB), month layout, `work/bench/measure.py` unchanged. Each run is a new Spark process. Cold = raw and lake files evicted from the OS page cache (`posix_fadvise(DONTNEED)`) just before; warm = the runs straight after. Container not restarted.

Raw source: 9257 raw files, 2156991958 bytes (107,923,388 events, 5,310,290 order lines, 1,891 corrections, 74 promotions, 1,200 products).

## Medians against targets

| Group | Cold (single run) | Warm median of 3 | Slowest run | Target | Met |
|---|---|---|---|---|---|
| A full rebuild | 1,046.7 s | 1,018.4 s (17.0 min) | 1,157.6 s | 1,200 s | yes, all runs |
| B month 2025-11 | 136.1 s | 137.3 s (2.3 min) | 147.1 s | 180 s | yes, all runs |

## Every run

End = start plus wall seconds. CPU 100% = one core. GB = 10^9 bytes. Bytes read and written are Spark task metrics.

| Case | Kind | Start UTC | End UTC | Seconds | Exit | CPU avg | Peak MiB (GiB) | Headroom MiB | Shuffle GB | Spill GB | Read GB | Written GB | Rows in | Rows out | Quarantined | Ledger run_id |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| full_rebuild | cold, single run | 09:52:07 | 10:09:33 | 1,046.7 | 0 | 376% | 6,124 (5.98) | 20 | 3.090 | 0.142 | 1.659 | 3.511 | 113,236,843 | 112,582,789 | 650,889 | rebuild-20261216T095210Z-fef31e |
| full_rebuild | warm | 10:09:36 | 10:28:53 | 1,157.6 | 0 | 378% | 6,044 (5.90) | 100 | 3.090 | 0.142 | 1.659 | 3.511 | 113,236,843 | 112,582,789 | 650,889 | rebuild-20261216T100941Z-1de1bd |
| full_rebuild | warm | 10:28:55 | 10:44:48 | 953.2 | 0 | 370% | 6,121 (5.98) | 23 | 3.090 | 0.152 | 1.659 | 3.511 | 113,236,843 | 112,582,789 | 650,889 | rebuild-20261216T102859Z-87842c |
| full_rebuild | warm | 10:44:51 | 11:01:49 | 1,018.4 | 0 | 373% | 6,048 (5.91) | 96 | 3.090 | 0.142 | 1.659 | 3.511 | 113,236,843 | 112,582,789 | 650,889 | rebuild-20261216T104454Z-af2d34 |
| one_month_2025-11 | cold, single run | 11:02:49 | 11:05:05 | 136.1 | 0 | 347% | 4,809 (4.70) | 1,335 | 0.322 | 0.000 | 0.124 | 0.073 | 5,112,169 | 4,891,358 | 220,811 | reprocess_month-20261216T110252Z-50dfd8 |
| one_month_2025-11 | warm | 11:05:07 | 11:07:34 | 147.1 | 0 | 350% | 4,937 (4.82) | 1,207 | 0.293 | 0.000 | 0.124 | 0.073 | 5,112,169 | 4,891,358 | 220,811 | reprocess_month-20261216T110510Z-0d5777 |
| one_month_2025-11 | warm | 11:07:36 | 11:09:53 | 137.3 | 0 | 348% | 5,059 (4.94) | 1,085 | 0.322 | 0.000 | 0.124 | 0.073 | 5,112,169 | 4,891,358 | 220,811 | reprocess_month-20261216T110740Z-2c3bf1 |
| one_month_2025-11 | warm | 11:09:55 | 11:12:07 | 132.6 | 0 | 342% | 5,250 (5.13) | 894 | 0.322 | 0.000 | 0.124 | 0.073 | 5,112,169 | 4,891,358 | 220,811 | reprocess_month-20261216T110957Z-8a2701 |
| reconcile | cold, single run | 11:12:52 | 11:18:13 | 321.2 | 0 | 355% | 5,923 (5.78) | 221 | 3.537 | 1.787 | 0.032 | 0.000 | 113,235,569 | 11 | 0 | reconcile-20261216T111255Z-e89f89 |
| promo_check | warm, single run | 11:18:14 | 11:18:30 | 16.8 | 0 | 182% | 871 (0.85) | 5,273 | 0.000 | 0.000 | 0.000 | 0.000 | - | - | - | none (read-only) |
| reprocess_twice_2025-11 | warm, single run | 11:18:32 | 11:22:40 | 248.4 | 0 | 343% | 5,640 (5.51) | 504 | 0.615 | 0.000 | 0.249 | 0.146 | 5,112,169 | 4,891,358 | 220,811 | reprocess_month-20261216T111855Z-a26c58<br>reprocess_month-20261216T112102Z-d242bc |

Peak memory is sampled about every 2 s, so a shorter peak can be missed. `promo_check` ran straight after `reconcile`, and `reprocess_twice` straight after that, without a cache eviction.

## Full rebuild step times (seconds), Stage 6 against the Step 4 runs of 2026-12-15

| Run | CPU avg | Spill GB | Shuffle GB | Reference | Orders | Events | Curate | Promo | Overhead | Total |
|---|---|---|---|---|---|---|---|---|---|---|
| Step 4 cold | 373% | 0.142 | 2.967 | 7.3 | 36.9 | 318.4 | 459.6 | not in job | 14.5 | 836.7 |
| Step 4 warm 1 | 374% | 0.142 | 2.967 | 7.3 | 33.8 | 304.9 | 448.9 | not in job | 14.8 | 809.7 |
| Step 4 warm 2 | 372% | 0.142 | 2.967 | 7.5 | 35.6 | 293.5 | 455.4 | not in job | 15.3 | 807.3 |
| Step 4 warm 3 | 372% | 0.142 | 2.967 | 7.3 | 37.0 | 326.5 | 453.9 | not in job | 15.9 | 840.6 |
| Stage 6 cold | 376% | 0.142 | 3.090 | 10.0 | 50.3 | 395.7 | 511.7 | 58.9 | 20.1 | 1,046.7 |
| Stage 6 warm 1 | 378% | 0.142 | 3.090 | 7.8 | 40.9 | 346.1 | 686.0 | 55.6 | 21.2 | 1,157.6 |
| Stage 6 warm 2 | 370% | 0.152 | 3.090 | 8.8 | 48.6 | 337.4 | 489.7 | 45.8 | 22.9 | 953.2 |
| Stage 6 warm 3 | 373% | 0.142 | 3.090 | 7.7 | 41.4 | 359.2 | 540.8 | 50.1 | 19.2 | 1,018.4 |

Median run against median run (809.7 s to 1018.4 s):

| Step | Step 4 | Stage 6 | Extra |
|---|---|---|---|
| ingest_reference | 7.3 | 7.7 | +0.4 |
| ingest_orders | 33.8 | 41.4 | +7.6 |
| ingest_events | 304.9 | 359.2 | +54.3 |
| curate | 448.9 | 540.8 | +91.9 |
| promo_table | 0.0 | 50.1 | +50.1 |
| overhead | 14.8 | 19.2 | +4.4 |
| total | 809.7 | 1018.4 | +208.7 |

The promo step was added to `rebuild.py` after the Step 4 runs (`95d0120`). No code change was found that explains the slower ingest; cause [Open question].

## CPU-seconds per step

`measure.py` does not record these. They are summed from the saved Spark event logs (`Executor CPU Time` of every task, by the step running when the task started). Driver, JVM garbage-collection and compiler threads are not included. Container estimate = average CPU % x wall seconds, for everything in the container.

| Run | Reference | Orders | Events | Curate | Promo | All tasks | Container estimate |
|---|---|---|---|---|---|---|---|
| Step 4 rebuild cold | 2 | 81 | 1009 | 1496 | - | 2588 | 3121 |
| Step 4 rebuild warm 1 | 2 | 76 | 973 | 1461 | - | 2512 | 3028 |
| Step 4 rebuild warm 2 | 2 | 79 | 952 | 1486 | - | 2519 | 3003 |
| Step 4 rebuild warm 3 | 2 | 82 | 1034 | 1471 | - | 2590 | 3127 |
| Stage 6 rebuild cold | 3 | 115 | 1242 | 1650 | 143 | 3155 | 3936 |
| Stage 6 rebuild warm 1 | 2 | 90 | 1101 | 2157 | 131 | 3482 | 4376 |
| Stage 6 rebuild warm 2 | 2 | 108 | 1096 | 1597 | 114 | 2918 | 3527 |
| Stage 6 rebuild warm 3 | 2 | 90 | 1165 | 1747 | 116 | 3120 | 3799 |
| Stage 6 month 2025-11 cold | - | - | - | 135 | 115 | 251 | 472 |
| Stage 6 month 2025-11 warm 1 | - | - | - | 141 | 124 | 265 | 515 |
| Stage 6 month 2025-11 warm 2 | - | - | - | 141 | 116 | 257 | 478 |
| Stage 6 month 2025-11 warm 3 | - | - | - | 131 | 115 | 247 | 453 |

## What the memory figure is

`mem_peak_mib` is the highest `docker stats` MemUsage sample, about every 2 s, for the whole container. On cgroup v2 that is `memory.current` minus `inactive_file`. It therefore includes active page cache and kernel memory as well as process (anon) memory. Anon memory was NOT recorded in these runs, so the headroom figures are against this mixed figure, not against process memory.

## Checks

- Reconcile: 0 unexplained rows in all four groups, exit 0.
- `promo_table.py --check`: CURRENT, exit 0.
- Reprocess 2025-11 twice (`--against-existing`): RESULT PASS, content hashes identical, also identical to the state before the first of the two runs.
- `promo_report.csv`: NOT byte-identical to before. 74 rows and 67 columns in both; only `events_snapshot_id` and `order_lines_snapshot_id` differ in value, on all 74 rows. Line endings also differ (before LF, after CRLF).
- `reconciliation.csv`: NOT byte-identical; same content, line endings only (before LF, after CRLF).
- `reprocess_proof_2025-11.txt`: differs. The `curated.order_lines` content hash for the month is not the one in the earlier proof, and five lines about `promo_report` are new. Details in `before/` and `after/`.
- No out-of-memory kill; lock free; job, test and benchmark code hashes the same before and after; no failed ledger row in the rows shown.
- `other_spark=True` on the third warm rebuild: the Spark event logs show no second application (`spark_apps.txt`). Probably a sample taken while spark-submit was starting [Inference].
- HEAD was `d378edd` at the start and `411a4d4` from 09:59:48 UTC: commits and branch switches happened during the cold rebuild. `work/jobs` is the same in both.

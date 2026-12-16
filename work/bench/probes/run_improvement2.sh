# Improvement 2, before and after: the analyst's script on raw files, then export + laptop_report.py, both at 2 CPU / 2 GB without swap. Run from the repo root, nothing else running.
O=work/bench/out/improvement2; J=/home/jovyan/work; IO=$J/bench/out/improvement2; S=$J/bench/promo/sampler.py; X="docker compose exec -T -e PYTHONDONTWRITEBYTECODE=1 spark"
quiet(){ [ "$(docker ps -q | wc -l)" = 1 ] && [ "$(docker compose top spark | grep -c SparkSubmit)" = 0 ] || { echo NOT QUIET; exit 1; }; }
laptop(){ n=$1; shift; quiet; echo "## $n $(date -u +%FT%TZ)"; docker compose --profile baseline run --rm -T -e PYTHONDONTWRITEBYTECODE=1 --entrypoint python pandas $S --json $IO/$n.json -- python "$@" > $O/$n.log 2>&1; echo "exit $?"; grep -v Container $O/$n.log | tail -3; cat $O/$n.json; echo; }
evict(){ $X python -c "
import os
n=0
for d,_,fs in os.walk('$1'):
    for f in fs:
        h=os.open(os.path.join(d,f),os.O_RDONLY); os.fsync(h); os.posix_fadvise(h,0,0,os.POSIX_FADV_DONTNEED); os.close(h); n+=1
print('evicted',n,'files of $1')"; }
START=$(date '+%F %T'); docker compose --profile baseline run --rm -T --entrypoint cat pandas /sys/fs/cgroup/memory.max /sys/fs/cgroup/memory.swap.max /sys/fs/cgroup/cpu.max 2>/dev/null | tr '\n' ' '; echo "(laptop memory.max, swap.max, cpu.max)"
B="$J/bench/probes/baseline_counted.py /home/jovyan/baseline/analyst_promo_report.py --out /tmp/r.csv --data /home/jovyan/data"
echo "# BEFORE"; $X python $J/bench/drop_cache.py; laptop before_raw_history $B/history; laptop before_s0032 $B/s0032
echo "# AFTER"; quiet; $X spark-submit $J/jobs/export_curated.py --show 2>/dev/null | grep '^--snapshot' | tee $O/snapshot_ids.txt
ID=$(tr '\n' ' ' < $O/snapshot_ids.txt); id(){ grep "$1=" $O/snapshot_ids.txt | cut -d= -f2; }; D=exports/curated_e$(id curated.events)_o$(id curated.order_lines)
for k in export_1 export_2; do quiet; [ $k = export_1 ] && $X python $J/bench/drop_cache.py; echo "## $k $(date -u +%FT%TZ)"; $X python $S --json $IO/$k.json -- spark-submit $J/jobs/export_curated.py --out $J/$D $ID > $O/$k.log 2>&1; echo "exit $?"; grep -E '^ {3}curated|^\[' $O/$k.log; cat $O/$k.json; echo; sha256sum work/$D/manifest.json; [ $k = export_1 ] && find work/$D -type f -printf '%p %s %T@\n' | sort | sha256sum > $O/f1; done
find work/$D -type f -printf '%p %s %T@\n' | sort | sha256sum | cmp - $O/f1 && echo "second export: no file in the folder was rewritten"; rm $O/f1
cp work/$D/manifest.json $O/manifest.json; echo "files $(find work/$D -type f -name '*.parquet' | wc -l), parquet bytes $(find work/$D -name '*.parquet' -printf '%s\n' | paste -sd+ | bc)"
quiet; echo "## curated.promo_report through Spark, for the comparison"; $X bash -c "mkdir -p /tmp/cmp && spark-submit $J/bench/probes/export_file_list.py --out /tmp/cmp 2>&1 | grep -E '^\[(CURRENT|FAIL)'"; $X cat /tmp/cmp/promo_live.csv > $O/promo_report_curated.csv; $X rm -rf /tmp/cmp
evict $J/exports
for k in cold warm1 warm2 warm3; do laptop after_$k $J/laptop_report.py --export $J/$D --out $IO/report_$k.csv; python3 work/bench/probes/compare_laptop_report.py $O/report_$k.csv $O/promo_report_curated.csv; done
sha256sum $O/report_*.csv
echo "## real tables"; docker compose exec -T spark bash -c 'cd /home/jovyan/lake/warehouse; for n in curated raw quarantine ops; do echo "$n files=$(find $n -type f | wc -l) sha256=$(find $n -type f -printf "%p %s %T@\n" | sort | sha256sum | cut -d" " -f1)"; done' | cmp - $O/finger_before.txt && echo "unchanged since before the guard test"
echo "## sleep check since $START"; journalctl --since "$START" --no-pager 2>/dev/null | grep -i "time jump"; echo END

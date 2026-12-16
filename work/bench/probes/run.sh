cd /home/zabdieladdo/projects/kloudkart-history-05a; C=$1; DS=${2:-history}
P=/home/jovyan/work/bench/promo; E="-e PYTHONPATH=$P -e PYTHONDONTWRITEBYTECODE=1 -e KK_DATA=/home/jovyan/data/$DS"
pd(){ n=$1; shift; docker compose --profile baseline run --rm -T $E -v $C:/chk -v kloudkart-history-05a_kk-lake:/home/jovyan/lake:ro --entrypoint python pandas $P/sampler.py --json /chk/out/$n.json -- python "$@" 2>&1 | grep -vE "Container|DONE"; echo "   [$n] $(cat $C/out/$n.json)"; }
sp(){ docker compose exec -T $E spark python $P/sampler.py --json /tmp/chk/s.json -- spark-submit "$@" 2>&1 | grep -E "^\[|Error|error" ; echo "   $(docker compose exec -T spark cat /tmp/chk/s.json)"; }
cold(){ docker compose exec -T spark python /home/jovyan/work/bench/drop_cache.py; }
quiet(){ [ "$(docker ps -q | wc -l)" = 1 ] && [ "$(docker compose top spark | grep -c SparkSubmit)" = 0 ] || { echo NOT QUIET; exit 1; }; }
docker compose exec -T spark rm -rf /tmp/chk; docker compose exec -T spark mkdir -p /tmp/chk; tar -C $C --exclude=out -cf - . | docker compose exec -T spark tar -C /tmp/chk -xf -
quiet; echo "## 4 io"; for s in 6 12 24; do cold; pd io_${s}_cold /chk/probe.py io --size $s --out /tmp/x.csv; pd io_${s}_warm /chk/probe.py io --size $s --out /tmp/x.csv; done
echo "## 1 memory: plain but event_id also read"; for i in 1 2 3; do pd readid_$i /chk/probe.py readid --size full --out /tmp/x.csv; done
echo "## 1 distinct full"; pd distinct_full /chk/distinct.py --size full --who
echo "## 2 unsalted 3x must collapse to full"; pd unsalted /chk/probe.py unsalted --size 3x --dedupe --out /chk/out/unsalted.csv; cmp $C/out/unsalted.csv work/bench/out/promo_results/pandas_2cpu_2gb_full_dedupe.csv && echo SAME_AS_FULL_DEDUPE
echo "## 2 distinct 3x"; pd distinct_3x /chk/distinct.py --size 3x --parts 3
quiet; echo "## 1+2 spark distinct"; sp /tmp/chk/spark_distinct.py full 3x
quiet; echo "## 7 live files"; sp /tmp/chk/live_files.py; for f in live.json promo_live.csv; do docker compose exec -T spark cat /tmp/chk/$f > $C/out/$f; done
[ $DS = history ] && { cold; for k in cold warm1 warm2 warm3; do pd curated_$k /chk/curated.py; done; }
quiet; echo "## 6 spark 3 months plain"; [ $DS = history ] && { cold; for k in cold warm1 warm2 warm3; do echo $k; sp $P/spark_report.py --size 3 --out /tmp/chk/r.csv; done; }
docker compose exec -T spark rm -rf /tmp/chk; echo "## sleep check"; journalctl --since "$START" --no-pager 2>/dev/null | grep -i "time jump"; echo END

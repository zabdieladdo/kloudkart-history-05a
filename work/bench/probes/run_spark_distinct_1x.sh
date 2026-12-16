# Spark global distinct at 1x, 4 CPU / 6 GB: 1 cold (page cache evicted) + 3 warm. Run from the repo root; nothing else may be running.
P=/home/jovyan/work/bench; E="-e PYTHONPATH=$P/promo -e PYTHONDONTWRITEBYTECODE=1 -e KK_DATA=/home/jovyan/data/history"; X="docker compose exec -T"
quiet(){ [ "$(docker ps -q | wc -l)" = 1 ] && [ "$(docker compose top spark | grep -c SparkSubmit)" = 0 ] || { echo NOT QUIET; exit 1; }; }
busy(){ awk '/^cpu /{print ($2+$3+$4+$7+$8+$9)/100}' /proc/stat; }
START=$(date '+%F %T')
$X spark mkdir -p /tmp/chk; echo "limits: $(docker inspect -f 'cpus={{.HostConfig.NanoCpus}} mem={{.HostConfig.Memory}}' $(docker compose ps -q spark))"
quiet; echo "## live snapshot"; $X $E spark spark-submit $P/probes/snapshot_deletes.py 2>&1 | grep -E '^\[|Error'
for k in cold warm1 warm2 warm3; do quiet; [ $k = cold ] && $X spark python $P/drop_cache.py
  b=$(busy); t=$(date +%s.%N); echo "## $k $(date -u +%FT%TZ)"
  $X $E spark python $P/promo/sampler.py --json /tmp/chk/s.json -- spark-submit $P/probes/spark_distinct.py full 2>&1 | grep -E '^\[|Error|error'
  b2=$(busy); t2=$(date +%s.%N); $X spark cat /tmp/chk/s.json | tee work/bench/probes/out/spark_distinct_1x_$k.json; echo
  awk "BEGIN{printf \"whole-VM cpu pct during run: %.0f\n\",100*($b2-$b)/($t2-$t)}"; done
echo "## spark ui"; $X $E spark python $P/probes/spark_distinct_evidence.py 4
$X spark rm -rf /tmp/chk; echo "## sleep check since $START"; journalctl --since "$START" --no-pager 2>/dev/null | grep -i "time jump"; echo END

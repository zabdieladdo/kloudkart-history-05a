# Pandas global distinct in ONE pass, inside the spark container (4 CPU / 6 GB), no Spark job running: 1 cold + 3 warm per size. Run from the repo root.
P=/home/jovyan/work/bench; E="-e PYTHONPATH=$P/promo -e PYTHONDONTWRITEBYTECODE=1 -e KK_DATA=/home/jovyan/data/history"; X="docker compose exec -T"
quiet(){ [ "$(docker ps -q | wc -l)" = 1 ] && [ "$(docker compose top spark | grep -c SparkSubmit)" = 0 ] || { echo NOT QUIET; exit 1; }; }
busy(){ awk '/^cpu /{print ($2+$3+$4+$7+$8+$9)/100}' /proc/stat; }
START=$(date '+%F %T'); $X spark mkdir -p /tmp/chk
echo "limits: $(docker inspect -f 'cpus={{.HostConfig.NanoCpus}} mem={{.HostConfig.Memory}} swap={{.HostConfig.MemorySwap}}' $(docker compose ps -q spark))"
for s in 3x full; do for k in cold warm1 warm2 warm3; do quiet; [ $k = cold ] && $X spark python $P/drop_cache.py
  $X spark rm -f /tmp/chk/s.json; b=$(busy); t=$(date +%s.%N); echo "## $s $k $(date -u +%FT%TZ)"
  $X $E spark python $P/promo/sampler.py --json /tmp/chk/s.json -- python $P/probes/distinct.py --size $s --parts 1 2>&1 | tail -5
  b2=$(busy); t2=$(date +%s.%N); $X spark cat /tmp/chk/s.json | tee work/bench/probes/out/pandas_distinct_4cpu_6gb_${s}_$k.json; echo
  awk "BEGIN{printf \"whole-VM cpu pct during run: %.0f\n\",100*($b2-$b)/($t2-$t)}"; done; done
$X spark rm -rf /tmp/chk; echo "## sleep check since $START"; journalctl --since "$START" --no-pager 2>/dev/null | grep -i "time jump"; echo END

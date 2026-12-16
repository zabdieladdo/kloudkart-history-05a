# 1 cold + 3 warm runs of jobs/reconcile.py with the Stage 3 harness (measure.py). $1 = before | after. Run from the repo root with nothing else running.
O=work/bench/out; X="docker compose exec -T spark"
[ "$(docker ps -q | wc -l)" = 1 ] && [ "$(docker compose top spark | grep -c SparkSubmit)" = 0 ] && $X test ! -e /home/jovyan/lake/pipeline.lock || { echo NOT IDLE; exit 1; }
START=$(date '+%F %T'); sha256sum work/jobs/reconcile.py
python3 work/bench/measure.py --case reconcile_$1 --cold 1 --warm 3 -- jobs/reconcile.py || { echo FAILED; exit 1; }
for n in 3 2 1 0; do echo "## run $((4-n)) of 4"; $X python /home/jovyan/work/bench/stage_report.py --app reconcile --nth $n; done > $O/reconcile_$1_stages.txt
$X python /home/jovyan/work/bench/stage_report.py --app reconcile --plan > $O/reconcile_$1_plan.txt
echo "oom/limit events:"; $X cat /sys/fs/cgroup/memory.events; sha256sum work/out/reconciliation.csv
echo "sleep check since $START"; journalctl --since "$START" --no-pager 2>/dev/null | grep -i "time jump"; echo END

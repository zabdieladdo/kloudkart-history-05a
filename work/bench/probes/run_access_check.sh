# Adwoa's access method: export the live file list (Spark), then lean pandas on those files at 2 CPU / 2 GB. $1 = scratch directory on the host. Run from the repo root.
# kk-lake is added read-only to the pandas container; no limit is changed.
S=$1; mkdir -p $S; J=/home/jovyan/work/bench; E="-e PYTHONPATH=$J/promo -e PYTHONDONTWRITEBYTECODE=1 -e KK_DATA=/home/jovyan/data/history"; X="docker compose exec -T"
quiet(){ [ "$(docker ps -q | wc -l)" = 1 ] && [ "$(docker compose top spark | grep -c SparkSubmit)" = 0 ] || { echo NOT QUIET; exit 1; }; }
pd(){ n=$1; shift; quiet; echo "## $n $(date -u +%FT%TZ)"; docker compose --profile baseline run --rm -T $E -v $S:/chk -v kloudkart-history-05a_kk-lake:/home/jovyan/lake:ro --entrypoint python pandas $J/promo/sampler.py --json /chk/$n.json -- python $J/probes/curated_access.py --dir /chk "$@" 2>&1 | grep -v Container; cat $S/$n.json; echo; cp $S/$n.json work/bench/probes/out/; }
START=$(date '+%F %T'); quiet; echo "## file list"; $X spark mkdir -p /tmp/chk
$X $E spark spark-submit $J/probes/export_file_list.py --out /tmp/chk 2>&1 | grep -E '^\[|Error|error'; for f in live.json promo_live.csv; do $X spark cat /tmp/chk/$f > $S/$f; done; $X spark rm -rf /tmp/chk
$X spark python $J/drop_cache.py
for k in cold warm1 warm2 warm3; do pd access_$k; done
pd access_plain --plain
pd access_folder_plain --folder --plain
pd access_folder_dedupe --folder
echo "## sleep check since $START"; journalctl --since "$START" --no-pager 2>/dev/null | grep -i "time jump"; echo END

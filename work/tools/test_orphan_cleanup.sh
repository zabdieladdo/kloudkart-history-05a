#!/usr/bin/env bash
# Scratch-table test for work/tools/orphan_cleanup.py (container path /home/jovyan/work/tools/orphan_cleanup.py).
# Run from the repo root, with the stack up and no other job running:  bash work/tools/test_orphan_cleanup.sh
# It creates one scratch table in the lake.learning namespace, named with the time and this shell's PID so two runs cannot collide. The name is printed in the first line of output. The table is left in place as evidence.
# Exit status: 0 if every check passed, 1 otherwise.
set -u
PASS=0; FAIL=0
TS=$(date +%H%M%S)_$$
TBL=lake.learning.orphan_util_$TS
DATA=/home/jovyan/lake/warehouse/learning/orphan_util_$TS/data

TOOL=/home/jovyan/work/tools/orphan_cleanup.py
EV=/home/jovyan/work/incidents
HOSTEV=work/incidents
mkdir -p "$HOSTEV"

sql() { docker compose exec -T spark spark-sql -S -e "$1" 2>/dev/null | tr -d '\r'; }
OUT=""; RC=0
tool() { OUT=$(docker compose exec -T spark spark-submit "$TOOL" "$@" 2>&1); RC=$?; }
check() {
  if [ "$RC" -eq "$2" ] && [[ "$OUT" == *"$3"* ]]; then
    echo "PASS  $1"; PASS=$((PASS+1))
  else
    echo "FAIL  $1 (exit=$RC, wanted exit $2 and text '$3')"
    echo "$OUT" | grep -E "ORPHAN_CLEANUP|Error|Exception" | head -5
    FAIL=$((FAIL+1))
  fi
}
expect_eq() {
  if [ "$2" = "$3" ]; then echo "PASS  $1"; PASS=$((PASS+1)); else echo "FAIL  $1 (got '$2', wanted '$3')"; FAIL=$((FAIL+1)); fi
}
count_orphans() { docker compose exec -T spark bash -c "ls $DATA | grep -c orphan-test" | tr -d '\r'; }
count_parquet() { docker compose exec -T spark bash -c "ls $DATA/*.parquet | wc -l" | tr -d '\r'; }

echo "== setup: scratch table $TBL"
sql "CREATE TABLE $TBL (id BIGINT, payload STRING) USING iceberg; INSERT INTO $TBL VALUES (1,'baseline');" >/dev/null
SNAP=$(sql "SELECT snapshot_id FROM $TBL.refs WHERE name='main'" | tail -1)
[ -n "$SNAP" ] || { echo "FAIL: scratch table not created"; exit 1; }
echo "snapshot: $SNAP"
docker compose exec -T spark bash -c "cd $DATA && f=\$(ls *.parquet | head -1) && cp \"\$f\" orphan-test-1.parquet && cp \"\$f\" orphan-test-2.parquet"
# Not a wait for the copies (the cp above has finished): the cutoff must be later than the copied files' modification time, or they would not count as older than it.
sleep 3
CUTOFF=$(docker compose exec -T spark date -u +%FT%TZ | tr -d '\r')
echo "cutoff: $CUTOFF"

MAN=$EV/m_$TS.json
echo "== tests"
tool --mode discover --table "$TBL" --expected-snapshot "$SNAP" --cutoff-utc "$CUTOFF" --manifest "$MAN"
check "T1 discover finds 2 candidates, deletes nothing" 0 "Candidates: 2"
expect_eq "T1b both fake files still present" "$(count_orphans)" "2"

tool --mode remove --table "$TBL" --expected-snapshot "$SNAP" --cutoff-utc "$CUTOFF" --manifest "$MAN"
check "T2 refuses an unapproved manifest" 2 "not approved"

sed -i 's/"approved_by": null/"approved_by": "test"/' "$HOSTEV/m_$TS.json"

tool --mode remove --table "$TBL" --expected-snapshot 1 --cutoff-utc "$CUTOFF" --manifest "$MAN"
check "T3 refuses a wrong expected snapshot" 2 "!= expected"

tool --mode remove --table "$TBL" --expected-snapshot "$SNAP" --cutoff-utc 2099-01-01T00:00:00Z --manifest "$MAN"
check "T4 refuses a future cutoff" 2 "future"

python3 - "$HOSTEV/m_$TS.json" "$HOSTEV/short_$TS.json" "$HOSTEV/outside_$TS.json" <<'PY'
import json, sys
m = json.load(open(sys.argv[1]))
s = dict(m); s["candidates"] = m["candidates"][:1]
json.dump(s, open(sys.argv[2], "w"), indent=2)
o = dict(m)
o["candidates"] = m["candidates"] + [{"path": "/home/jovyan/lake/warehouse/learning/snap/data/x.parquet", "size": 1}]
json.dump(o, open(sys.argv[3], "w"), indent=2)
PY

tool --mode remove --table "$TBL" --expected-snapshot "$SNAP" --cutoff-utc "$CUTOFF" --manifest "$EV/short_$TS.json"
check "T5 refuses a manifest missing one candidate" 2 "differs"

tool --mode remove --table "$TBL" --expected-snapshot "$SNAP" --cutoff-utc "$CUTOFF" --manifest "$EV/outside_$TS.json"
check "T6 refuses a path outside the table location" 2 "outside the table location"

expect_eq "T6b refusals deleted nothing (2 fake files remain)" "$(count_orphans)" "2"

tool --mode remove --table "$TBL" --expected-snapshot "$SNAP" --cutoff-utc "$CUTOFF" --manifest "$MAN"
check "T7 approved removal succeeds" 0 "Files removed: 2"
expect_eq "T7b no orphan files remain" "$(count_orphans)" "0"
expect_eq "T7c only the baseline data file remains" "$(count_parquet)" "1"
expect_eq "T7d visible rows unchanged" "$(sql "SELECT COUNT(*) FROM $TBL" | tail -1)" "1"

tool --mode discover --table "$TBL" --expected-snapshot "$SNAP" --cutoff-utc "$CUTOFF" --manifest "$EV/m2_$TS.json"
check "T8 rediscovery finds 0 candidates" 0 "Candidates: 0"

echo "== result: $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
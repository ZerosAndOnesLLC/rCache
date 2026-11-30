#!/usr/bin/env bash
# Run every unit of the Redis test suite against rCache (one fresh server per
# unit) and write a tab-separated summary to $WORK/summary.tsv.
# Usage: REDIS_SRC=... [RCACHE_BIN=...] [WORK=dir] run-suite.sh
set -u
. "$(dirname "$0")/common.sh"
units=$(awk '/^set ::all_tests \{/{f=1;next} f&&/^\}/{exit} f{print $1}' "$REDIS_SRC/tests/test_helper.tcl")
printf "unit\tok\terr\texception\tignored\tskipped\tcrashed\tseconds\ttimeouts\n" > "$WORK/summary.tsv"
PORT=21200
for unit in $units; do
  PORT=$((PORT+1)); safe=${unit//\//_}
  "$RCACHE_BIN" --port $PORT --bind 127.0.0.1 > "$WORK/$safe.server.log" 2>&1 &
  SPID=$!
  for _ in $(seq 1 50); do (echo > /dev/tcp/127.0.0.1/$PORT) 2>/dev/null && break; sleep 0.1; done
  start=$(date +%s)
  (cd "$REDIS_SRC" && timeout 900 tclsh tests/test_helper.tcl --host 127.0.0.1 --port $PORT \
    --single "$unit" --tags "$DENY" --clients 1 --timeout 300 --dont-clean) 2>&1 | strip_ansi > "$WORK/$safe.log"
  dur=$(( $(date +%s) - start ))
  if kill -0 $SPID 2>/dev/null; then crashed=no; kill $SPID; wait $SPID 2>/dev/null; else crashed=YES; fi
  L=$WORK/$safe.log
  printf "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n" "$unit" "$(grep -c '^\[ok\]' $L)" "$(grep -c '^\[err\]' $L)" \
    "$(grep -c '^\[exception\]' $L)" "$(grep -c '^\[ignore\]' $L)" "$(grep -c '^\[skip\]' $L)" \
    "$crashed" "$dur" "$(grep -c '^\[TIMEOUT\]' $L)" | tee -a "$WORK/summary.tsv"
done
awk -F'\t' 'NR>1{ok+=$2;err+=$3;exc+=$4;t+=$9} END{printf "TOTAL ok=%d err=%d exception=%d timeouts=%d\n",ok,err,exc,t}' "$WORK/summary.tsv"

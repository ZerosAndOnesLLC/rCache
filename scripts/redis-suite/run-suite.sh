#!/usr/bin/env bash
# Run every unit of the Redis test suite against rCache (one fresh server per
# unit) and write a tab-separated summary to $WORK/summary.tsv.
# Usage: REDIS_SRC=... [RCACHE_BIN=...] [WORK=dir] run-suite.sh
set -u
. "$(dirname "$0")/common.sh"
units=$(awk '/^set ::all_tests \{/{f=1;next} f&&/^\}/{exit} f{print $1}' "$REDIS_SRC/tests/test_helper.tcl")
if [ -z "$units" ]; then
  # Valkey lists no units; it globs these directories (cluster units are
  # skipped: rCache has no cluster mode).
  units=$(cd "$REDIS_SRC/tests" && ls unit/*.tcl unit/type/*.tcl integration/*.tcl 2>/dev/null | sed 's/\.tcl$//' | sort)
fi
printf "unit\tok\terr\texception\tignored\tskipped\tcrashed\tseconds\ttimeouts\n" > "$WORK/summary.tsv"
PORT=21200
for unit in $units; do
  PORT=$((PORT+1)); safe=${unit//\//_}
  SDIR=$(mktemp -d "$WORK/server-XXXXXX")
  (cd "$SDIR" && exec "$RCACHE_BIN" --port $PORT --bind 127.0.0.1) > "$WORK/$safe.server.log" 2>&1 &
  SPID=$!
  for _ in $(seq 1 50); do (echo > /dev/tcp/127.0.0.1/$PORT) 2>/dev/null && break; sleep 0.1; done
  start=$(date +%s)
  for _ in 1 2 3; do
    (cd "$REDIS_SRC" && timeout 900 tclsh tests/test_helper.tcl --host 127.0.0.1 --port $PORT \
      --single "$unit" --tags "$DENY" --clients 1 --timeout "${TTMO:-300}" \
      --baseport $((2000 + (RANDOM % 500) * 32)) --dont-clean) 2>&1 | strip_ansi > "$WORK/$safe.log"
    grep -qE "address already in use|non busy port" "$WORK/$safe.log" || break
  done
  dur=$(( $(date +%s) - start ))
  if kill -0 $SPID 2>/dev/null; then crashed=no; kill $SPID; wait $SPID 2>/dev/null; else crashed=YES; fi
  L=$WORK/$safe.log
  printf "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n" "$unit" "$(grep -c '^\[ok\]' $L)" "$(grep -c '^\[err\]' $L)" \
    "$(grep -c '^\[exception\]' $L)" "$(grep -c '^\[ignore\]' $L)" "$(grep -c '^\[skip\]' $L)" \
    "$crashed" "$dur" "$(grep -c '^\[TIMEOUT\]' $L)" | tee -a "$WORK/summary.tsv"
done
awk -F'\t' 'NR>1{ok+=$2;err+=$3;exc+=$4;t+=$9} END{printf "TOTAL ok=%d err=%d exception=%d timeouts=%d\n",ok,err,exc,t}' "$WORK/summary.tsv"

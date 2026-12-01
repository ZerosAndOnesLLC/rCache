#!/usr/bin/env bash
# Run a Redis test unit with the Tcl harness starting rCache itself, through
# redis-server-wrapper.py, so `external:skip` tests (ACL, auth, ...) run too.
# Usage: REDIS_SRC=... [RCACHE_BIN=...] harness.sh unit/acl
#        harness.sh unit/acl-noshard   (acl.tcl minus sharded pub/sub tests,
#                                       built with strip_tests.py on demand)
set -u
. "$(dirname "$0")/common.sh"
HERE=$(cd "$(dirname "$0")" && pwd)
TREE=$WORK/harness
if [ ! -d "$TREE/tests" ]; then
  mkdir -p "$TREE/src"
  cp -r "$REDIS_SRC/tests" "$TREE/tests"
  ln -sf "$HERE/redis-server-wrapper.py" "$TREE/src/redis-server"
  ln -sf "$HERE/redis-server-wrapper.py" "$TREE/src/valkey-server"
  for b in redis-cli redis-benchmark redis-check-aof redis-check-rdb \
           valkey-cli valkey-benchmark valkey-check-aof valkey-check-rdb; do
    [ -x "$REDIS_SRC/src/$b" ] && ln -sf "$REDIS_SRC/src/$b" "$TREE/src/$b"
  done
fi
if [ "$1" = unit/acl-noshard ] && [ ! -f "$TREE/tests/unit/acl-noshard.tcl" ]; then
  python3 "$HERE/strip_tests.py" "$TREE/tests/unit/acl.tcl" "$TREE/tests/unit/acl-noshard.tcl" SSUBSCRIBE SPUBLISH SUNSUBSCRIBE ssubscribe spublish sunsubscribe
fi
# unit/<name>-norepl: the unit minus tests that turn the server into a
# replica (rCache has no replication), so they don't abort the rest.
case "$1" in
  *-norepl)
    BASE=${1%-norepl}
    if [ ! -f "$TREE/tests/$1.tcl" ]; then
      python3 "$HERE/strip_tests.py" "$TREE/tests/$BASE.tcl" "$TREE/tests/$1.tcl" replicaof slaveof REPLICAOF SLAVEOF
    fi
    ;;
esac
export RCACHE_BIN
# The harness owns the server here, so RESET and CONFIG RESETSTAT are fine.
# rCache has no replication: also skip the blocks tagged "repl" that start a
# replica server.
DENY="-needs:debug -needs:repl -repl -needs:pfdebug -needs:save -needs:config-maxmemory -needs:latency"
LOG=$WORK/harness-$(echo "$1" | tr / _).log
# Retry when the harness's (random) port range is taken.
for _ in 1 2 3; do
  (cd "$TREE" && timeout "${TMO:-900}" tclsh tests/test_helper.tcl --single "$1" --clients 1 \
    --timeout "${TTMO:-60}" --tags "$DENY" --baseport $((2000 + (RANDOM % 500) * 32)) --dont-clean) \
    2>&1 | strip_ansi > "$LOG"
  grep -qE "address already in use|non busy port" "$LOG" || break
done
summarize "$1" "$LOG"
# Same columns as run-suite.sh's summary.tsv (crash/seconds not tracked here).
printf "%s\t%s\t%s\t%s\t0\t0\tno\t0\t%s\n" "$1" "$(grep -c '^\[ok\]' "$LOG")" \
  "$(grep -c '^\[err\]' "$LOG")" "$(grep -c '^\[exception\]' "$LOG")" \
  "$(grep -c '^\[TIMEOUT\]' "$LOG")" >> "$WORK/harness-summary.tsv"

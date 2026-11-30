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
  for b in redis-cli redis-benchmark redis-check-aof redis-check-rdb; do
    [ -x "$REDIS_SRC/src/$b" ] && ln -sf "$REDIS_SRC/src/$b" "$TREE/src/$b"
  done
fi
if [ "$1" = unit/acl-noshard ] && [ ! -f "$TREE/tests/unit/acl-noshard.tcl" ]; then
  python3 "$HERE/strip_tests.py" "$TREE/tests/unit/acl.tcl" "$TREE/tests/unit/acl-noshard.tcl" SSUBSCRIBE SPUBLISH SUNSUBSCRIBE ssubscribe spublish sunsubscribe
fi
export RCACHE_BIN
# The harness owns the server here, so RESET and CONFIG RESETSTAT are fine.
DENY="-needs:debug -needs:repl -needs:pfdebug -needs:save -needs:config-maxmemory -needs:latency"
LOG=$WORK/harness-$(echo "$1" | tr / _).log
(cd "$TREE" && timeout "${TMO:-900}" tclsh tests/test_helper.tcl --single "$1" --clients 1 \
  --timeout "${TTMO:-60}" --tags "$DENY" --baseport $((30000 + (RANDOM % 800) * 32)) --dont-clean) \
  2>&1 | strip_ansi > "$LOG"
summarize "$1" "$LOG"

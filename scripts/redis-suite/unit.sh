#!/usr/bin/env bash
# Run one Redis test unit against a fresh rCache started here (the harness
# connects as to an external server, so `external:skip` tests are skipped).
# Usage: REDIS_SRC=... [RCACHE_BIN=...] [TTMO=60] unit.sh unit/type/list
set -u
. "$(dirname "$0")/common.sh"
PORT=$((22000 + RANDOM % 5000))
LOG=$WORK/$(echo "$1" | tr / _).log
"$RCACHE_BIN" --port $PORT --bind 127.0.0.1 > "$LOG.server" 2>&1 &
SPID=$!
for _ in $(seq 1 50); do (echo > /dev/tcp/127.0.0.1/$PORT) 2>/dev/null && break; sleep 0.1; done
(cd "$REDIS_SRC" && timeout "${TMO:-600}" tclsh tests/test_helper.tcl --host 127.0.0.1 --port $PORT \
  --single "$1" --baseport $((30000 + (RANDOM % 800) * 32)) --tags "$DENY" --clients 1 \
  --timeout "${TTMO:-60}" --dont-clean) 2>&1 | strip_ansi > "$LOG"
kill $SPID 2>/dev/null; wait $SPID 2>/dev/null
summarize "$1" "$LOG"
grep -h panicked "$LOG.server"

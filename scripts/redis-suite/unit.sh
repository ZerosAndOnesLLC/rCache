#!/usr/bin/env bash
# Run one Redis test unit against a fresh rCache started here (the harness
# connects as to an external server, so `external:skip` tests are skipped).
# Usage: REDIS_SRC=... [RCACHE_BIN=...] [TTMO=60] unit.sh unit/type/list
set -u
. "$(dirname "$0")/common.sh"
PORT=$((22000 + RANDOM % 5000))
LOG=$WORK/$(echo "$1" | tr / _).log
# The server runs in its own empty directory so it never loads or writes
# data files elsewhere (e.g. a dump.rdb in the repo).
SDIR=$(mktemp -d "$WORK/server-XXXXXX")
(cd "$SDIR" && exec "$RCACHE_BIN" --port $PORT --bind 127.0.0.1) > "$LOG.server" 2>&1 &
SPID=$!
for _ in $(seq 1 50); do (echo > /dev/tcp/127.0.0.1/$PORT) 2>/dev/null && break; sleep 0.1; done
# Retry when the harness's own (random) port is taken.
for _ in 1 2 3; do
  (cd "$REDIS_SRC" && timeout "${TMO:-600}" tclsh tests/test_helper.tcl --host 127.0.0.1 --port $PORT \
    --single "$1" --baseport $((2000 + (RANDOM % 500) * 32)) --tags "$DENY" --clients 1 \
    --timeout "${TTMO:-60}" --dont-clean) 2>&1 | strip_ansi > "$LOG"
  grep -qE "address already in use|non busy port" "$LOG" || break
done
kill $SPID 2>/dev/null; wait $SPID 2>/dev/null
summarize "$1" "$LOG"
# Same columns as run-suite.sh's summary.tsv, for compare.py.
printf "%s\t%s\t%s\t%s\t0\t0\tno\t0\t%s\n" "$1" "$(grep -c '^\[ok\]' "$LOG")" \
  "$(grep -c '^\[err\]' "$LOG")" "$(grep -c '^\[exception\]' "$LOG")" \
  "$(grep -c '^\[TIMEOUT\]' "$LOG")" >> "$WORK/unit-summary.tsv"
grep -h panicked "$LOG.server"

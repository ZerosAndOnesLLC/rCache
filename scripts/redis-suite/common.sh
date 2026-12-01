# Shared settings for the Redis test-suite scripts. Source, don't run.
#   REDIS_SRC  Redis 7.2 or Valkey source tree (tests/ and, for CLI tests, the
#              built src/redis-cli or src/valkey-cli)
#   RCACHE_BIN rCache binary (default: this repo's target/release/rcache)
#   WORK       scratch directory for logs and the harness tree (default: mktemp)
REPO=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
: "${REDIS_SRC:?set REDIS_SRC to a Redis 7.2 source tree}"
RCACHE_BIN=${RCACHE_BIN:-$REPO/target/release/rcache}
WORK=${WORK:-$(mktemp -d "${TMPDIR:-/tmp}/rcache-suite-XXXXXX")}
# Tags for features rCache doesn't provide to an external harness.
DENY="-needs:debug -needs:repl -needs:pfdebug -needs:save -needs:reset -needs:local-process -needs:config-resetstat -needs:config-maxmemory -needs:latency"
strip_ansi() { sed -r 's/\x1b\[[0-9;]*m//g'; }
summarize() { # <unit> <log>
  local ok err exc tmo
  ok=$(grep -c '^\[ok\]' "$2"); err=$(grep -c '^\[err\]' "$2")
  exc=$(grep -c '^\[exception\]' "$2"); tmo=$(grep -c '^\[TIMEOUT\]' "$2")
  echo "$1: ok=$ok err=$err exception=$exc timeout=$tmo   (log: $2)"
  grep -A1 '^\[err\]\|^\[exception\]\|^\[TIMEOUT\]' "$2" | grep -v '^--$' | cut -c1-260
}

#!/usr/bin/env bash
# Benchmark rCache against Valkey with valkey-benchmark, same settings for
# every server, and write a markdown report (median of RUNS runs).
#
# Usage: VALKEY_SRC=/path/to/valkey-9.2.1 scripts/bench/bench.sh [out-dir]
#
# Environment:
#   VALKEY_SRC   Valkey tree with built src/valkey-{server,benchmark,cli}
#                (or set VALKEY_BIN to the directory holding them)
#   RCACHE_BIN   rCache binary (default: target/release/rcache)
#   RCACHE_ARGS  extra rCache flags (e.g. "--worker-threads 8")
#   SERVERS      default "rcache valkey valkey-io4" (io4: --io-threads 4)
#   LOADS        default "c1 c50 c50p16" (clients 1 / 50 / 50 with -P 16)
#   TESTS        valkey-benchmark -t list (default below); EVAL runs too
#   SIZES        value sizes in bytes (default "3")
#   RUNS         runs per measurement (default 3; the median is reported)
#   BENCH_THREADS  valkey-benchmark --threads (default 4)
#
# Benchmark on an otherwise idle machine: the client and the servers share
# it, so other load skews every number. The load average is recorded.
set -u
REPO=$(cd "$(dirname "$0")/../.." && pwd)
VB_DIR=${VALKEY_BIN:-${VALKEY_SRC:?set VALKEY_SRC (or VALKEY_BIN)}/src}
RCACHE_BIN=${RCACHE_BIN:-$REPO/target/release/rcache}
OUT=${1:-$(mktemp -d "${TMPDIR:-/tmp}/rcache-bench-XXXXXX")}
SERVERS=${SERVERS:-rcache valkey valkey-io4}
LOADS=${LOADS:-c1 c50 c50p16}
TESTS=${TESTS:-set,get,incr,lpush,lpop,sadd,hset,zadd,mset}
SIZES=${SIZES:-3}
RUNS=${RUNS:-3}
BENCH_THREADS=${BENCH_THREADS:-4}
CLI=$VB_DIR/valkey-cli
BENCH=$VB_DIR/valkey-benchmark
for b in "$VB_DIR/valkey-server" "$CLI" "$BENCH" "$RCACHE_BIN"; do
  [ -x "$b" ] || { echo "missing executable: $b" >&2; exit 1; }
done
mkdir -p "$OUT"
RESULTS=$OUT/results.csv
: > "$RESULTS"

# Environment, for the report.
{
  echo "date=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "host=$(uname -sr)"
  echo "cpus=$(nproc)"
  echo "loadavg_start=$(cut -d' ' -f1-3 /proc/loadavg 2>/dev/null)"
  echo "rcache=$("$RCACHE_BIN" --version 2>/dev/null)"
  echo "rcache_args=${RCACHE_ARGS:-}"
  echo "valkey=$("$VB_DIR/valkey-server" --version | head -1)"
  echo "runs=$RUNS bench_threads=$BENCH_THREADS sizes=$SIZES"
} > "$OUT/env.txt"
load1=$(cut -d' ' -f1 /proc/loadavg 2>/dev/null || echo 0)
if awk -v l="$load1" 'BEGIN{exit !(l > 1.0)}'; then
  echo "warning: load average $load1 - results are only meaningful on an idle machine" >&2
fi

SPID=
stop_server() {
  [ -n "$SPID" ] || return
  "$CLI" -p "$PORT" shutdown nosave >/dev/null 2>&1
  kill "$SPID" 2>/dev/null
  wait "$SPID" 2>/dev/null
  SPID=
}
trap stop_server EXIT

start_server() { # <name>: each server in a fresh directory, no persistence
  local dir; dir=$(mktemp -d "$OUT/srv-$1-XXXX")
  PORT=$((17000 + RANDOM % 2000))
  case $1 in
    rcache)
      # shellcheck disable=SC2086 # RCACHE_ARGS is a list of flags
      (cd "$dir" && exec "$RCACHE_BIN" --port "$PORT" --bind 127.0.0.1 --save "" \
        --appendonly no ${RCACHE_ARGS:-} >"$dir/log" 2>&1) & ;;
    valkey)
      "$VB_DIR/valkey-server" --port "$PORT" --bind 127.0.0.1 --save "" --appendonly no \
        --dir "$dir" --protected-mode no >"$dir/log" 2>&1 & ;;
    valkey-io4)
      "$VB_DIR/valkey-server" --port "$PORT" --bind 127.0.0.1 --save "" --appendonly no \
        --dir "$dir" --protected-mode no --io-threads 4 >"$dir/log" 2>&1 & ;;
    *) echo "unknown server $1" >&2; exit 1 ;;
  esac
  SPID=$!
  for _ in $(seq 1 100); do
    "$CLI" -p "$PORT" ping >/dev/null 2>&1 && return
    sleep 0.05
  done
  echo "server $1 did not start (log: $dir/log)" >&2
  exit 1
}

# Request counts keep each run at several seconds: valkey-benchmark measures
# elapsed time in coarse steps (a 1 s run can be off by 25%).
load_params() { # <load> -> clients pipeline requests eval-requests
  case $1 in
    c1) echo "1 1 100000 50000" ;;
    c50) echo "50 1 1500000 400000" ;;
    c50p16) echo "50 16 6000000 800000" ;;
    *) echo "unknown load $1" >&2; exit 1 ;;
  esac
}

# Rows: server,load,size,run,"test",rps,avg,min,p50,p95,p99,max
for server in $SERVERS; do
  start_server "$server"
  echo "== $server (port $PORT)" >&2
  for load in $LOADS; do
    read -r clients pipe reqs eval_reqs <<<"$(load_params "$load")"
    for size in $SIZES; do
      for run in $(seq 1 "$RUNS"); do
        "$CLI" -p "$PORT" flushall >/dev/null
        "$BENCH" -p "$PORT" -c "$clients" -P "$pipe" -n "$reqs" -d "$size" -r 100000 \
          --threads "$BENCH_THREADS" -t "$TESTS" --csv 2>/dev/null |
          tail -n +2 | sed "s/^/$server,$load,$size,$run,/" >> "$RESULTS"
      done
    done
    # A small Lua script: SET then GET of a random key.
    for run in $(seq 1 "$RUNS"); do
      "$BENCH" -p "$PORT" -c "$clients" -P "$pipe" -n "$eval_reqs" -r 100000 \
        --threads "$BENCH_THREADS" --csv \
        eval "redis.call('set', KEYS[1], ARGV[1]) return redis.call('get', KEYS[1])" \
        1 key:__rand_int__ v 2>/dev/null |
        tail -n +2 | sed "s/^/$server,$load,3,$run,/" >> "$RESULTS"
    done
  done
  stop_server
done
echo "loadavg_end=$(cut -d' ' -f1-3 /proc/loadavg 2>/dev/null)" >> "$OUT/env.txt"
python3 "$REPO/scripts/bench/report.py" "$OUT" > "$OUT/report.md"
cat "$OUT/report.md"
echo "results: $OUT" >&2

# Redis test-suite scripts

Run the official Redis 7.2 Tcl test suite against rCache. You need `tclsh`
and a Redis 7.2 source tree (e.g. the redis-7.2.17 release tarball, extracted;
build it only if you want the redis-cli/benchmark integration tests).

```bash
export REDIS_SRC=/path/to/redis-7.2.17
cargo build --release            # scripts default to target/release/rcache

scripts/redis-suite/unit.sh unit/type/list      # one unit, external server
scripts/redis-suite/harness.sh unit/acl         # one unit, harness starts rCache
scripts/redis-suite/run-suite.sh                # every unit -> $WORK/summary.tsv
```

Environment: `RCACHE_BIN` (binary to test), `WORK` (log directory; a fresh
temp dir by default), `TTMO` (per-test timeout seconds), `TMO` (whole-run
timeout).

- **unit.sh / run-suite.sh** start rCache themselves and point the harness at
  it as an external server (`--host/--port`). Tests tagged `external:skip`
  are skipped, as are tags for features rCache does not expose (DEBUG,
  replication, ...; see `DENY` in `common.sh`).
- **harness.sh** lets the harness start the server, which the `external:skip`
  units (ACL, auth) need. It builds a copy of `tests/` whose
  `src/redis-server` is `redis-server-wrapper.py`: the wrapper translates the
  generated redis.conf into rCache flags (every directive becomes
  `--name value`), changes into `dir`, prints the log
  lines the harness waits for, and execs `$RCACHE_BIN`.
- **strip_tests.py** copies a unit without the tests that mention given
  words, so one unsupported command doesn't abort a whole unit.
  `harness.sh unit/acl-noshard` uses it to drop sharded pub/sub tests, and
  `harness.sh unit/<name>-norepl` (e.g. `unit/scripting-norepl`) drops the
  tests that turn the server into a replica. harness.sh also skips blocks
  tagged `repl`, since rCache has no replication.

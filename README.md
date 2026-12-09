# rCache

[![CI](https://github.com/ZerosAndOnesLLC/rCache/actions/workflows/ci.yml/badge.svg)](https://github.com/ZerosAndOnesLLC/rCache/actions/workflows/ci.yml)
[![Security audit](https://github.com/ZerosAndOnesLLC/rCache/actions/workflows/audit.yml/badge.svg)](https://github.com/ZerosAndOnesLLC/rCache/actions/workflows/audit.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Discord](https://img.shields.io/badge/chat-Discord-5865F2?logo=discord&logoColor=white)](https://discord.gg/VXCQvUSk4Q)

**rCache is an open-source, Valkey-compatible in-memory data store written in Rust.** It follows
Valkey 9.2 and speaks the RESP2/RESP3 wire protocol, so existing Valkey and Redis clients, libraries,
`valkey-cli` and `redis-cli` connect to it unchanged. It is MIT licensed and maintained by Zeros And Ones LLC.

Website: **https://zerosandonesllc.github.io/rCache/** · Command reference:
[commands](https://zerosandonesllc.github.io/rCache/commands.html) · Compatibility matrix:
[FEATURES.md](FEATURES.md)

## Features

- **Redis 7.2+ / Valkey 8 wire compatibility** — RESP2 and RESP3 (`HELLO 3`), with Redis 7 reply
  shapes in RESP3 (maps, sets, doubles)
- **Core data types** — strings, lists, sets, hashes, sorted sets, streams (with consumer groups),
  bitmaps, HyperLogLog, geospatial indexes, with the Valkey 9 additions: per-field hash expiration
  (`HSETEX`, `HGETEX`, `HGETDEL`, `HEXPIRE` family), `MSETEX`, `INCREX`, `DELEX`/`DELIFEQ`,
  `SET ... IFEQ/IFNE`, `XDELEX`/`XACKDEL`, `GEOSEARCH ... BYPOLYGON`,
  and Valkey 9.2 path hashes (`PH*`: binary paths with field/value payloads, ancestor lookups with
  `PHPREFIXES`, subtree deletion and ordered path scans; RDB and `DUMP` payloads are byte-compatible
  with Valkey)
- **Blocking commands** — `BLPOP`, `BRPOP`, `BLMOVE`, `BLMPOP`, `BZPOPMIN`, `BZPOPMAX`, `BZMPOP`,
  `XREAD BLOCK`, `XREADGROUP BLOCK`, and `CLIENT UNBLOCK`
- **Transactions** — `MULTI`/`EXEC` with `WATCH` optimistic locking and Valkey's `EXEC`
  conditions (`IFEQ`/`IFNE`/`NX`/`XX`)
- **Pub/Sub** — channels, patterns and sharded channels (SSUBSCRIBE/SPUBLISH), RESP3 push messages
- **Persistence** — RDB snapshots and an append-only file (AOF) with `always`, `everysec` and `no`
  fsync policies. `BGSAVE` writes a point-in-time snapshot in the background without forking
  (Valkey 9.2's "forkless" save): the keyspace is written in small batches with the lock released
  in between, and keys about to change are copied on write, so clients keep being served and the
  file holds exactly the data of the moment `BGSAVE` ran (`BGSAVE SCHEDULE`/`CANCEL`, INFO
  `rdb_*` and `forkless_*` progress metrics). AOF replay runs through the normal command handlers, logs expiries as absolute
  times, applies `MULTI`/`EXEC` blocks atomically and tolerates a truncated tail. `BGREWRITEAOF`
  compacts the file; `WAITAOF` waits for durable writes
- **Key migration** — `DUMP`, `RESTORE`, `MIGRATE` (between rCache instances)
- **Memory limits and eviction** — LRU, LFU, random and TTL-based policies
- **Lua scripting and functions** — `EVAL`/`EVALSHA`/`FUNCTION`/`FCALL` on sandboxed Lua 5.1 (as in Redis) with
  globals protection, script flags, `cjson`/`cmsgpack`/`bit`/`struct`, and effects-based AOF logging
- **ACL** — Valkey 9.2 ACL semantics: users, roles (`ACL SETROLE`, `role=`), selectors, every
  command category (`+@all`, `-@dangerous`, ...), subcommand rules (`-config|set`), read/write
  key patterns (`%R~`/`%W~`), channel patterns, database permissions (`db=0,1`, `resetdbs`),
  `ACL LOG`/`DRYRUN`/`DIGEST`/`LOAD`/`SAVE`, and an ACL file. Permission checks use precomputed
  per-user command bitmaps
- **Client-side caching** — `CLIENT TRACKING` (default, REDIRECT, BCAST with prefixes, OPTIN/OPTOUT, NOLOOP) with RESP3 push or RESP2 `__redis__:invalidate` invalidation messages
- **TLS** — built in via rustls, no OpenSSL dependency
- **HTTP API** — REST endpoints for keys and commands, plus Prometheus metrics at `/metrics`
- **Observability** — `MONITOR`, `COMMANDLOG`/`SLOWLOG`, `HOTKEYS`, per-command latency
  percentiles and Valkey's INFO statistics
- **Valkey 9.2 configuration** — every Valkey 9.2.1 parameter is accepted by `CONFIG GET`/`SET`
  (and `CONFIG INFO`); [FEATURES.md](FEATURES.md) lists the ones that take effect. Output-buffer
  limits, client eviction (`maxmemory-clients`) and `maxclients` admission control protect the
  server from clients that misbehave

### Beyond Redis

- **JSON data type** — `JSON.SET`, `JSON.GET`, `JSON.DEL` and related commands with simple paths
  (`$.a.b`, `[N]`)
- **Probabilistic structures** — Bloom filters (`BF.*`), Count-Min Sketch (`CMS.*`), Top-K (`TOPK.*`)
- **Rate limiting** — `RATELIMIT.CHECK` (sliding window) and `RATELIMIT.ACQUIRE` (token bucket)

## Quick start

```bash
# Install from crates.io (installs the `rcache` program)
cargo install rcache-server
rcache --port 6379

# Or build from source (requires a recent stable Rust toolchain)
cargo build --release

# Run on the default port 6379
./target/release/rcache

# Run with authentication, the HTTP API and an append-only file
./target/release/rcache --port 6380 --requirepass secret --http-port 8080 --appendonly yes

# Connect with any Valkey or Redis client
valkey-cli -p 6380 -a secret
```

Prebuilt binaries for Linux (x86_64, aarch64) and macOS (x86_64, Apple silicon) are attached to
each [GitHub release](https://github.com/ZerosAndOnesLLC/rCache/releases).

## Performance

Commands execute one at a time under a store lock (as on Valkey's main thread) while
`--worker-threads` threads (default: cores, at most 4) read, parse and write replies in parallel;
the commands of a pipeline run as one batch. `scripts/bench/bench.sh` compares rCache with Valkey
using identical `valkey-benchmark` settings (each server in its own directory, no persistence,
median of 3 runs). Excerpt, 50 clients, `--threads 4`, `-r 100000`, 3-byte values, on a 24-core
WSL2 machine (client and servers on the same host; requests/s):

| test | rCache | Valkey 9.2.1 | Valkey `--io-threads 4` |
|---|---|---|---|
| GET, no pipeline | 333k | 139k | 545k |
| SET, no pipeline | 333k | 136k | 500k |
| LPUSH, no pipeline | 353k | 143k | 500k |
| MSET (10 keys), no pipeline | 105k | 109k | 333k |
| EVAL (SET + GET), no pipeline | 40k | 94k | 266k |
| GET, pipeline 16 | 889k | 1.26M | 2.67M |
| SET, pipeline 16 | 800k | 1.09M | 2.00M |
| LPUSH, pipeline 16 | 1.33M | 1.20M | 2.40M |

rCache is about 2.4x Valkey's default configuration without pipelining (p99 0.29 ms vs 0.66 ms),
but Valkey with I/O threads, and Valkey on deep pipelines, execute each command with less work
than rCache does; scripts are the slowest path. One client without pipelining is round-trip bound
(~25k for both). Run it yourself:

```bash
cargo build --release
VALKEY_SRC=/path/to/valkey-9.2.1 scripts/bench/bench.sh /tmp/bench   # markdown report + raw CSV
```

Benchmark on an otherwise idle machine; the report records the load average. Scaling command
execution itself past one core is the subject of a design proposal:
[docs/design/sharded-execution.md](docs/design/sharded-execution.md).

## Configuration

| Flag | Default | Description |
|------|---------|-------------|
| `--bind` | `0.0.0.0` | Bind address |
| `--port` | `6379` | RESP protocol port |
| `--requirepass` | (none) | Password for `AUTH` |
| `--protected-mode` | `yes` | With no password set, accept loopback clients only |
| `--databases` | `16` | Number of databases |
| `--maxclients` | `10000` | Maximum concurrent connections |
| `--worker-threads` | cores, at most 4 | Threads serving connections (read, parse, reply); commands still execute one at a time |
| `--maxmemory` | `0` (unlimited) | Memory limit in bytes |
| `--maxmemory-policy` | `noeviction` | `noeviction`, `allkeys-lru`, `volatile-lru`, `allkeys-lfu`, `volatile-lfu`, `allkeys-random`, `volatile-random`, `volatile-ttl` |
| `--maxmemory-samples` | `5` | Keys sampled per eviction |
| `--lfu-log-factor` | `10` | LFU counter growth factor |
| `--lfu-decay-time` | `1` | LFU counter decay period in minutes |
| `--dbfilename` | `dump.rdb` | RDB snapshot file (relative path) |
| `--appendonly` | `no` | Enable the append-only file |
| `--appendfilename` | `appendonly.aof` | AOF file (relative path) |
| `--appendfsync` | `everysec` | AOF fsync policy: `always`, `everysec`, `no` |
| `--http-port` | (disabled) | HTTP API and metrics port |
| `--tls-port` | (disabled) | TLS port |
| `--tls-cert-file` | (none) | TLS certificate (PEM) |
| `--tls-key-file` | (none) | TLS private key (PEM) |
| `--slowlog-log-slower-than` | `10000` | Slow log threshold in microseconds (`-1` disables) |
| `--slowlog-max-len` | `128` | Slow log length |
| `--aclfile` | (none) | ACL file for `ACL LOAD` / `ACL SAVE`, loaded at startup |
| `--user` | (none) | A user, as in a redis.conf `user` line: `--user "alice on >pw ~app:* +@read"` (repeatable; not with `--aclfile`) |
| `--role` | (none) | An ACL role, as in a valkey.conf `role` line: `--role "reader ~* +@read"` (repeatable) |
| `--acl-pubsub-default` | `resetchannels` | Channel permissions of new users: `resetchannels` or `allchannels` |
| `--acllog-max-len` | `128` | `ACL LOG` length |
| `--lua-enable-insecure-api` | `no` | Give scripts `setfenv`/`getfenv`/`newproxy` (alias `--lua-enable-deprecated-api`) |

Any other configuration parameter can be given as `--<parameter> <value>` (e.g.
`--client-output-buffer-limit "pubsub 32mb 8mb 60"` or `--maxmemory-clients 10%`), and changed at
runtime with `CONFIG SET`.

## HTTP API

When `--http-port` is set:

```bash
curl http://localhost:8080/health                       # liveness (no auth)
curl http://localhost:8080/api/v1/mykey                 # GET a key
curl -X PUT -d "myvalue" http://localhost:8080/api/v1/mykey
curl -X DELETE http://localhost:8080/api/v1/mykey
curl -X POST -H "Content-Type: application/json" \
  -d '{"command": ["SET", "key", "value", "EX", "60"]}' \
  http://localhost:8080/api/v1/command                  # any command
curl http://localhost:8080/metrics                      # Prometheus metrics
```

When a password or ACL users are configured, send `Authorization: Bearer <password>`.

## Differences from Redis

- `DUMP` payloads and RDB files use rCache's own encoding; they move between rCache instances but
  not to or from Redis
- Replication and cluster mode are not implemented yet (the commands are accepted for client
  compatibility); see the roadmap
- The Lua debugger (`SCRIPT DEBUG`) is not implemented
- When several clients block on one key, every element goes to exactly one client, but service
  order is not strictly first-come-first-served

## Roadmap

Planned, not implemented yet. Some of these commands or flags are accepted today without effect:

- Replication (`REPLICAOF`, `PSYNC`, `WAIT`) and cluster mode
- Keyspace notifications (`notify-keyspace-events`)
- Transparent value compression (`--compression-enabled` is parsed but not applied)
- Namespace isolation (`NAMESPACE` commands exist but do not isolate keys)
- Time series (`TS.*`) and vector similarity search (`VEC.*`)
- Cuckoo filters (`CF.*`), JSONPath wildcards and filters
- Compact memory encodings (listpack, intset)

Benchmarks are being re-measured with a reproducible setup and will be published with the method.

## CI and releases

- **Pull requests** run `cargo fmt --check`, `cargo clippy --all-targets -D warnings` and
  `cargo test` on `ubuntu-latest`.
- **Valkey test suite**: every pull request runs Valkey 9.2.1's Tcl test suite against rCache
  and fails if any unit passes fewer tests than `scripts/redis-suite/valkey-baseline.tsv`.
- **Security audit** checks dependencies against the RustSec advisory database on pull requests
  that change dependencies and weekly.
- **Dependabot** opens weekly update pull requests for Cargo crates and GitHub Actions.
- **Releases**: publishing a GitHub release (`gh release create v<version> --generate-notes`)
  builds Linux and macOS binaries and attaches them with SHA-256 checksums. The tag must match the
  version in `Cargo.toml`.
- **Discord announcement**: once the build and upload finishes for a stable release, `release.yml` calls
  `discord-release.yml`, which posts the changes since the previous stable release to
  Discord. Pre-releases aren't announced. The webhook is the `DISCORD_RELEASE_WEBHOOK`
  repo secret. To re-announce a release, run `discord-release.yml` manually with its tag.
- **Website** is rebuilt and deployed to GitHub Pages on every push to `main`.

## Contributing and security

See [CONTRIBUTING.md](CONTRIBUTING.md). Report vulnerabilities privately as described in
[SECURITY.md](SECURITY.md).

## Community

Questions, ideas, or want to show what you're running rCache on? Join the
[Zeros and Ones Discord](https://discord.gg/VXCQvUSk4Q). Ask in the #help forum, or chat in #general.
Bugs and feature requests go in [GitHub issues](https://github.com/ZerosAndOnesLLC/rCache/issues). Report vulnerabilities privately as described in [SECURITY.md](SECURITY.md).

## License

MIT License. Copyright (c) 2026 Zeros And Ones LLC.

The command metadata in `src/command/command_table.json` is generated from Valkey's command
definitions and is BSD-3-Clause licensed; see [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).
The crate's license is therefore `MIT AND BSD-3-Clause`.

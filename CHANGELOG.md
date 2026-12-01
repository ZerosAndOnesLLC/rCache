# Changelog

## 0.13.0 (2026-12-01)

### Performance
Measured with `scripts/bench/bench.sh` (valkey-benchmark, 50 clients,
`--threads 4`, random keys) on a 24-core machine; see the README's
Performance section for the full table against Valkey 9.2.1.
- **No more lock convoys** — every command took two async mutexes (the
  store and the INFO commandstats map); tokio's fair mutex hands a released
  lock to a parked task and keeps it reserved until that thread wakes up,
  so the server ran at the speed of thread wake-ups (~550 µs average wait
  per command at 50 clients, 75k ops/s whatever the command). Command
  statistics are now sharded per thread, and the store lock spins briefly
  before sleeping and never hands itself to a sleeping thread. 50 clients
  without pipelining: GET/SET 75k → 333k ops/s (Valkey: 136-139k).
- **`--worker-threads N`** — threads serving connections, default: the
  number of cores, at most 4. Commands execute one at a time, so more
  threads only add contention (the default tokio runtime used one per core).
- **Pipelines run under one lock acquisition** — the commands already in a
  client's read buffer run as a batch (up to 256), like Valkey runs a
  client's query buffer, with replies serialized straight into the output
  batch. Per-command semantics (notifications, tracking, AOF order,
  MONITOR, blocked clients served before the next command) are unchanged.
- **Less per-command work** — command lookup without allocation (once per
  command instead of up to five times), WATCH versions recorded only while
  some client watches keys, LRU or LFU (not both) updated per access as
  Valkey does, lock-free config reads, no per-command argument copies,
  clock reads or CLIENT LIST updates that nothing reads, one idle timer per
  connection instead of two timer-wheel registrations per read, aHash
  (randomly keyed, flood-resistant) instead of SipHash for the keyspace,
  fat LTO for release builds. Pipelined (`-P 16`) SET 120k → 800k, GET
  150k → 890k ops/s (Valkey: 1.09M / 1.26M).
- **Scripts** — quick scripts (by body/SHA/function, measured over their
  last runs) no longer pay a thread hand-off per call; a script that runs
  long still hands its worker over so BUSY, SCRIPT KILL and other clients
  keep working. EVAL (SET+GET) 13k → 40k ops/s (Valkey: 94k).
- **Benchmark tooling** — `scripts/bench/bench.sh` runs rCache and Valkey
  (default and `--io-threads 4`) with identical valkey-benchmark settings,
  several runs each, and reports medians, p50/p99 and ratios as markdown.
- **Design** — `docs/design/sharded-execution.md` proposes shard-per-core
  execution to scale past one core (not implemented).

### Behaviour changes
- Commands refused before they run (ACL, OOM, BUSY, wrong arity, ...) are no
  longer added to the command log (Valkey logs only commands it executes).
- `CLIENT LIST` `idle` and the 30 s idle timeout use the cron-refreshed clock
  (like Valkey's `lastinteraction`): up to 1/hz coarser.
- `OBJECT FREQ` counters are kept while an LFU policy is selected and LRU
  times otherwise, as in Valkey (switching policy at runtime starts the new
  data from scratch).

### Features
- **Background BGSAVE without fork (Valkey 9.2 forkless save)** — BGSAVE no
  longer blocks every client for the length of the save. It records the
  snapshot point and writes the keyspace in batches of at most 512 keys /
  200µs, releasing the store lock in between; a key about to be modified,
  deleted, expired or evicted before the save reaches it is serialized
  first (copy-on-write per key) and keys created after the snapshot point
  are skipped, so the file holds exactly the data of the moment BGSAVE ran.
  File I/O happens without the lock; the temp file is synced and renamed on
  success and removed on failure or cancel. With 1M keys under a
  SET/GET load, the longest client stall during a BGSAVE went from
  8–10 s to under 30 ms (p99 1.8 ms). Valkey semantics: `BGSAVE SCHEDULE`,
  `BGSAVE CANCEL`, scheduling inside `MULTI`/`EXEC`, `SAVE`/`BGSAVE` refused
  while a save runs, `BGREWRITEAOF` scheduled until the save ends, FLUSHALL /
  FLUSHDB of the data being written cancel it, SHUTDOWN cancels it;
  `rdb-key-save-delay` takes effect and `forkless-policy prefer-forkless`
  requires `forkless-infrastructure-enabled yes`. INFO persistence reports
  `rdb_bgsave_in_progress`, `rdb_current/last_bgsave_type`,
  `rdb_last_bgsave_status`, `rdb_last/current_bgsave_time_sec`, `rdb_saves`,
  `current_save_keys_*` and `forkless_estimated_seconds_remaining`; INFO
  debug the `forkless_*` iteration metrics. Changes made during a save stay
  counted in `rdb_changes_since_last_save`.
- **MEMORY STATS** — Valkey 9.2's full reply (per-database table overhead,
  `overhead.db.hashtable.lut`, `keys.bytes-per-key`, dataset and
  fragmentation figures) and INFO `mem_overhead_db_hashtable_rehashing`
  (always 0: rCache's tables never rehash incrementally).
- **HRANDFIELD with a huge negative count** — as in Valkey, the reply is
  cut off by the client's output-buffer limit (the client is disconnected)
  instead of being refused; without a limit, counts past 1,000,000 are
  still refused. Valkey's range checks (`LONG_MIN`, `WITHVALUES` past
  `LONG_MAX/2`) apply.
- **Valkey 9.2.1 server behaviour** — every Valkey 9.2.1 configuration
  parameter is known to `CONFIG GET`/`SET` and validated like Valkey, with
  `CONFIG INFO`; `COMMANDLOG` (slow, large-request and large-reply logs) with
  `SLOWLOG` as its slow log; `HOTKEYS`; `EXEC IFEQ/IFNE/NX/XX` conditions;
  Valkey 9.2 `CLIENT LIST`/`KILL` filters and fields, `CLIENT CAPA`;
  admission control with `maxclients-reserved` and `priority-subnets`; INFO
  latency percentiles, Valkey's commandstats/errorstats accounting and
  eventloop metrics. INFO reports `redis_version:7.2.4`,
  `valkey_version:9.2.1`, `server_name:rcache` and `rcache_version`; HELLO
  reports Valkey (or Redis with `extended-redis-compatibility yes`).
- **Any parameter on the command line** — `--<parameter> <value>`, as with
  valkey-server.
- **Pipelined replies are written together** instead of one write per
  command.

- **Path hashes (Valkey 9.2)** — the `pathhash` type and its commands:
  `PHSET`, `PHMSET`, `PHGET`, `PHMGET`, `PHGETALL`, `PHDEL`, `PHPATHEXISTS`,
  `PHPATHDEL` (exact or `WITHSUBPATHS`), `PHPATHCOUNT`, `PHPATHSCAN`,
  `PHPREFIXES` (stored ancestors of a path, deepest first, with `LENGTHS`,
  `WITHVALUES`/`FIELDS`, `COUNT`, `EXCLUDESELF`, `MAXPATHLEN`) and `PHSCAN`.
  Replies, errors and dirty accounting follow Valkey 9.2.1; `TYPE`,
  `OBJECT ENCODING`, `SCAN ... TYPE pathhash`, the `@pathhash` ACL category,
  the `p` keyspace-notification class, `COPY`, `MEMORY USAGE`, `DUMP`/`RESTORE`,
  RDB and AOF all support it. Paths live in an ordered index, so prefix
  operations only visit matching paths. `DUMP` payloads and RDB files holding
  path hashes use Valkey's format (RDB type 23, version 81, `VALKEY081` magic)
  and load in Valkey 9.2 and back; snapshots without path hashes are unchanged.
  `SCAN TYPE` now matches type names case-insensitively and rejects unknown
  names, as Valkey does.

- **Valkey 9 data-type commands** — per-field hash expiration (`HSETEX`,
  `HGETEX`, `HGETDEL`, `HEXPIRE`, `HPEXPIRE`, `HEXPIREAT`, `HPEXPIREAT`,
  `HPERSIST`, `HTTL`, `HPTTL`, `HEXPIRETIME`, `HPEXPIRETIME`) with active
  expiry of fields, `hexpired` notifications, `expired_fields` and
  `keys_with_volatile_items` in INFO, and TTLs kept by RENAME/MOVE/COPY,
  `DUMP`/`RESTORE` (Valkey's `RDB_TYPE_HASH_2`, interchangeable with Valkey),
  RDB and AOF. Also `MSETEX`, `INCREX`, `DELEX`, `DELIFEQ`, `SET ... IFEQ/IFNE`,
  `SISMEMBER ... XX`, `MOVE ... REPLACE`, the `ZRANGE` family's `XX`,
  `XDELEX`, `XACKDEL`, `XREAD ... +`, `GEOSEARCH`/`GEOSEARCHSTORE ... BYPOLYGON`,
  `BITCOUNT key start`, `HSCAN ... NOVALUES`, `ZSCAN ... NOSCORES`,
  `rdb-version-check`, and `import-mode` with `CLIENT IMPORT-SOURCE`.
- **Keyspace notifications** — `CONFIG SET notify-keyspace-events` now publishes
  `__keyspace@<db>__:<key>` / `__keyevent@<db>__:<event>` messages with the
  event names, classes and order of Redis 7.2, including `new`, `expired`,
  `evicted` and `keymiss`. Disabled by default at no cost.

- **ACL with Redis 7.2 semantics** — the ACL was rewritten to follow Redis's
  `acl.c`. Command categories come from Redis's command table (so `+@all`,
  `-@dangerous`, `+@read` cover every command and subcommand), rules apply in
  order, subcommand rules (`-command|docs`), first-arg rules (`+select|0`),
  selectors, `%R~`/`%W~` key permissions checked per key spec, pattern-aware
  channel permissions, `ACL GETUSER`/`LIST` with Redis's canonical rule
  strings, `ACL LOG`, `ACL DRYRUN`, `ACL LOAD`/`SAVE` with `--aclfile`,
  `--user`, `--acl-pubsub-default`, `--acllog-max-len` and the
  `acl_access_denied_*` INFO counters. rCache-only commands get categories
  (`@json`, `@bloom`, `@cms`, `@topk`, `@ratelimit`, plus read/write and
  fast/slow). Checks run on precomputed per-user command bitmaps; a user with
  `+@all ~* &*` (the default user) skips them entirely.

- **Sharded pub/sub** — `SSUBSCRIBE`, `SUNSUBSCRIBE`, `SPUBLISH` and
  `PUBSUB SHARDCHANNELS`/`SHARDNUMSUB` work as on a single Redis node
  (`smessage` deliveries, separate subscription counts, `ssub=` in CLIENT
  LIST, `pubsubshard_channels` in INFO, ACL channel rules apply).
- **Redis test-suite scripts** — `scripts/redis-suite/` runs the Redis 7.2 Tcl
  suite against rCache, including units the harness must start itself (ACL).

- **`CONFIG SET port` / `bind` at runtime** — rCache listens on the new
  address before applying anything (a failure, e.g. a port in use, changes
  nothing); existing connections stay open. `bind` accepts Redis's
  space-separated list with optional `-addr` entries.

- **Valkey 9.2 scripting** — script errors use Valkey's wording (`Unknown
  command called from script`, `server.log() requires ...`, `Could not find
  scripting engine`, `Script killed by user with FUNCTION KILL.`, ...);
  `SCRIPT SHOW`; `os.clock()`; `XREAD`/`XREADGROUP ... BLOCK` and `WAITAOF`
  run (without blocking) inside scripts, and the commands a script may not
  call follow the command table's `noscript` flags; `server.log()` writes one
  `<lua>`-tagged record; registering two functions whose names differ only
  in case is refused. EVAL-created scripts are capped at 500 (least recently
  used evicted, `SCRIPT LOAD`ed ones kept) and by `maxmemory-scripts`, with
  `evicted_scripts` and the `used_memory_vm_*` / `used_memory_scripts*` INFO
  fields. `lua-enable-insecure-api` (alias `lua-enable-deprecated-api`) is a
  real setting that resets the EVAL interpreter when changed. `FUNCTION
  FLUSH` starts a fresh interpreter.

- **Valkey 9.2 ACL** — roles: `ACL SETROLE` / `GETROLE` / `DELROLE` / `ROLES`,
  `role=a,b` and `resetroles` on users, `role` lines in the ACL file and
  `--role`; a user is allowed a command if one of its own or its roles'
  selectors allows it, and role changes reach holders immediately.
  Database permissions: `db=0,1`, `alldbs`, `resetdbs` (current database,
  `SELECT` / `SWAPDB` / `MOVE` / `COPY ... DB` targets, `FLUSHALL`; tracked
  through `SELECT`s queued in `MULTI` and in scripts), `database` ACL LOG
  entries and `acl_access_denied_db`. `ACL DIGEST`; `databases` and `roles`
  in `ACL GETUSER`; roles first in `ACL LIST`. The deprecated
  `sanitize-payload` flags are accepted and no longer shown. `ACL LOAD`
  only disconnects clients whose user is gone or lost channel access, and
  a shorter `acllog-max-len` trims the log on the next entry.
- **EXEC conditions** — `EXEC [IFEQ key value | IFNE key value | NX key |
  XX key] ...` runs the transaction only if every condition holds (null
  reply otherwise); the condition keys need read permission.
- **Keyspace notifications** — the `p` class (path hashes) and Valkey's
  `AnKE` ordering in CONFIG GET; `EXPIRE`, `SET` and `GETEX` with a time
  already past emit `expired` (was `del`) and count as expired keys.
- **Unauthenticated output limit** — a client that never authenticated is
  disconnected rather than sent more than 1KB of output, as in Valkey
  (`DEBUG CLIENT-ENFORCE-REPLY-LIST` is supported for the test suite).

### Security fixes
- `client-output-buffer-limit` is enforced: a pub/sub or MONITOR client that
  stops reading is disconnected instead of queueing messages without bound,
  and a normal client whose pending replies exceed its limit is closed.
- `maxmemory-clients` evicts the clients using the most memory (query
  buffers, watched keys, subscriptions, tracking prefixes, pending output).
- `client-query-buffer-limit` and `proto-max-bulk-len` are honoured.
- `maxclients` is enforced (with `-ERR max number of clients reached`) and
  can be changed at runtime.
- Error statistics no longer grow without bound from scripts' custom error
  codes (`ERRORSTATS_OVERFLOW` past 128 codes).

- Category rules granted or denied almost nothing: `+@all` allowed no
  commands, `allcommands -@dangerous` still allowed `CONFIG`, `DEBUG`,
  `SHUTDOWN`, `FLUSHALL`, and `-command|docs` style rules were not
  understood. All of these now behave as in Redis.
- Key permissions are checked for every key of every command (and with the
  read/write split of its key specs), in scripts, in `MULTI` (again at `EXEC`)
  and when a blocked command is woken up; `SORT ... BY/GET` patterns require
  read access to all keys.
- Deleting a user (`ACL DELUSER`, `ACL LOAD`) disconnects its clients;
  revoking channel permissions disconnects affected subscribers.
- `requirepass` no longer bypasses the ACL: it sets the default user's
  password, so disabling or changing the default user takes effect for
  `AUTH`, `HELLO` and the HTTP API.
- Clients that have not authenticated are limited to 10 arguments of up to
  16 KB per request, as in Redis.

### Fixes
- Reading missing keys (GET misses) no longer creates LRU/LFU entries that
  were never removed.
- INFO commandstats / latencystats / cpu no longer come out empty when a
  command was updating the statistics at the same moment.
- Valkey 9 behaviour for data types: an expiry already in the past (`SET`,
  `GETEX`, `EXPIRE` family) deletes the key as an expiration (`expired`
  event, `expired_keys`); sorted sets report `btree` instead of `skiplist`
  and stay `btree` once converted; lex ranges over mixed scores, score bounds
  (no empty bound, hex floats), `BITPOS` argument checks, `INCRBYFLOAT` NaN
  and overflow errors, `SWAPDB`/`MOVE`/`RESTORE` errors, SCAN option errors,
  compact collections returned whole by `SSCAN`/`HSCAN`/`ZSCAN`, and
  `MEMORY USAGE` counting the key.
- More than about 8000 cached scripts or functions failed with "out of Lua
  stack": compiled functions are now kept in a Lua table instead of one mlua
  handle each.
- A script spinning inside a coroutine could not be stopped by `SCRIPT KILL`
  (the interrupt hook did not reach coroutines).
- `SHUTDOWN NOSAVE` hung while a script was busy; it now exits the server
  (other `SHUTDOWN` forms get `BUSY`).
- The scripting interpreters start from a collected heap and collect more
  eagerly, keeping an idle EVAL interpreter around 60KB.
- Script errors raised by `return redis.call(...)` now end with
  ` script: <sha>, on @user_script:<line>.` like Redis, and EVAL errors name
  the script by its bare SHA1 (was `f_<sha>`).
- Out of memory, only commands Redis flags DENYOOM are refused (plus
  queuing inside MULTI), so `DEL`, `UNLINK` and reads keep working to recover
  memory; previously every write, including `DEL`, was refused. SUBSCRIBE
  family commands are now refused too, as in Redis.
- Pub/sub subscription counts and disconnect cleanup no longer scan every
  channel on the server.
- `AUTH` with too many arguments is a syntax error; `AUTH <password>` with no
  password configured returns Redis's error text. `HELLO` applies only the
  last `AUTH`/`SETNAME` option, sets the name only after authentication and
  rejects unknown options. `RESET` returns the client to the default user.
- `COMMAND GETKEYS` follows Redis's key extraction for `BITFIELD`,
  `GEORADIUS*` (last `STORE` wins), `XREAD`/`XREADGROUP` (a group or consumer
  named `STREAMS`) and `MIGRATE ... AUTH/AUTH2 ... KEYS`.
- `CONFIG GET notify-keyspace-events` returns the normalized form (`KA` → `AK`).
- (P)SUBSCRIBE / (P)UNSUBSCRIBE confirmations are delivered under
  `CLIENT REPLY OFF|SKIP`, also in RESP2, as in Redis 7.2.
- `DEL` of a logically expired key returns 0 (the key expires instead).

## 0.12.0 (2026-11-30)

First release published with prebuilt binaries. Highlights: real blocking
commands, RESP3 reply shapes, an AOF that reproduces the dataset on restart,
and `DUMP`/`RESTORE`/`MIGRATE`/`MONITOR`/`WAITAOF`.

### Behaviour changes
Clients may notice these; each brings rCache closer to Redis 7.2.
- Blocking commands (`BLPOP`, `BRPOP`, `BLMOVE`, `BRPOPLPUSH`, `BLMPOP`,
  `BZPOPMIN`, `BZPOPMAX`, `BZMPOP`, `XREAD BLOCK`, `XREADGROUP BLOCK`) now wait
  for data or their timeout. Previously they returned immediately.
- Clients using RESP3 (`HELLO 3`) receive maps, sets and doubles where Redis 7
  does, and `_` for nulls at any depth.
- `ZMPOP` / `BZMPOP` reply with `[member, score]` pairs in every protocol.
- `*STORE` commands with an empty result delete the destination key.
- `BGREWRITEAOF` rewrites the configured AOF file and returns an error when AOF
  is disabled.

### Features
- **DUMP / RESTORE / RESTORE-ASKING** — serialize and restore keys of every type.
  Supports `REPLACE`, `ABSTTL`, `IDLETIME`, `FREQ`. Payloads carry a version and
  CRC64 and are portable between rCache instances (not to/from Redis).
- **MIGRATE** — transfer keys to another rCache instance. Supports `COPY`,
  `REPLACE`, `AUTH`, `AUTH2`, `KEYS`, destination db and timeout. The store lock
  is not held during network I/O; source keys modified mid-transfer are kept.
- **MONITOR** — streams every processed command in Redis format
  (`<ts> [<db> <ip:port>] "cmd" "arg" ...`). Admin commands are skipped and
  AUTH / HELLO AUTH / MIGRATE AUTH secrets are redacted. Zero cost when no
  monitor is connected beyond one atomic load. `RESET` leaves monitor mode.
- **WAITAOF** — blocks until the client's prior writes are fsynced to the local
  AOF. Replica acknowledgements are always 0 (no replication yet); with
  `numreplicas > 0` the call waits out its timeout, as Redis does.

### Bug Fixes
- `RENAME` and `COPY` now bump the destination key's version, so `WATCH`
  detects them.
- `ZMPOP` / `BZMPOP` now reply with `[member, score]` pairs instead of a flat
  member/score list, matching Redis.
- `SINTERSTORE`, `SDIFFSTORE`, `SUNIONSTORE`, `ZUNIONSTORE`, `ZINTERSTORE`,
  `ZDIFFSTORE`, `SORT ... STORE` and `BITOP` now delete the destination when the
  result is empty instead of storing an empty collection/string.
- `SORT` on a missing key now honours `STORE` (returns 0, deletes destination).
- **AOF persistence reworked** — restarting from the AOF now reproduces the
  pre-restart dataset:
  - Replay runs every logged command through the normal command handlers
    (previously a hand-written interpreter that silently skipped ~50 write
    commands such as INCR, APPEND, LPOP, HDEL, SREM, ZREM, RENAME).
  - The writer emits `SELECT` when the database changes; writes to databases
    other than 0 were previously replayed into database 0.
  - Expiries are logged as absolute `PEXPIREAT` times, so restarts no longer
    extend TTLs. `SPOP` is logged as `SREM` of the popped members,
    time-dependent `RATELIMIT.*` as a state snapshot, `EVALSHA` as `EVAL`.
  - Keys removed by lazy/active expiry or eviction are logged as `DEL`, and
    lazy expiry is disabled during replay (as in Redis), so replay sees the
    same key state the commands saw at runtime.
  - Entries are appended while the store lock is held, so AOF order matches
    execution order across connections.
  - `MULTI`/`EXEC` blocks are applied only when complete; a truncated final
    command is dropped with a warning instead of failing the load.
  - Writes through the HTTP API (`PUT`, `DELETE`, `POST /api/v1/command`) are
    now logged; previously they were lost on restart.
  - `FUNCTION LOAD/DELETE/FLUSH` are logged, so functions survive restarts.
- **BGREWRITEAOF** now rewrites the configured AOF file (it was hardcoded to
  `appendonly.aof`) and reopens it, so later writes are no longer appended to
  the replaced, unlinked file. The rewrite stores one `RESTORE` per key plus an
  absolute `PEXPIREAT`. It now returns an error when AOF is disabled.
- Commands executed by `EXEC` are now written to the AOF (wrapped in
  `MULTI`/`EXEC`) and invalidate client-side caches. Previously transactional
  writes were never logged, so they were lost on restart from AOF.
- `appendfsync everysec` now fsyncs pending AOF data from a 1-second background
  task. Previously fsync happened only on the next write after a second had
  passed, so the final writes before a quiet period could stay unsynced.

- **RESP3 reply shapes** — for `HELLO 3` clients, replies now follow Redis 7:
  maps (HGETALL, CONFIG GET, XREAD/XREADGROUP, XINFO, ACL GETUSER), sets
  (SMEMBERS, SINTER, SUNION, SDIFF), doubles (ZSCORE, ZINCRBY, ZADD INCR,
  ZMSCORE), `[member, score]` pairs for WITHSCORES / ZPOPMIN / ZPOPMAX /
  ZMPOP / BZPOP*, HRANDFIELD WITHVALUES pairs, verbatim INFO, and RESP3 nulls
  at any depth. Applies inside EXEC too. RESP2 replies are unchanged.

- **Blocking commands** — BLPOP, BRPOP, BLMOVE, BRPOPLPUSH, BLMPOP, BZPOPMIN,
  BZPOPMAX, BZMPOP, XREAD BLOCK and XREADGROUP BLOCK now block until data
  arrives, the timeout expires (0 = forever), or `CLIENT UNBLOCK
  id [TIMEOUT|ERROR]` releases them. Any change to a watched key (push, ZADD,
  XADD, RENAME, COPY, SWAPDB, scripts, HTTP API) wakes its waiters; each element
  goes to exactly one client. `XREAD ... $` is pinned when the client blocks.
  Inside MULTI they keep their non-blocking behaviour, as in Redis.

### Documentation, CI and website
- Project website at https://zerosandonesllc.github.io/rCache/ with a command
  reference generated from the source, `llms.txt` / `llms-full.txt`, and
  structured data for search engines.
- README and FEATURES.md list only implemented features; unimplemented ones
  are under Roadmap. Configuration table regenerated from the code.
- Release workflow builds Linux (x86_64, aarch64) and macOS (x86_64, arm64)
  binaries with SHA-256 checksums when a GitHub release is published.
- Weekly `cargo audit` and Dependabot updates; CI runs on every pull request.
- `rcache --version`.
- Issue forms, PR template, code of conduct, `CITATION.cff`.

### Corrections to earlier notes
The 0.10.0 entry below lists time series, vector search, data compression and
blocking operations as delivered. Time series, vector search and compression
were never implemented, and blocking commands returned immediately until this
release. Keyspace notifications (listed under 0.8.0) were never wired up. These remain on
the roadmap; see FEATURES.md for the current status.

### Maintenance
- Dependencies updated to latest compatible releases; removed unused `thiserror`.
- RDB value encoding factored into reusable `write_value` / `read_value` (no format change).

## 0.10.3 (2026-04-07)

### Bug Fixes
- MULTI/EXEC now holds store lock for entire transaction (was releasing between commands)
- WATCH check and command execution are atomic under single lock
- RENAME properly tracks lru_map/lfu_map/used_memory for source and destination
- COPY properly tracks used_memory and creates lru/lfu entries
- MOVE now preserves TTL (was silently dropped)
- GETEX with past EXAT/PXAT now expires the key immediately (was no-op)
- SET with past EXAT/PXAT returns error (matches Redis 7.x)
- set_raw() (persistence loading) now creates lru/lfu entries
- set_expire_raw() validates key exists before inserting expiry
- Client tracking lock ordering made consistent (prevents deadlock)
- RESET acquires pubsub lock once for all unsubscriptions
- swap_with() now swaps used_memory between databases
- keys() cleans up expired keys during iteration

### Performance
- HSCAN/ZSCAN use HashMap for O(1) lookups (was O(n) linear search)
- JSON estimate_memory uses recursive walk instead of serializing

## 0.10.0 (2026-04-06)

### Features
- **RESP3 protocol** — 9 new types, per-connection negotiation via HELLO 2/3
- **Blocking operations** — Full async BLPOP/BRPOP/BZPOPMIN/BZPOPMAX with wake-on-push
- **Lua scripting** — EVAL/EVALSHA with sandboxed Lua 5.4 via mlua
- **Redis Functions** — FUNCTION LOAD/LIST/DELETE, FCALL/FCALL_RO
- **Full ACL system** — Per-user command/key/channel permissions, ACL SETUSER
- **Time series** — TS.CREATE/ADD/RANGE/REVRANGE with aggregation
- **Vector search** — VEC.CREATE/ADD/SEARCH with cosine/L2/IP metrics
- **Multi-tenancy** — NAMESPACE CREATE/SELECT/LIST/DELETE
- **Observability** — Per-command latency tracking, real slowlog entries
- **Data compression** — Transparent LZ4 for large values
- **CRC64 checksums** in RDB save/load
- **Client-side caching** — CLIENT TRACKING ON/OFF with invalidation

## 0.9.0 (2026-04-06)

### Features
- **HTTP REST API** — GET/PUT/DELETE /api/v1/{key}, POST /api/v1/command
- **Prometheus metrics** — GET /metrics endpoint
- **Built-in TLS** — rustls-based, --tls-port/--tls-cert-file/--tls-key-file
- **Native JSON type** — JSON.SET/GET/DEL with JSONPath support
- **Probabilistic structures** — Bloom filter, Count-Min Sketch, Top-K
- **Rate limiting** — RATELIMIT.CHECK (sliding window), RATELIMIT.ACQUIRE (token bucket)

## 0.8.0 (2026-04-06)

### Features
- **LFU eviction** — allkeys-lfu and volatile-lfu with logarithmic counter + decay
- **Eviction pool** — 16 best candidates for improved eviction accuracy
- **Keyspace notifications** — Publish on __keyevent__ and __keyspace__ channels

## 0.7.0 (2026-04-06)

### Features
- **250 registered commands** for full Valkey COMMAND INFO parity
- Deprecated command aliases: HMSET, RPOPLPUSH, BRPOPLPUSH, GEORADIUS
- ZREMRANGEBYLEX, ZREMRANGEBYRANK, ZREMRANGEBYSCORE
- HSTRLEN, XSETID, MOVE, ROLE, SHUTDOWN, DUMP/RESTORE stubs
- MONITOR, WAITAOF, COMMANDLOG stubs

## 0.5.0 (2026-04-06)

### Features
- **ACL stubs** — WHOAMI, LIST, USERS, CAT
- **Scripting stubs** — EVAL/EVALSHA/SCRIPT/FUNCTION
- **Replication stubs** — REPLICAOF, REPLCONF, WAIT
- **Streams** — XADD, XREAD, XREADGROUP, consumer groups, XACK, XCLAIM, XAUTOCLAIM
- **Cluster stubs** — CLUSTER INFO/KEYSLOT/NODES, READONLY/READWRITE
- **LCS** — Longest Common Substring with DP algorithm
- **Module stubs** — MODULE LIST/LOAD/UNLOAD
- **Per-field hash expiration stubs**

## 0.4.0 (2026-04-06)

### Features
- **Pub/Sub** — SUBSCRIBE/UNSUBSCRIBE/PSUBSCRIBE/PUNSUBSCRIBE/PUBLISH
- **Transactions** — MULTI/EXEC/DISCARD/WATCH/UNWATCH
- **Bitmaps** — SETBIT/GETBIT/BITCOUNT/BITPOS/BITOP/BITFIELD
- **HyperLogLog** — PFADD/PFCOUNT/PFMERGE (dense representation)
- **Geospatial** — GEOADD/GEOPOS/GEODIST/GEOSEARCH/GEOSEARCHSTORE/GEOHASH
- **RDB persistence** — Save/load with all data types
- **AOF persistence** — Write/replay/rewrite with three fsync modes
- **Memory eviction** — noeviction, allkeys-lru, volatile-lru, allkeys-random, volatile-random, volatile-ttl
- **Server commands** — CONFIG GET/SET, CLIENT LIST/ID, SLOWLOG, MEMORY USAGE, LOLWUT, HELLO

## 0.2.1 (2026-04-06)

### Bug Fixes
- Fixed range_by_score sentinel bound bug (data loss for long keys)
- Fixed exclusive score bounds ignored in ZRANGEBYSCORE/ZCOUNT
- Fixed ZREVRANGE returning lowest elements instead of highest
- Fixed TTL rounding (floor division, not ceiling)
- Fixed SORT with non-numeric values (now returns error)
- Added NaN/Infinity check in ZINCRBY
- Added 25ms time budget to active expiration

## 0.2.0 (2026-04-06)

### Features
- **RESP2 protocol** — Full parser and serializer with inline command support
- **TCP server** — Async I/O via tokio, per-connection tasks, maxclients backpressure
- **Strings** — SET (all flags), GET, MGET/MSET, INCR/DECR, APPEND, GETRANGE/SETRANGE
- **Lists** — LPUSH/RPUSH, LPOP/RPOP, LRANGE, LINSERT, LREM, LTRIM, LPOS, LMOVE
- **Sets** — SADD/SREM, SMEMBERS, SDIFF/SINTER/SUNION + STORE, SMOVE
- **Hashes** — HSET/HGET, HGETALL, HINCRBY, HRANDFIELD
- **Sorted Sets** — ZADD, ZRANGE, ZPOPMIN/MAX, ZUNIONSTORE/ZINTERSTORE
- **Key management** — EXPIRE/TTL (all variants), RENAME, TYPE, OBJECT, COPY, SORT
- **SCAN** — SCAN/SSCAN/HSCAN/ZSCAN with MATCH/COUNT/TYPE
- **Key expiration** — Lazy + active (10Hz sampling)
- **Server** — PING, SELECT, DBSIZE, FLUSHDB/FLUSHALL, SWAPDB, INFO, AUTH

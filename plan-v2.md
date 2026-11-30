# rCache v2 — 100% Valkey Parity + New Features

## Part A: Closing the Gap (100% Valkey Parity)

### A1: Missing Command Registrations (Quick Wins)

Commands that are handled in connection.rs but not registered (clients probing via COMMAND INFO will think they're missing):

- [x] Register `AUTH` (currently handled in connection layer only)
- [x] Register `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH` (handled in connection layer)
- [x] Register `SUBSCRIBE`, `UNSUBSCRIBE`, `PSUBSCRIBE`, `PUNSUBSCRIBE`, `PUBLISH`, `PUBSUB` (handled in connection layer)
- [x] Register `QUIT` (handled in connection layer)

Missing aliases and deprecated commands (trivial to add):

- [x] `HMSET` — alias for `HSET` (deprecated but widely used)
- [x] `RPOPLPUSH` — alias for `LMOVE src dst RIGHT LEFT` (deprecated)
- [x] `BRPOPLPUSH` — alias for `BLMOVE src dst RIGHT LEFT timeout` (deprecated)
- [x] `HSTRLEN` — return string length of hash field value
- [x] `GEORADIUS` / `GEORADIUSBYMEMBER` — deprecated, wrap `GEOSEARCH`
- [x] `GEORADIUS_RO` / `GEORADIUSBYMEMBER_RO` — read-only variants
- [x] `ZRANGEBYLEX`, `ZREVRANGEBYLEX` — deprecated, wrap `ZRANGE BYLEX`
- [x] `ZREMRANGEBYLEX`, `ZREMRANGEBYRANK`, `ZREMRANGEBYSCORE` — missing removal commands
- [x] `XSETID` — set stream last ID without adding entry
- [x] `MOVE key db` — move key to another database
- [x] `ROLE` — return replication role info (master, list of replicas) — *static master reply until A10*
- [x] `SHUTDOWN [NOSAVE|SAVE]` — graceful server shutdown
- [x] `DUMP` / `RESTORE` / `RESTORE-ASKING` — serialize/deserialize keys — *rCache-native payload (not Redis-portable); IDLETIME accepted but not applied*
- [x] `MIGRATE` — transfer key to another server — *rCache→rCache only; not available inside MULTI*
- [x] `MONITOR` — stream all commands (connection-level, like pub/sub) — *admin commands skipped, secrets redacted; HTTP API and Lua-issued commands not fed*
- [x] `SYNC` / `PSYNC` — internal replication commands (stub)
- [x] `FAILOVER` — trigger manual failover (stub)
- [x] `WAITAOF` — wait for AOF fsync confirmation — *local fsync acks; replica acks always 0 until replication exists*
- [x] `EVAL_RO` / `EVALSHA_RO` — read-only script execution variants (stub)
- [x] `SPUBLISH`, `SSUBSCRIBE`, `SUNSUBSCRIBE` — sharded pub/sub (stub)
- [x] `COMMANDLOG` — command logging (Valkey 8+ replacement for SLOWLOG)
- [x] `PFDEBUG`, `PFSELFTEST` — HyperLogLog internal debug commands (stub)

### A2: RESP3 Protocol

- [x] Add RESP3 types to `RespValue`: Null, Double, Boolean, BlobError, VerbatimString, BigNumber, Map, Set, Push, Attribute — *Attribute type not implemented*
- [x] RESP3 serializer alongside RESP2
- [x] Per-connection protocol version tracking (`resp_version: u8`)
- [x] `HELLO 3` upgrades connection to RESP3
- [x] RESP3-aware response formatting (maps instead of flat arrays for HGETALL, etc.) — *maps, sets, doubles, score pairs, verbatim INFO, nested nulls; not yet: COMMAND DOCS, MEMORY STATS, FUNCTION LIST, CLIENT TRACKINGINFO maps*
- [x] Push messages (`>` type) for pub/sub in RESP3 mode

### A3: Blocking Operations (Full Implementation)

Replace non-blocking stubs with real blocking infrastructure:

- [ ] Blocking waitlist in SharedState: `HashMap<(db_index, key), Vec<BlockedClient>>` — *not implemented (current commands are non-blocking)*
- [ ] `BlockedClient` struct: client_id, oneshot sender, timeout, operation type — *not implemented (current commands are non-blocking)*
- [ ] On LPUSH/RPUSH: check waitlist, wake first blocked client with the pushed value — *not implemented (current commands are non-blocking)*
- [ ] On ZADD: check waitlist for BZPOPMIN/BZPOPMAX — *not implemented (current commands are non-blocking)*
- [ ] On XADD: check waitlist for XREAD BLOCK/XREADGROUP BLOCK — *not implemented (current commands are non-blocking)*
- [ ] Timeout handling: tokio::time::timeout wrapping the blocked wait — *not implemented (current commands are non-blocking)*
- [ ] `BLPOP key [key ...] timeout` — full blocking implementation — *STUB: returns immediately, timeout ignored*
- [ ] `BRPOP key [key ...] timeout` — *not implemented (current commands are non-blocking)*
- [ ] `BLMOVE source destination LEFT|RIGHT LEFT|RIGHT timeout` — *not implemented (current commands are non-blocking)*
- [ ] `BLMPOP timeout numkeys key [key ...] LEFT|RIGHT [COUNT count]` — *not implemented (current commands are non-blocking)*
- [ ] `BZPOPMIN key [key ...] timeout` — *not implemented (current commands are non-blocking)*
- [ ] `BZPOPMAX key [key ...] timeout` — *not implemented (current commands are non-blocking)*
- [ ] `BZMPOP timeout numkeys key [key ...] MIN|MAX [COUNT count]` — *not implemented (current commands are non-blocking)*
- [ ] `XREAD ... BLOCK ms ...` — full blocking — *BLOCK arg parsed and ignored*
- [ ] `XREADGROUP ... BLOCK ms ...` — full blocking — *BLOCK arg parsed and ignored*
- [ ] `CLIENT UNBLOCK client-id [TIMEOUT|ERROR]` — *not implemented*

### A4: Lua Scripting

- [x] Add `mlua` dependency (Lua 5.4 runtime)
- [x] Sandbox creation: limited Lua environment (no os, io, file access)
- [x] `redis.call(cmd, ...)` — execute Redis command from Lua, propagate errors
- [x] `redis.pcall(cmd, ...)` — protected call, return error as table
- [x] `redis.log(level, message)` — server logging from scripts
- [x] `redis.error_reply(msg)` / `redis.status_reply(msg)` — response helpers
- [x] KEYS/ARGV binding: pass declared keys and arguments to script
- [x] `EVAL script numkeys key [key ...] arg [arg ...]` — full execution
- [x] `EVALSHA sha1 numkeys ...` — execute cached script by SHA1
- [x] `EVAL_RO` / `EVALSHA_RO` — read-only variants — *aliases; read-only not enforced*
- [x] SHA1-based script cache (`HashMap<String, String>`)
- [x] `SCRIPT LOAD script` — cache and return SHA1
- [x] `SCRIPT EXISTS sha1 [sha1 ...]` — check cache
- [x] `SCRIPT FLUSH [ASYNC|SYNC]` — clear cache
- [ ] `SCRIPT KILL` — interrupt running read-only script — *no-op OK*
- [ ] `lua-time-limit` config (default 5000ms) — *not implemented*
- [x] Atomic execution: script holds command lock for duration
- [x] Type conversion: Lua -> RESP and RESP -> Lua

### A5: Redis Functions

- [x] Function library storage: `HashMap<String, FunctionLibrary>`
- [x] `FUNCTION LOAD [REPLACE] library-code` — parse and register Lua functions
- [x] `FCALL function numkeys key [key ...] arg [arg ...]` — call named function
- [x] `FCALL_RO` — read-only variant
- [x] `FUNCTION LIST [LIBRARYNAME pattern] [WITHCODE]`
- [x] `FUNCTION DELETE library-name`
- [ ] `FUNCTION DUMP` / `FUNCTION RESTORE` — serialize/deserialize — *DUMP returns empty, RESTORE errors*
- [ ] `FUNCTION STATS` — execution statistics — *returns static reply*
- [x] `FUNCTION FLUSH [ASYNC|SYNC]`
- [ ] Persist functions in RDB and AOF — *AOF done (FUNCTION LOAD/DELETE/FLUSH logged); RDB missing*

### A6: Full ACL System

- [x] User registry: `HashMap<String, AclUser>`
- [x] `AclUser` struct: enabled, passwords (hashed), allowed_commands (bitmask), allowed_categories, key_patterns, channel_patterns — *SHA-256 hashed passwords*
- [x] Command category bitmasks (@read, @write, @admin, @dangerous, @slow, @fast, etc.)
- [x] ACL check on every command dispatch (before execution)
- [ ] Key pattern matching: `~pattern`, `%R~pattern` (read-only), `%W~pattern` (write-only) — *`~pattern` done; `%R~`/`%W~` missing*
- [x] Channel pattern matching: `&pattern`
- [x] `ACL SETUSER username [rules ...]` — full rule parsing
- [x] `ACL GETUSER username` — return user details
- [x] `ACL DELUSER username [username ...]`
- [x] `ACL GENPASS [bits]` — generate random password
- [ ] `ACL DRYRUN username command [args ...]` — test permission without executing — *not implemented*
- [ ] `ACL SAVE` / `ACL LOAD` — persist to/from file — *not implemented*
- [x] `AUTH username password` — full multi-user auth

### A7: Persistence Hardening

- [ ] Standard RDB format compatibility (match Redis/Valkey wire format) — *uses REDIS0011 header but custom body encoding*
- [x] CRC64 checksum generation and verification
- [ ] Background BGSAVE via `libc::fork()` (true copy-on-write) — *not implemented; fork requires unsafe (needs approval)*
- [ ] `save` config directive: periodic auto-save based on changes + time — *not implemented*
- [x] Save on graceful SHUTDOWN — *SHUTDOWN command only; no signal handler*
- [ ] Multi-Part AOF (MP-AOF): base file + incremental files + manifest — *not implemented*
- [ ] `aof-use-rdb-preamble yes` — hybrid AOF format — *not implemented*
- [x] `WAITAOF numlocal numreplicas timeout` — *local fsync acks; replica acks always 0 until replication exists*

### A8: Compact Memory Encodings

- [ ] `listpack` encoding for small lists, sets, hashes, sorted sets (< 128 entries, < 64 bytes each) — *not implemented (encodings reported only)*
- [ ] `quicklist` encoding for large lists (linked list of listpacks) — *not implemented (encodings reported only)*
- [ ] `intset` encoding for small integer-only sets — *not implemented (encodings reported only)*
- [ ] Automatic encoding promotion when thresholds are exceeded — *not implemented (encodings reported only)*
- [ ] `list-max-listpack-size`, `set-max-listpack-entries`, `hash-max-listpack-entries`, `zset-max-listpack-entries` configs — *not implemented (encodings reported only)*

### A9: LFU Eviction

- [x] LFU counter: 8-bit logarithmic counter + 16-bit decay timestamp
- [x] Probabilistic increment: `1 / (counter * lfu-log-factor + 1)`
- [x] Time-based decay: decrement based on `lfu-decay-time` minutes
- [x] `allkeys-lfu` policy
- [x] `volatile-lfu` policy
- [x] `OBJECT FREQ key` — return LFU frequency counter
- [x] Eviction pool: maintain 16 best eviction candidates across sampling rounds

### A10: Replication

- [ ] Replication state machine per replica: handshake -> full sync -> streaming — *not implemented*
- [ ] Replication backlog: circular buffer of serialized write commands — *not implemented*
- [ ] Replication ID (40-char random hex) + offset tracking — *not implemented*
- [ ] Second replication ID for failover continuity — *not implemented*
- [ ] Full sync: generate RDB, stream to replica, send buffered writes — *not implemented*
- [ ] Partial resync: `PSYNC repl-id offset` — resume from backlog — *not implemented*
- [ ] Command propagation: every write appended to backlog + sent to replicas — *not implemented*
- [ ] `REPLICAOF host port` — initiate replication as replica — *not implemented*
- [ ] `REPLICAOF NO ONE` — promote to master — *not implemented*
- [ ] `WAIT numreplicas timeout` — block until N replicas ack — *STUB: always returns 0*
- [ ] `replica-read-only yes` enforcement — *not implemented*
- [ ] `replica-serve-stale-data` configuration — *not implemented*
- [ ] `min-replicas-to-write`, `min-replicas-max-lag` — *not implemented*
- [ ] Replica-side expiry: wait for master DEL, don't independently expire — *not implemented*
- [ ] `ROLE` command with proper replication info — *not implemented*

### A11: Cluster Mode

- [ ] Cluster config: `cluster-enabled yes` — *not implemented*
- [ ] Hash slot ownership table: `[Option<NodeId>; 16384]` — *not implemented*
- [ ] Cluster bus: separate TCP port (port + 10000) for node-to-node gossip — *not implemented*
- [ ] Binary gossip protocol: PING/PONG with node state, slot bitmap, flags — *not implemented*
- [ ] `CLUSTER MEET ip port` — node discovery — *not implemented*
- [ ] Failure detection: PFAIL (suspected) -> FAIL (confirmed by majority) — *not implemented*
- [ ] `-MOVED slot host:port` redirections — *not implemented*
- [ ] `-ASK slot host:port` for in-progress migrations — *not implemented*
- [ ] `ASKING` + single-command passthrough — *registered as no-op OK*
- [ ] `-CROSSSLOTS` error for multi-key commands spanning slots — *not implemented*
- [ ] `CLUSTER ADDSLOTS` / `DELSLOTS` / `ADDSLOTSRANGE` / `DELSLOTSRANGE` — *not implemented*
- [ ] `CLUSTER SETSLOT slot MIGRATING|IMPORTING|NODE|STABLE` — *not implemented*
- [x] `MIGRATE` command for slot migration — *command done; slot-migration flow still needs SETSLOT/ASK*
- [ ] Raft-like leader election for automatic failover — *not implemented*
- [ ] Epoch-based configuration versioning — *not implemented*
- [ ] `CLUSTER FAILOVER [FORCE|TAKEOVER]` — *not implemented*
- [ ] `CLUSTER REPLICATE node-id` — *not implemented*
- [ ] Sharded pub/sub: `SSUBSCRIBE`, `SUNSUBSCRIBE`, `SPUBLISH` — *registered as stubs only*
- [ ] `READONLY` / `READWRITE` — read from replicas in cluster — *registered as no-op OK*

### A12: Keyspace Notifications

- [x] `notify-keyspace-events` config (K, E, g, $, l, s, h, z, x, e, t, m flags) — *config parsed*
- [ ] Publish on `__keyevent@<db>__:<event>` channels on key mutation — *notify() exists in src/notification.rs but has no call sites*
- [ ] Publish on `__keyspace@<db>__:<key>` channels on key mutation — *notify() has no call sites*
- [ ] Integrate with pub/sub system — *not wired into command execution*
- [ ] Notification on: SET, DEL, EXPIRE, RENAME, eviction, expiration — *not wired*

### A13: Client-Side Caching

- [x] Track which keys each client has read (per-client key set)
- [x] On key mutation: send invalidation message to tracking clients
- [ ] `CLIENT TRACKING ON|OFF [REDIRECT id] [PREFIX prefix] [BCAST] [OPTIN] [OPTOUT] [NOLOOP]` — *only ON|OFF; options ignored*
- [ ] Broadcasting mode: subscribe to key prefixes, invalidate on any match — *not implemented*
- [ ] OPTIN/OPTOUT modes: per-command tracking control — *not implemented*
- [ ] `CLIENT CACHING YES|NO` — *no-op OK*
- [x] RESP3 push invalidation messages

### A14: Module / Plugin System

- [ ] `RCacheModule` trait for Rust-based plugins — *not implemented*
- [ ] Dynamic library loading via `libloading` crate — *not implemented*
- [ ] Command registration from modules — *not implemented*
- [ ] Custom data type registration with RDB save/load, AOF rewrite, memory reporting — *not implemented*
- [ ] Timer API: schedule callbacks at intervals — *not implemented*
- [ ] Event hooks: key mutations, client connect/disconnect, server lifecycle — *not implemented*
- [ ] Thread-safe context for background operations — *not implemented*
- [ ] `MODULE LOAD path [arg ...]` — *not implemented*
- [ ] `MODULE UNLOAD name` — *not implemented*
- [ ] `MODULE LIST` — *not implemented*
- [ ] `MODULE LOADEX path [CONFIG name value ...] [ARGS arg ...]` — *not implemented*

---

## Part B: New Features (rCache Differentiators)

### B1: Native JSON Data Type

Built-in JSON support (equivalent to RedisJSON module, but native):

- [x] `JSON.SET key path value` — set JSON value at path
- [x] `JSON.GET key [path ...]` — get JSON value(s)
- [x] `JSON.DEL key [path]` — delete JSON value at path
- [x] `JSON.NUMINCRBY key path value` — increment number
- [x] `JSON.STRAPPEND key path value` — append to string
- [x] `JSON.ARRAPPEND key path value [value ...]` — append to array
- [x] `JSON.ARRLEN key [path]` — array length
- [x] `JSON.ARRPOP key [path [index]]` — pop from array
- [x] `JSON.TYPE key [path]` — return JSON type
- [x] `JSON.OBJKEYS key [path]` — object keys
- [x] `JSON.OBJLEN key [path]` — object key count
- [ ] JSONPath query support — *simple paths only ($.a.b, [N]); no wildcards/filters/recursive descent*
- [x] Stored as `RedisObject::Json(serde_json::Value)`
- [ ] Indexes on JSON fields for fast lookups — *not implemented*

### B2: Probabilistic Data Structures

Built-in (equivalent to RedisBloom module):

- [x] `BF.ADD key item` / `BF.EXISTS key item` — Bloom filter
- [x] `BF.MADD` / `BF.MEXISTS` — multi-item variants
- [x] `BF.RESERVE key error_rate capacity` — create with parameters
- [x] `BF.INFO key` — filter stats
- [ ] `CF.ADD` / `CF.EXISTS` / `CF.DEL` — Cuckoo filter (supports deletion) — *not implemented*
- [ ] `CF.RESERVE`, `CF.INFO` — *not implemented*
- [x] `CMS.INCRBY key item increment` — Count-Min Sketch
- [x] `CMS.QUERY key item [item ...]` — query frequency
- [x] `CMS.MERGE destkey numkeys src [src ...]`
- [x] `TOPK.ADD key item [item ...]` — Top-K tracking
- [x] `TOPK.QUERY key item [item ...]` — check if in top-k
- [x] `TOPK.LIST key [WITHCOUNT]` — list top-k items
- [x] `TOPK.RESERVE key topk [width depth decay]`

### B3: Time Series Data Type

Built-in (equivalent to RedisTimeSeries module):

- [ ] `TS.CREATE key [RETENTION ms] [LABELS label value ...]` — *not implemented (CHANGELOG 0.10.0 claims it; no code exists)*
- [ ] `TS.ADD key timestamp value [LABELS ...]` — *not implemented (CHANGELOG 0.10.0 claims it; no code exists)*
- [ ] `TS.MADD key timestamp value [key timestamp value ...]` — *not implemented (CHANGELOG 0.10.0 claims it; no code exists)*
- [ ] `TS.GET key` — latest sample — *not implemented (CHANGELOG 0.10.0 claims it; no code exists)*
- [ ] `TS.RANGE key fromTimestamp toTimestamp [COUNT count] [AGGREGATION type timeBucket]` — *not implemented (CHANGELOG 0.10.0 claims it; no code exists)*
- [ ] `TS.REVRANGE` — reverse range — *not implemented (CHANGELOG 0.10.0 claims it; no code exists)*
- [ ] `TS.MRANGE` / `TS.MREVRANGE` — multi-key with label filters — *not implemented (CHANGELOG 0.10.0 claims it; no code exists)*
- [ ] Aggregation types: avg, sum, min, max, count, first, last, std.p, std.s, var.p, var.s — *not implemented (CHANGELOG 0.10.0 claims it; no code exists)*
- [ ] Automatic downsampling rules: `TS.CREATERULE src dst AGGREGATION type timeBucket` — *not implemented (CHANGELOG 0.10.0 claims it; no code exists)*
- [ ] Retention policy: auto-delete samples older than threshold — *not implemented (CHANGELOG 0.10.0 claims it; no code exists)*
- [ ] Label-based indexing for `TS.MRANGE` queries — *not implemented (CHANGELOG 0.10.0 claims it; no code exists)*

### B4: Vector Similarity Search

For AI/ML embedding workloads:

- [ ] `VEC.CREATE key DIM dimensions DISTANCE_METRIC [COSINE|L2|IP] [CAPACITY initial_cap]` — *not implemented (CHANGELOG 0.10.0 claims it; no code exists)*
- [ ] `VEC.ADD key id vector [PAYLOAD json]` — add vector with optional metadata — *not implemented (CHANGELOG 0.10.0 claims it; no code exists)*
- [ ] `VEC.DEL key id` — remove vector — *not implemented (CHANGELOG 0.10.0 claims it; no code exists)*
- [ ] `VEC.SEARCH key vector K [FILTER expression]` — K-nearest neighbors — *not implemented (CHANGELOG 0.10.0 claims it; no code exists)*
- [ ] `VEC.INFO key` — index statistics — *not implemented (CHANGELOG 0.10.0 claims it; no code exists)*
- [ ] HNSW index for approximate nearest neighbor — *not implemented (CHANGELOG 0.10.0 claims it; no code exists)*
- [ ] Flat (brute-force) index for exact search — *not implemented (CHANGELOG 0.10.0 claims it; no code exists)*
- [ ] Filter expressions on payload fields — *not implemented (CHANGELOG 0.10.0 claims it; no code exists)*
- [ ] Stored as `RedisObject::VectorIndex(VectorData)` — *not implemented (CHANGELOG 0.10.0 claims it; no code exists)*
- [ ] Batch insertion: `VEC.MADD` — *not implemented (CHANGELOG 0.10.0 claims it; no code exists)*

### B5: Built-in HTTP/REST API

Serve an HTTP API alongside RESP protocol:

- [x] `--http-port 8080` config option
- [x] `GET /api/v1/{key}` — get key value
- [x] `PUT /api/v1/{key}` — set key value (body = value)
- [x] `DELETE /api/v1/{key}` — delete key
- [x] `POST /api/v1/command` — execute arbitrary command (JSON body)
- [x] `GET /api/v1/health` — health check — *served at /health*
- [x] `GET /api/v1/info` — server info
- [x] `GET /metrics` — Prometheus-compatible metrics endpoint
- [x] JSON request/response format
- [x] Optional auth via Bearer token (maps to requirepass)
- [ ] CORS support — *not implemented*

### B6: Built-in TLS

Native TLS support without external proxy:

- [x] `--tls-port 6380` config
- [ ] `--tls-cert-file`, `--tls-key-file`, `--tls-ca-cert-file` — *cert/key done; CA cert missing*
- [x] `rustls` based (no OpenSSL dependency)
- [ ] Support TLS on both RESP and HTTP ports — *RESP only*
- [ ] `--tls-auth-clients yes|no|optional` — mutual TLS — *not implemented (no client auth)*

### B7: Multi-Tenancy / Namespaces

Isolated keyspaces beyond the 16 database limit:

- [ ] `NAMESPACE CREATE name [MAXMEMORY bytes]` — create isolated namespace — *CREATE works; MAXMEMORY not supported*
- [x] `NAMESPACE SELECT name` — switch to namespace (connection-scoped) — *bookkeeping only; see isolation item*
- [x] `NAMESPACE LIST` — list namespaces — *bookkeeping only; see isolation item*
- [x] `NAMESPACE DELETE name` — delete namespace and all keys — *bookkeeping only; see isolation item*
- [x] `NAMESPACE INFO name` — stats per namespace — *bookkeeping only; see isolation item*
- [ ] Per-namespace maxmemory limits — *not implemented*
- [ ] Per-namespace ACL: restrict users to specific namespaces — *not implemented*
- [ ] Full keyspace isolation (no cross-namespace access) — *selected namespace is never applied to key access*

### B8: Built-in Rate Limiting

First-class rate limiting primitives:

- [x] `RATELIMIT.CHECK key limit window_ms` — check if under limit, increment counter
- [x] `RATELIMIT.GET key` — get current count and remaining
- [x] `RATELIMIT.RESET key` — reset counter
- [x] Sliding window algorithm (more accurate than fixed window)
- [x] Token bucket variant: `RATELIMIT.ACQUIRE key rate capacity`
- [x] Lua-free atomic rate limiting (single command, no race conditions)

### B9: Observability

Built-in monitoring beyond INFO:

- [x] `GET /metrics` — Prometheus metrics (commands_processed, connections, memory, keyspace_hits/misses, latency histograms) — *no latency histograms*
- [x] `--metrics-port 9090` or combined with HTTP API — *combined with HTTP port*
- [ ] Per-command latency tracking (p50, p95, p99) — *count/total/min/max only; no percentiles*
- [x] Slow command log with configurable threshold
- [ ] Connection tracking (per-client command count, bytes in/out) — *not implemented*
- [ ] Real-time MONITOR streaming via WebSocket — *not implemented*

### B10: Data Compression

Transparent compression for large values:

- [ ] Auto-compress values above configurable threshold (default 1KB) — *codec exists but never applied to writes*
- [ ] LZ4 compression (fast, good ratio for typical workloads) — *codec in src/compression.rs, not wired*
- [x] `--compression-threshold 1024` config
- [ ] `--compression-algorithm lz4|zstd|none` — *not implemented*
- [ ] Transparent to clients (decompress on read, compress on write) — *not wired*
- [x] MEMORY USAGE reports compressed vs uncompressed size — *reports original size for compressed values*
- [ ] Skip compression for values that don't compress well (< 10% savings) — *not implemented*

---

## Implementation Priority

### Tier 1 — High Impact, Achievable Now
1. **A1**: Missing command registrations (1 day)
2. **A2**: RESP3 protocol (3 days)
3. **A3**: Blocking operations (3 days)
4. **A9**: LFU eviction (1 day)
5. **B5**: HTTP/REST API + Prometheus metrics (2 days)
6. **B6**: Built-in TLS (1 day)

### Tier 2 — Important for Production Use
7. **A4**: Lua scripting (5 days)
8. **A6**: Full ACL system (3 days)
9. **A7**: Persistence hardening (3 days)
10. **A12**: Keyspace notifications (1 day)
11. **B9**: Observability / metrics (2 days)
12. **B10**: Data compression (2 days)

### Tier 3 — Competitive Differentiators
13. **B1**: Native JSON data type (3 days)
14. **B2**: Probabilistic data structures (3 days)
15. **B3**: Time series data type (3 days)
16. **B4**: Vector similarity search (5 days)
17. **B8**: Built-in rate limiting (1 day)
18. **B7**: Multi-tenancy (2 days)

### Tier 4 — Enterprise / Scale
19. **A10**: Replication (10 days)
20. **A11**: Cluster mode (15 days)
21. **A14**: Module / plugin system (5 days)
22. **A8**: Compact memory encodings (5 days)
23. **A5**: Redis Functions (2 days)
24. **A13**: Client-side caching (2 days)

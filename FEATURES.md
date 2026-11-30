# rCache compatibility matrix

How rCache compares with Redis 7.2 / Valkey 8. Status values:

- **Yes** — implemented and tested
- **Partial** — implemented with the limitation noted
- **Accepted** — the command is recognised for client compatibility but has no effect yet
- **No** — not implemented

The full list of recognised commands is generated from the source on the
[command reference](https://zerosandonesllc.github.io/rCache/commands.html).

## Protocol and connections

| Feature | rCache | Notes |
|---|---|---|
| RESP2 | Yes | |
| RESP3 (`HELLO 3`) | Yes | Redis 7 reply shapes: maps, sets, doubles, `[member, score]` pairs, verbatim `INFO` |
| Pipelining | Yes | |
| `AUTH` / `HELLO AUTH` | Yes | Per-IP backoff on failed attempts |
| Protected mode | Yes | |
| TLS | Yes | rustls; client certificate authentication not yet supported |
| `CLIENT TRACKING` | Partial | `ON`/`OFF` with invalidation; `BCAST`, `OPTIN`, `OPTOUT`, `REDIRECT` not yet supported |
| `CLIENT UNBLOCK` | Yes | |
| `MONITOR` | Yes | Admin commands skipped, secrets redacted |
| `CLIENT PAUSE` | No | |

## Data types

| Feature | rCache | Notes |
|---|---|---|
| Strings | Yes | All `SET` options (incl. `IFEQ`/`IFNE`), `GETEX`, `LCS`, `MSETEX`, `INCREX`, `DELEX`, `DELIFEQ` |
| Lists | Yes | |
| Sets | Yes | `SISMEMBER ... XX` |
| Hashes | Yes | |
| Sorted sets | Yes | `ZRANGE` family `XX` |
| Streams and consumer groups | Yes | `XDELEX`, `XACKDEL`, `XREAD ... +`; pending entries are not persisted |
| Bitmaps and `BITFIELD` | Yes | |
| HyperLogLog | Yes | Dense encoding only |
| Geospatial | Yes | `GEOSEARCH ... BYPOLYGON` |
| Per-field hash expiration | Yes | `HSETEX`, `HGETEX`, `HGETDEL`, `HEXPIRE` family, `HPERSIST`, `HTTL` family; active expiry, AOF/RDB/`DUMP` |
| Path hashes (Valkey 9.2 `PH*`) | Yes | All 12 commands; `pathhash` type, encoding, ACL category and `p` notification class; RDB type 23 / `DUMP` version 81 as in Valkey |
| Compact encodings (listpack, intset) | No | `OBJECT ENCODING` reports Redis names |

## Blocking commands

| Feature | rCache | Notes |
|---|---|---|
| `BLPOP`, `BRPOP`, `BLMOVE`, `BRPOPLPUSH`, `BLMPOP` | Yes | |
| `BZPOPMIN`, `BZPOPMAX`, `BZMPOP` | Yes | |
| `XREAD BLOCK`, `XREADGROUP BLOCK` | Yes | |
| Wake-up order with several waiters | Partial | Each element reaches exactly one client; order is not strictly FIFO |

## Transactions and scripting

| Feature | rCache | Notes |
|---|---|---|
| `MULTI` / `EXEC` / `DISCARD` / `WATCH` | Yes | |
| `EVAL`, `EVALSHA`, `EVAL_RO`, `EVALSHA_RO` | Yes | Lua 5.4 sandbox |
| `SCRIPT LOAD` / `EXISTS` / `FLUSH` | Yes | |
| `SCRIPT KILL`, `lua-time-limit` | No | |
| `FUNCTION LOAD` / `LIST` / `DELETE` / `FLUSH`, `FCALL` | Yes | Persisted in the AOF, not in RDB |
| `FUNCTION DUMP` / `RESTORE` | No | |

## Persistence

| Feature | rCache | Notes |
|---|---|---|
| RDB snapshots (`SAVE`, `BGSAVE`) | Yes | rCache-specific encoding with CRC64 |
| Load RDB files from Redis | No | |
| Append-only file | Yes | Replays through the command handlers; absolute expiries; atomic `MULTI` blocks; truncated tail tolerated |
| `appendfsync always` / `everysec` / `no` | Yes | |
| `BGREWRITEAOF` | Yes | Runs synchronously |
| `WAITAOF` | Yes | Replica acknowledgements are always 0 |
| Automatic snapshots (`save` directive) | No | |
| Multi-part AOF, RDB preamble | No | |
| `DUMP` / `RESTORE` | Yes | Payloads portable between rCache instances only |

## Memory and eviction

| Feature | rCache | Notes |
|---|---|---|
| `maxmemory` | Yes | |
| LRU, LFU, random and TTL policies | Yes | All eight Redis policies |
| `OBJECT FREQ`, `OBJECT IDLETIME` | Yes | |
| Transparent compression | No | Flags are parsed but compression is not applied |

## Security

| Feature | rCache | Notes |
|---|---|---|
| ACL users, passwords (SHA-256) | Yes | `>pass`, `#hash`, `<pass`, `!hash`, `nopass`, `resetpass` |
| Command and category permissions | Yes | All Redis 7.2 categories, applied in order; subcommand rules (`-config\|set`, `+client\|id`) and first-arg rules (`+select\|0`) |
| Key patterns `~pattern` | Yes | Every key of a command is checked, using Redis's key specs |
| Read/write key patterns `%R~` / `%W~` | Yes | |
| Channel patterns `&pattern` | Yes | `PSUBSCRIBE` patterns must be granted literally; `acl-pubsub-default` |
| Selectors `(...)`, `clearselectors` | Yes | |
| `ACL GETUSER` / `LIST` canonical rules | Yes | Same rule strings as Redis |
| `ACL LOG`, `ACL DRYRUN`, `ACL SAVE` / `LOAD`, ACL file | Yes | `--aclfile`, `--user` |
| Disconnecting clients of deleted users / revoked channels | Yes | |
| Categories of rCache-only commands | Yes | `@json`, `@bloom`, `@cms`, `@topk`, `@ratelimit` plus `@read`/`@write`/`@fast`/`@slow` |

## Replication and cluster

| Feature | rCache | Notes |
|---|---|---|
| `REPLICAOF`, `PSYNC`, `WAIT` | Accepted | Replication is on the roadmap |
| `ROLE` | Partial | Always reports a primary with no replicas |
| `MIGRATE` | Yes | Between rCache instances |
| Cluster mode, `CLUSTER` slot management | No | `CLUSTER KEYSLOT`, `INFO`, `NODES`, `SLOTS` answer for a single node |
| Sharded pub/sub (`SSUBSCRIBE`, `SUNSUBSCRIBE`, `SPUBLISH`, `PUBSUB SHARDCHANNELS/SHARDNUMSUB`) | Yes | Single node: shard channels are their own namespace, delivered as `smessage` |

## Beyond Redis

| Feature | rCache | Notes |
|---|---|---|
| JSON (`JSON.*`) | Yes | Simple paths (`$.a.b`, `[N]`); no wildcards or filters |
| Bloom filters (`BF.*`) | Yes | |
| Count-Min Sketch (`CMS.*`) | Yes | |
| Top-K (`TOPK.*`) | Yes | |
| Cuckoo filters (`CF.*`) | No | |
| Rate limiting (`RATELIMIT.*`) | Yes | Sliding window and token bucket |
| HTTP API and Prometheus metrics | Yes | No CORS headers |
| Keyspace notifications | Yes | All Redis 7.2 classes (`KEg$lshzxetmdnA`); module (`d`) events are never emitted |
| Namespaces (`NAMESPACE`) | Accepted | Does not isolate keys yet |
| Time series (`TS.*`), vector search (`VEC.*`) | No | Planned |

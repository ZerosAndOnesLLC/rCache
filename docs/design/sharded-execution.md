# Sharded (shared-nothing) command execution

Status: **proposal, for review**. Nothing here is implemented yet.

## 1. Why

After the hot-path work in 0.12.x (see CHANGELOG), rCache runs every command
under one store lock, like Valkey runs every command on its main thread. The
connection threads parse requests and write replies in parallel, but command
execution is serial, so throughput is capped by what one core can execute:

| 50 clients, `--threads 4` load generator (this machine, 24 cores, `scripts/bench/bench.sh`) | rCache | Valkey | Valkey `--io-threads 4` |
|---|---|---|---|
| GET/SET, no pipeline | 333k | 136-139k | 500-545k |
| GET/SET, pipeline 16 | 800-890k | 1.09-1.26M | 2.0-2.7M |

Pipelined, the serialized section is now essentially the command itself plus
per-command bookkeeping (~1.1-1.3 µs); one core cannot go much further, whatever
the number of connection threads. Valkey hits the same wall: its io-threads
move I/O (and, since Valkey 8, part of command preparation) off the main
thread, but execution stays on one core, which it runs leaner than rCache
does today (~0.4 µs per pipelined GET with io-threads).

To scale with cores, the keyspace has to be split so that independent
commands run in parallel on different cores without sharing memory: a
shard-per-core, shared-nothing design (the model of Dragonfly, Seastar/ScyllaDB
and KeyDB's later work). This document proposes how to get there in rCache
without giving up Valkey semantics where clients can observe them, and how to
keep the Valkey test suite as the arbiter.

Non-goals: cluster mode (multiple processes/hosts), changing the wire
protocol, changing persistence file formats.

## 2. Overview

```
            accept (SO_REUSEPORT or round-robin hand-off)
                 |
   +-------------+--------------+---------- ... ---+
   | thread 0     | thread 1     | thread 2         |  one thread per core
   | connections  | connections  | connections      |  (I/O + coordination)
   | shard 0      | shard 1      | shard 2          |  (data + execution)
   +--------------+--------------+------------------+
          \______ lock-free queues between every pair of threads _____/
```

- **N shards**, N = number of cores by default (`--shards N`; `--shards 1`
  is exactly today's single-lock behaviour and stays supported).
- Each shard owns a disjoint part of **every** database (all 16 DBs exist in
  every shard): its own `Database` structures (keyspace, expires, LRU/LFU,
  versions, blocked-key table, tracking table, snapshot state).
- **One thread per shard**, which also serves connections. A connection is
  pinned to the thread that accepted it; that thread is the **coordinator**
  for the connection's commands.
- Execution on a shard is single-threaded and lock-free: a shard's data is
  only ever touched by its own thread. Other threads ask it to do things by
  sending it messages (**hops**) on lock-free MPSC queues; replies come back
  the same way.
- Global state (pub/sub registry, ACL users, config, client registry,
  script cache source of truth, stats) stays shared but read-mostly, with
  per-thread caches or atomics, as Part 1 already did for config and stats.

## 3. Key to shard routing

`shard = SLOT_TO_SHARD[crc16(hashtag(key)) & 16383]`.

- Using Valkey's slot function (CRC16 of the key, or of the `{hash tag}` part)
  gives users the same tool cluster users have to co-locate keys: keys with
  the same hash tag are always on the same shard, so multi-key commands on
  them stay single-shard (fast path). rCache already computes slots for
  `CLUSTER KEYSLOT`.
- The 16384-entry slot table (not `hash % N`) keeps the door open for
  changing N at restart without rehashing the meaning of keys, and for a
  future cluster mode.
- Commands without keys (PING, INFO, CONFIG, ...) run on the coordinator.

The key position of every command is already known from the command table
(`command_info::get_keys`, the same key specs `COMMAND GETKEYS` uses), so the
coordinator can route before execution.

## 4. Execution paths

### 4.1 Single-shard commands (the fast path)

The coordinator parses the command, computes the key's shard and:

- **local shard**: executes it directly, inline, with no synchronization at
  all (the shard's data belongs to this thread);
- **remote shard**: appends a hop `(connection id, command, reply slot)` to
  the owner's queue. The owner executes hops between its own connections'
  commands and posts the serialized reply back.

Pipelines are the common case for throughput: the coordinator splits one read
buffer's commands by shard, sends **one batch per shard**, and reassembles the
replies in request order (a per-connection reply ring indexed by request
sequence). Per-client order of execution is preserved because a client's
commands on one shard arrive in one queue in order, and commands of the same
client on different shards touch different keys, so their relative order is
not observable, except through cross-key effects, which are handled as
multi-shard commands (below) or by draining (4.4).

With random keys and N shards, (N-1)/N commands hop. A hop is a queue push and
a later pop by a thread that is already running (no wake-up while it is busy;
an `eventfd` wake-up only when it was idle): ~0.2-0.5 µs per batch, amortized
over the batch when pipelined.

### 4.2 Multi-key commands on several shards

MGET, MSET, DEL, UNLINK, EXISTS, TOUCH, and the `*STORE`/move commands
(SUNIONSTORE, ZINTERSTORE, SORT ... STORE, RENAME, COPY, SMOVE, LMOVE, ...)
must stay atomic: no other client may observe a partial MSET or a RENAME in
between. They run as **transactions** (the mechanism also used for MULTI/EXEC
and scripts):

1. **Schedule**: the coordinator takes a transaction id from a global atomic
   counter and sends a *schedule* hop to every involved shard. Each shard
   records, in an intent-lock table keyed by key (VLL: very lightweight
   locking, as in Dragonfly), that this txid holds those keys (shared for
   read-only keys, exclusive otherwise). Hops of later transactions or plain
   commands that touch a locked key wait in a per-key queue; everything else
   keeps running. Ordering by txid makes the schedule deadlock-free.
2. **Execute** in one or more hops: e.g. SUNIONSTORE reads the sources on
   their shards (hop 1, results shipped to the coordinator) and writes the
   destination on its shard (hop 2). MSET/DEL need a single hop per shard.
3. **Conclude**: release the intents; waiting work on those keys resumes in
   arrival order.

Commands whose keys all fall on one shard skip all of this (one hop, executed
atomically by the single-threaded shard).

### 4.3 Global commands

FLUSHALL, FLUSHDB, SWAPDB, DEBUG RELOAD, SAVE, BGSAVE start, CONFIG SET of
settings that change shard state, SCRIPT FLUSH, FUNCTION RESTORE/FLUSH and
scripts that need it (4.6) take **all shards** in one transaction (a barrier:
every shard stops at the same txid). Rare, so their cost does not matter.

Commands that only read everything (DBSIZE, KEYS, SCAN, RANDOMKEY, INFO
keyspace, MEMORY STATS) fan out without locking and merge results. SCAN's
cursor encodes `(shard, shard cursor)` so iteration is resumable and keeps
SCAN's guarantees (each shard's cursor keeps them for its part).

### 4.4 Ordering a client can observe

Valkey runs one command at a time, globally. Shards give a weaker but
sufficient guarantee:

- per key: a total order (all writes to a key go through one thread);
- per client: its commands take effect in the order sent: to the same shard
  they are queued in order; when a client's next command goes to a different
  shard than an earlier, not yet completed one, the coordinator only
  dispatches it once the earlier hop has been *acknowledged as applied*
  if the two commands could interact (the later one reads what the earlier
  wrote through another key: only possible via multi-key commands and
  scripts, which are transactions anyway). For plain single-key pipelines
  the coordinator does not wait;
- transactions (multi-key commands, MULTI/EXEC, scripts) are serializable
  in txid order with each other and with the single-key commands they
  overlap.

What changes: two clients writing *different keys* concurrently no longer
have a single global order. No client can tell without a cross-key read,
which is a transaction. The places this does show are keyspace notifications
and MONITOR across clients (4.8, 4.10).

### 4.5 MULTI / EXEC / WATCH

- Queuing is coordinator-local, as today.
- EXEC computes the key set of all queued commands. One shard: the whole
  transaction is one hop. Several shards: a transaction scheduled with
  exclusive intents on all keys, executed as one hop per shard where the
  commands are independent per shard, or hop by hop in queue order when a
  queued command needs results of another shard (e.g. a RENAME across
  shards). A queued command without key information (FLUSHALL, EVAL without
  keys, ...) makes EXEC a global transaction.
- WATCH: versions live in the owning shard (the per-key version map of today,
  enabled while some client watches, as since 0.12.x). WATCH is a hop that
  reads the versions; EXEC's schedule hop checks them under the intents
  before executing, so check and execute are atomic.

### 4.6 Lua scripts and functions

Each shard thread has its own Lua VM (scripts and function libraries are
loaded into every VM: SCRIPT LOAD / FUNCTION LOAD / EVAL of a new body is
broadcast; the cache's source of truth is shared and copy-on-write).

- **Declared keys on one shard** and the script/function is flagged as only
  touching declared keys (`#!lua flags=...` without `allow-cross-slot-keys`,
  or a server option asserting it): the script runs on that shard, inline,
  like a single-shard command. This is the scalable path and matches what
  cluster-ready scripts already do.
- Otherwise (keys on several shards, undeclared key access allowed as in
  standalone Valkey): the script runs as a **global** transaction. That keeps
  exact Valkey semantics, at today's single-core speed for those scripts.
- A script running long (busy-reply-threshold) only blocks the shards it
  holds; SCRIPT KILL / FUNCTION KILL / SHUTDOWN NOSAVE reach it through the
  coordinator as today (the kill flag is shared).

### 4.7 Blocking commands and fairness

Blocked clients are registered in the owning shard of each key they wait
on, in a per-key FIFO (as `BlockingRegistry` keeps today, but per shard).

- After a command makes a key ready, the shard serves the clients blocked on
  it **before executing its next queued work**: it runs the blocked client's
  pop itself and posts the reply to the client's coordinator. This is
  Valkey's `handleClientsBlockedOnKeys` order, and it removes today's
  serve-woken-clients gate (`wait_for_served`), which exists only because the
  woken client has to come back for the lock.
- A client blocked on keys of several shards has one block record with an
  atomic "served" flag; the first shard that can serve it claims the record
  (compare-and-swap) and serves it; the others drop their entries. FIFO
  fairness holds per key, as in Valkey.
- BLMOVE / BRPOPLPUSH with source and destination on different shards: the
  source shard pops under an intent on the destination (a two-hop
  transaction scheduled on wake-up).
- Timeouts and CLIENT UNBLOCK are coordinator-side, then a hop to remove the
  registrations.

### 4.8 Pub/Sub

Channels are not keys. The subscription registry stays global but becomes
read-mostly: an immutable snapshot (an `Arc` of the channel map) swapped on
(un)subscribe, so PUBLISH from any thread reads it without locking and pushes
the message into each subscriber's outbox queue (as today's `Outbox`).
Messages from one publisher to one subscriber stay in order. SSUBSCRIBE /
SPUBLISH map shard channels to slots like keys, so they could later be
owned by shards.

### 4.9 Keyspace notifications

Generated by the shard executing the write, delivered through the pub/sub
path. Per key, the order is the key's write order. Between keys on different
shards there is no global order unless the writes were ordered by one client
(per-client order is kept) or by a transaction. The Valkey tests subscribe and
then issue writes from one client, so they observe the order they expect.

### 4.10 MONITOR

The coordinator feeds MONITOR at dispatch, as today, so one client's commands
appear in order. Lines of different clients interleave by dispatch time
(Valkey's order is execution order). A global sequence per dispatched line
keeps the stream totally ordered.

### 4.11 Client-side caching (CLIENT TRACKING)

The tracking table (key -> clients that read it) is per shard, filled by the
shard that served the read. A write invalidates on that shard and posts the
invalidation to each tracking client's coordinator (or redirect target). For
the client's own command, the invalidations travel back with the reply, so
"invalidation before the reply" (eviction ahead of the command) and "after
the reply" are preserved. BCAST prefixes are broadcast to all shards (small,
rare). The tracking table size limit is enforced per shard
(`tracking-table-max-keys / N`).

### 4.12 Persistence

**AOF.** The AOF must replay to the same data. Commands on different keys
commute, so only per-key order and transaction atomicity matter:

- Stage 1 (simple): one AOF writer thread; shards append entries to a
  lock-free queue stamped with a global sequence number (one atomic increment
  per *batch* of a shard's work, the txid for transactions, which are logged
  as MULTI/EXEC blocks). The writer merges by sequence. The file format and
  `valkey-check-aof` compatibility are unchanged.
- Stage 2: one AOF per shard (Valkey 7 already uses a multi-part AOF with a
  manifest), replayed in parallel; transactions carry their txid in every
  involved shard's file and replay joins them. WAITAOF tracks a per-shard
  offset vector.

**RDB / forkless BGSAVE.** The forkless save (0.12.x) already walks a database
in batches with key-granularity copy-on-write. Sharded:

- the snapshot point is a global barrier (a transaction on all shards that
  only records the snapshot point: every shard starts its `DbSnapshot` at the
  same txid);
- each shard walks its own partition on its own thread (parallel
  serialization), and copy-on-write stays shard-local;
- a writer task appends the shards' chunks to the file. RDB allows several
  `SELECTDB` sections for the same database, so chunks of a database from
  different shards can follow each other, each opened with `SELECTDB`.

Loading (RDB and AOF) routes each key to its shard; RDB loading can run one
reader feeding N shard queues in parallel.

### 4.13 Expiry and eviction

- Lazy expiry is shard-local. Active expiry runs on every shard's thread with
  the same algorithm and per-shard effort budget (hz, active-expire-effort).
- Memory: `used_memory` stays the allocator's exact count (src/memory.rs).
  The single global atomic it uses today would be contended by N threads
  allocating; it becomes per-thread counters folded into the global total
  every 64 KB of change (exact on read: INFO sums the per-thread deltas).
- Eviction: when the total is over `maxmemory`, each shard evicts from its own
  sample pool. The overage is split between shards in proportion to their
  memory, so the eviction policy's approximation (sampling) is preserved per
  shard. The refusal of DENYOOM commands checks the global total at the
  coordinator, as today.

### 4.14 SELECT, SWAPDB, FLUSHALL, DBSIZE, INFO keyspace

SELECT is connection state (sent with every hop). SWAPDB, FLUSHDB and
FLUSHALL are global transactions; each shard swaps/flushes its partitions,
so the result is atomic. DBSIZE, INFO keyspace and RANDOMKEY fan out.

### 4.15 CLIENT PAUSE, CLIENT KILL, admission

CLIENT PAUSE is already a global atomic flag (0.12.x); coordinators check it
before dispatching (WRITE pauses only writes, as today), and shards pause
active expiry and eviction. Client registry operations (CLIENT LIST/KILL,
maxmemory-clients) stay on the shared registry.

## 5. Keeping semantics honest

- `--shards 1` must remain bit-for-bit today's behaviour; the Valkey suite
  gate (`scripts/redis-suite`) runs with the default and with `--shards 1`.
- The suite also runs with N shards and with a debug routing mode that puts
  **every key on a different shard than its neighbours**
  (`DEBUG SHARD-ROUTING spread`), so multi-key commands, transactions,
  scripts and blocking commands always take their cross-shard paths in the
  existing tests (list/set/zset/stream/multi/scripting/blocking units).
- Tests that assume a global order across independent clients (if any
  appear) are reviewed one by one and listed in the compatibility notes,
  rather than silently skipped.
- New tests: a linearizability checker (per key, Jepsen/Porcupine style) under
  concurrent random workloads across shards; atomicity checks for MSET/RENAME
  seen by concurrent readers; BLPOP fairness across shards; AOF replay and
  BGSAVE equivalence under concurrent writes.

## 6. Incremental migration plan

Each step ships separately, keeps the suite green, and is benchmarked.

1. **Routing + partitioned store, still one lock.** `Store` holds N
   partitions per database; every key access routes by slot. Commands that
   iterate (SCAN, KEYS, RANDOMKEY, DBSIZE, eviction sampling, expiry cycle,
   snapshot walk) iterate partitions. No behaviour change; the suite must be
   identical. Measures the routing overhead (expected < 2%).
2. **One lock per shard (lock striping), same threads.** Single-shard
   commands lock only their shard; multi-shard commands lock their shards in
   index order (deadlock-free); global commands lock all. The connection
   threads stay as they are (tokio). This is the first real scaling step: it
   needs the shard-local tables of section 4 (blocking, tracking, versions,
   notifications buffers) but no message passing. Pipeline batches hold the
   locks of the shards they touch.
3. **Shard threads and hops.** Pin connections to threads, make shard data
   thread-owned, replace locks by hops and the VLL scheduler for
   transactions. Per-shard Lua VMs. Removes lock contention and cache-line
   bouncing of step 2.
4. **Parallel persistence.** Per-shard snapshot walkers, multi-part AOF per
   shard, parallel load.
5. **Defaults.** `--shards` defaults to the core count once the suite and
   the stress tests are equally green with N shards.

## 7. Expected gains

Per command on one core, execution costs ~1.3 µs today (pipelined SET/GET,
~750k ops/s with all bookkeeping). With shards:

- **Single-key workloads, pipelined, many connections**: near-linear in
  shards until the load generator or the loopback/NIC saturates. Each hop
  adds ~0.2-0.5 µs amortized per batch, so a shard executes ~1.5-2 µs of work
  per remote command: about 0.5-0.6M ops/s per core, or **~4-6M ops/s on 8-12
  cores**, i.e. 2-3x Valkey with io-threads (2.0-2.7M on this machine,
  bounded by its single execution thread). Dragonfly reports the same order of magnitude
  on comparable hardware.
- **Non-pipelined, many connections**: bounded by syscalls and wake-ups per
  request; spreading connections over N independent threads without a
  shared lock removes the spin-waiting of the current design. On this
  machine the load generator itself saturates around 350-550k; on real
  hardware with several client hosts, expect throughput to grow with cores
  where Valkey's stays at one execution thread.
- **Step 2 alone** (lock striping): the serial section becomes per shard;
  with 4-8 connection threads and random keys, contention drops by ~N, so
  ~2-3x today's pipelined throughput before cache-line bouncing on the shard
  locks dominates.
- **Multi-key commands, MULTI/EXEC, scripts**: single-shard ones (hash tags,
  or by luck) scale like single-key commands. Cross-shard ones pay the
  schedule hop (~1-2 µs extra) and serialize on their keys; global ones
  (FLUSHALL, undeclared-key scripts) run at today's single-core speed. Users
  who need scale for scripts use hash tags and declared keys, as in cluster
  mode.
- **Latency**: p99 improves under load because a command waits only for
  work on its own shard, not for every other client's command.

## 8. Risks and open questions

- Effort: section 4 touches every subsystem that assumes one `Store`
  (blocking, tracking, notifications, AOF, snapshot, eviction, scripts).
  Steps 1-2 are tractable refactors; step 3 is a rewrite of the connection
  and execution layer.
- Memory: N Lua VMs and N sets of 16 databases (small when empty); per-shard
  hash tables have the same total size.
- Skew: a hot key or hot hash tag saturates one shard. Hot-key detection
  (HOTKEYS) is already there to diagnose it.
- `--shards 1` vs N must not diverge in features; the debug spread routing in
  the suite is what keeps the cross-shard paths tested.

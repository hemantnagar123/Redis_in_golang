# Redis-in-golang

A Redis-inspired in-memory data store written from scratch in Go, built to learn — deliberately, not incidentally — concurrent programming, network protocol design, replication, and storage engine internals.

It implements RESP, AOF persistence, master–replica replication, transactions, Pub/Sub, streams, several data structures, and `maxmemory`/LRU eviction, without depending on any Redis server or Redis client library. It speaks real RESP, so the actual `redis-cli` connects to it.

This is a learning project, not a production Redis replacement — see [Known Limitations](#known-limitations--what-id-build-next) below for the honest version of that sentence.

---

## Architecture

```mermaid
flowchart TB
    subgraph Clients
        C1["redis-cli / client"]
        C2["replica node"]
    end

    C1 -->|"TCP, RESP"| Listener["TCP Listener<br/>cmd/server/main.go"]
    Listener -->|"go HandleConnection<br/>one goroutine per conn"| Client["client.go<br/>per-connection state:<br/>MULTI queue, WATCH set,<br/>auth, pub/sub subs"]

    Client --> Handler["handler.go<br/>HandleCommand<br/>command dispatch"]

    Handler --> Store[("store.go<br/>single sync.RWMutex<br/>map of string to Item")]
    Store --> Eviction["eviction.go<br/>LRU list + maxmemory<br/>accounting"]
    Handler --> AOF["persistence/aof.go<br/>append-only log"]
    Handler --> Broker["pubsub.go<br/>channel to conns"]
    Handler -->|"on write"| ReplMgr["replication manager<br/>async propagation"]

    ReplMgr -->|"PSYNC full resync +<br/>streamed writes"| C2
    AOF -.->|"replay on boot"| Store
```

**Request path for a write (e.g. `SET`):** connection goroutine reads a RESP frame → `HandleCommand` dispatches on the verb → `Store.Set` takes the global write lock, updates `data`, bumps the key's version counter (for `WATCH`), and updates LRU/memory accounting → the command is appended to the AOF → if this node is a master, the same tokens are pushed to every connected replica.

**Concurrency model:** one goroutine per client connection (`net.Listener.Accept` loop in `main.go`), all of them contending on a single `sync.RWMutex` inside `Store`. Reads take `RLock`, writes take `Lock`. Blocking commands (`BLPOP`, `XREAD BLOCK`) don't hold the lock while waiting — they register a channel and block on that instead, so one slow blocking client can't stall the rest of the server.

**This single global mutex is the main real bottleneck** — every command in the system currently serializes on it, so throughput doesn't scale past what one core's worth of lock contention allows. See [Known Limitations](#known-limitations--what-id-build-next) for what sharding it would look like.

More detail (replication handshake, RESP framing, eviction internals) lives in [`docs/architecture.md`](docs/architecture.md) and [`docs/protocol.md`](docs/protocol.md).

---

## Quick Demo

```redis
> SET active_users 100
OK

> INCR active_users
(integer) 101

> EXPIRE active_users 60
(integer) 1

> TTL active_users
(integer) 60

> XADD system_logs * level WARN message "CPU spike"
"1719403200000-0"

> SUBSCRIBE alerts
*3
$9
subscribe
$6
alerts
:1
```

**`maxmemory` / eviction, demoed end-to-end:** start the server with a deliberately tiny budget and watch it evict the least-recently-used keys instead of growing forever:

```bash
$ go run cmd/server/main.go --maxmemory 300
```

```redis
# write 20 keys against a 300-byte budget
> DBSIZE
(integer) 4                     # most got evicted, not stored

> MEMORY STATS
used_memory:272
maxmemory:300
maxmemory_policy:allkeys-lru
evicted_keys:16

> GET key0                      # oldest write - evicted
(nil)

> GET key19                     # most recently written - survived
"xxxxxxxxxxxxxxxxxxxx"
```

---

## How to Run

Compile and run the server using the standard Go toolchain — zero external dependencies, so `go run` is all you need.

**Start the master server (default port 6379):**

```bash
go run cmd/server/main.go
```

**Start with a memory cap (evicts least-recently-used keys past this many bytes; accepts plain bytes or `kb`/`mb`/`gb` suffixes):**

```bash
go run cmd/server/main.go --maxmemory 100mb
```

**Start a replica syncing from localhost:6379:**

```bash
go run cmd/server/main.go --port 6380 --replicaof "localhost 6379"
```

**Connect with the official Redis CLI** (this really is a RESP-speaking server, not a look-alike):

```bash
redis-cli -p 6379
```

---

## Running the Tests

```bash
go test ./... -v
```

Coverage is intentionally honest about what it checks: core commands (`PING`, `SET`/`GET`, `INCR`, `DEL`, `TYPE`), TTL/expiry behavior, `maxmemory`/LRU eviction under a tight budget, and the sequential batch executor `EXEC` uses. It does **not** cover the full `MULTI`/`WATCH`/`EXEC` client state machine, replication, or Pub/Sub end-to-end — those live in `client.go` and are driven by real socket I/O rather than the single-process `HandleCommand` entry point the tests call directly. Exercising those properly needs a socket-level test harness, which is on the roadmap below rather than something I've faked coverage for.

---

## Supported Features & Commands

The honest matrix of every subsystem and command implemented, exactly as they function in this codebase.

### Basic Interaction

* **`PING`** — returns PONG to verify the server is running.
* **`ECHO`** — returns the exact string provided.
* **`TYPE`** — returns the key's data structure type (`string`, `list`, `stream`, `zset`, `geo`, or `none`).
* **`DBSIZE`** — returns the number of live keys.

### Strings

* **`SET`** — stores a string, supporting `EX` (seconds) / `PX` (milliseconds) expiration.
* **`GET`** — retrieves a string, nil if missing or expired.
* **`INCR`** — atomically increments an integer-valued string.

### Keyspace & Memory Management

* **`DEL`** — deletes one or more keys, returns the count actually removed.
* **`EXPIRE`** — sets a TTL (seconds) on any existing key, regardless of type.
* **`TTL`** — remaining seconds on a key (`-1` no expiry, `-2` missing).
* **`MEMORY USAGE <key>`** — approximate byte footprint of one key.
* **`MEMORY STATS`** / **`INFO MEMORY`** — `used_memory`, `maxmemory`, `maxmemory_policy`, `evicted_keys`.
* **`--maxmemory` (startup flag)** — enables `allkeys-lru` eviction at the given byte budget (`0`/unset = unlimited). See [Architecture](#architecture) for how recency is tracked. Memory accounting is a heuristic sum of key/value byte lengths, not real process RSS — Go doesn't expose per-object allocator introspection the way Redis's jemalloc integration does, so this is explicitly an approximation, documented as such in `eviction.go`.

### Lists

* **`LPUSH` / `RPUSH`** — insert at head or tail.
* **`LRANGE`** — 0-indexed range query.
* **`LLEN`** — list length.
* **`BLPOP`** — pop, or block the connection until an element arrives or timeout.

### Streams

* **`XADD`** — append an entry, auto-generating an ID on `*`.
* **`XRANGE`** — query entries between a start and end ID.
* **`XREAD`** — read new stream entries, with optional blocking.

### Sorted Sets (ZSets)

* **`ZADD`** — add/update members with a float score.
* **`ZSCORE`** — score of a specific member.
* **`ZRANGE`** — members ordered by score, with `WITHSCORES`.

### Geospatial

* **`GEOADD`** — store longitude/latitude for a member.
* **`GEOPOS`** — retrieve stored coordinates.
* **`GEODIST`** — haversine distance between two members (`m`/`km`/`ft`/`mi`).

### Transactions & Optimistic Locking

* **`MULTI`** — start queuing commands.
* **`EXEC`** — run the queue, aborting if a watched key changed since `WATCH`.
* **`DISCARD`** — drop the queue.
* **`WATCH` / `UNWATCH`** — mark keys to detect concurrent modification via per-key version counters.

### Pub/Sub

* **`SUBSCRIBE`** / **`UNSUBSCRIBE`** — join/leave a channel's broadcast list.
* **`PUBLISH`** — push a message to every subscriber of a channel.

### Authentication (ACL)

* **`AUTH`** — validates username/password (constant-time comparison) to unlock a connection.
* **`ACL WHOAMI`** — returns the authenticated username.

### Replication & Persistence

* **`INFO REPLICATION`** — role and byte-offset of this node.
* **`REPLCONF` / `PSYNC`** — replica handshake and full-resync request.
* **AOF engine** — every mutating command is appended to `database.aof` on disk and replayed on boot, before `maxmemory` eviction is enabled (so a restart never evicts data while restoring known-good state).

---

## Known Limitations & What I'd Build Next

Listed here on purpose rather than left for someone to discover:

* **Single global mutex.** Every command — read or write, on any key — contends on one `sync.RWMutex`. It's correct, but it's the ceiling on throughput. The next step would be sharding the keyspace across N `Store` instances via consistent hashing, matching how Redis Cluster's hash slots work conceptually.
* **One eviction policy.** Only `allkeys-lru` is implemented. Real Redis also offers `noeviction`, `volatile-lru`, `allkeys-lfu`, etc. — picking `allkeys-lru` was a deliberate choice to demonstrate the core recency-list data structure rather than build out every policy variant.
* **Approximate memory accounting**, not exact — see the note under `--maxmemory` above.
* **Single node.** No clustering, no sharding, no automatic failover — replication is one master to N replicas, not a self-healing cluster.
* **No RDB binary snapshotting** — persistence is AOF-only (replay the full command log on boot). That's a reasonable trade for a learning project but means boot time grows with the log rather than staying flat like a binary snapshot would.
* **Socket-level test coverage is thin.** Unit tests cover the command layer directly; `MULTI`/`WATCH`/`EXEC`, replication, and Pub/Sub are driven by real TCP I/O in `client.go` and don't yet have integration tests that open real sockets end-to-end.

---

## Project Layout

```
cmd/server/          entry point: flag parsing, AOF bootstrap, listener loop
internal/server/      TCP handling, per-connection state, command dispatch
internal/store/       the data engine: types, eviction/LRU, all data-structure ops
internal/resp/        RESP protocol encode/decode
internal/persistence/ AOF write-ahead log
internal/replication/ master/replica handshake and sync
internal/pubsub/      channel subscription broker
internal/auth/        ACL/password checking
internal/config/      CLI flag parsing
docs/                 architecture and protocol notes
tests/                integration-style tests against the command layer
```

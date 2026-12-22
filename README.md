# redis-from-scratch-go

A small Redis server written in Go, using only the standard library.
It speaks the same protocol as Redis (RESP2), so you can connect to it with the normal `redis-cli`.

Its web page can also go back in time: see all data as it was at an earlier moment, see what each command changed,
and bring a deleted key back.

![The web page at an earlier moment, right after a key was deleted](docs/web-page.png)

I built it to learn how a database works inside: networking, saving data to disk, replication and transactions.

## What it can do

- **Data types:** strings, lists, sorted sets, streams and geo positions
- **71 commands**, such as `SET`, `GET`, `INCR`, `EXPIRE`, `LPUSH`, `BLPOP`, `ZADD`, `XADD`, `GEOSEARCH`
- **Rewind:** go back to any moment, see which command changed a key, and restore its old value
- **Safe job queue:** if a worker crashes, its job goes to another worker
- **Expiry:** keys can have a time limit and are deleted when it is over
- **Saves data to disk:** every write goes to an append-only file (AOF), which is replayed on restart
- **Replication:** a second server can keep a live copy. After a short disconnect it gets only the data it missed
- **Transactions:** `MULTI`, `EXEC` and `WATCH`
- **Pub/Sub:** `SUBSCRIBE` and `PUBLISH`
- **Memory limit:** when memory is full, the least recently used keys are removed
- **Security:** passwords, read-only users, TLS, and a limit for wrong passwords
- **Web page:** see your keys and every change live, run commands, and drag the timeline to go back
- **Monitoring:** `INFO` and a Prometheus `/metrics` page

## Run it

You need Go 1.22 or newer.

```bash
go run ./cmd/server
```

In a second terminal:

```text
$ redis-cli
127.0.0.1:6379> SET name "hello" EX 60
OK
127.0.0.1:6379> GET name
"hello"
127.0.0.1:6379> RPUSH jobs a b c
(integer) 3
127.0.0.1:6379> BLPOP jobs 5
1) "jobs"
2) "a"
```

The data is saved in `appendonly.aof` in the current folder. Use `--dir` to change the folder.

### Web page

```bash
go run ./cmd/server --ui-addr 127.0.0.1:8080
```

Open http://127.0.0.1:8080. The page shows your keys and every change as it happens. You can also run commands there.
Under the reply you see which Go function ran, what was written to the disk log and whether it went to the replicas.

The page is off unless you set `--ui-addr`. If the server has a password, the page asks for it.
It uses plain HTTP unless you set a TLS certificate, so without one keep it on your own computer.

### Rewind

Example: somebody deleted the key `cart:ana` by mistake.

1. Drag the timeline back, or click a change in the list. The page turns yellow while you look at the past.
2. Click `cart:ana` to see only its changes, then click the `DEL`. The page shows what was removed.
3. Click **Restore the value before**. The key is back, and the other keys stay as they are.

The arrow keys go one change back or forward. `Esc` goes back to now.

This works because the disk log already has every change in order. The server saves the time with each change, and keeps
old logs instead of deleting them. To show an earlier moment it replays the log into a second copy of the data.
Clients keep working during that time.

- Old logs are kept up to 256 MB. Change it with `--history-size`, or use `0` to keep none.
- A deleted or overwritten value can still be read from the old logs until they are removed. Use `0` if that is a problem.
- The second copy needs as much memory as the data at that moment. It is removed after one minute without use.

### Job queue

A worker must confirm each job. If it crashes first, another worker can take the job over.

```text
XGROUP CREATE mail workers 0 MKSTREAM                              create the queue
XADD mail * to ana@example.com                                     add a job
XREADGROUP GROUP workers w1 COUNT 1 BLOCK 5000 STREAMS mail >      worker w1 waits for a job
XACK mail workers <id>                                             w1 is done
XAUTOCLAIM mail workers w2 60000 0                                 w2 takes jobs that are open for over 60 seconds
XPENDING mail workers                                              list the open jobs
```

A confirmed job stays in the stream until you delete it with `XDEL`, or limit the length with `XADD mail MAXLEN 10000 * ...`.

A job can run twice, for example if a worker finishes it but crashes before `XACK`. So a job should be safe to repeat.
Do not use `--maxmemory` on a server that holds queues, because a queue can then be removed when memory is full.

![A stream with open jobs on the web page](docs/job-queue.png)

### Master and replica

```bash
go run ./cmd/server --port 6379 --dir /tmp/master
go run ./cmd/server --port 6380 --dir /tmp/replica --replicaof "127.0.0.1 6379"
```

Create both folders first. Write on port 6379 and read the same data on port 6380.
The master replies before the replica has the data. Use `WAIT` after an important write to wait for the replica.

With Docker:

```bash
cp .env.example .env        # then set REDIS_PASSWORD in .env
docker compose up -d --build
```

The web page is then on http://localhost:8080. Log in as `default` with your `REDIS_PASSWORD`.

### Useful options

| Option | Meaning |
|---|---|
| `--requirepass` | Password (or set `REDIS_PASSWORD`) |
| `--user name:password:ro` | Extra user, `ro` = read only, `rw` = read and write. Needs `--requirepass` too |
| `--max-login-failures 10` | Wrong passwords per minute before an address has to wait one minute, `0` = no limit |
| `--tls-cert-file`, `--tls-key-file` | Use TLS, also for the web page |
| `--maxmemory 256mb` | Memory limit |
| `--appendfsync` | `always` = safest, `everysec` = default, `no` = fastest |
| `--history-size 256mb` | How much old log data to keep for rewind |
| `--replicaof "host port"` | Follow a master |
| `--ui-addr 127.0.0.1:8080` | Turn on the web page |
| `--metrics-addr :9121` | Turn on `/metrics` and `/healthz` |

Run with `--help` to see all options.

## How it works

```text
client -> goroutine reads the command -> lock -> run command -> add to AOF and replicas -> unlock -> reply
```

- Each client has its own goroutine, but only one command runs at a time. Redis works the same way.
- The change to the data, the write to the AOF and the copy to the replicas happen under the same lock, so they always have the same order.
- Commands are logged so that a replay gives the same result. For example, `SET k v EX 10` is saved with the exact end time, not with "10 seconds".
- The reply is sent only after the command was written to the AOF.

More details are in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## Tests

```bash
make check     # format check, go vet and all tests with the race detector
make fuzz      # random input for the protocol parser
```

There are 133 tests. Most of them start a real server and talk to it over TCP. They cover crashes, restarts, broken files, replication and many clients at once.

The rewind test runs random commands and saves the data after each one. Later it goes back to these moments and compares.

## Speed

Measured with `redis-benchmark` 7.0.15, 50 clients, AOF on (`everysec`), on a laptop with an AMD Ryzen 5 7520U (WSL2). Middle value of 3 runs.

| Requests per second | SET | GET | INCR | LPUSH | LPOP |
|---|---:|---:|---:|---:|---:|
| One command at a time | 27,300 | 29,800 | 28,000 | 26,700 | 27,700 |
| 16 commands per request (pipelining) | 152,000 | 345,000 | – | – | – |

Run `make bench` to measure it on your machine.

Rewind, measured with 600,000 changes to 100,000 keys: opening the page takes 0.3 seconds, and going to any moment takes up to
2.5 seconds. Going one change forward from there takes a few milliseconds.

## Folders

| Folder | Content |
|---|---|
| `cmd/server` | Start and shutdown |
| `internal/server` | Connections, commands, transactions, replication, web page |
| `internal/store` | Data types, expiry, memory limit |
| `internal/persistence` | Append-only file, old logs, timeline |
| `internal/resp` | Redis protocol |
| `internal/replication` | Buffer for replicas that reconnect |
| `internal/auth`, `internal/config` | Users and settings |

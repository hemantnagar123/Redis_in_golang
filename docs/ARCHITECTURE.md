# How the server works

## One command at a time

Each client has a goroutine that reads commands and writes replies. Before a command runs, the goroutine takes one
lock (`Server.mu`). Under this lock it:

1. checks login, permissions and the number of arguments
2. runs the command on the store
3. adds the command to the append-only file (AOF)
4. adds the command to the queue of every replica

Because all of this happens under one lock, the AOF and the replicas always see the same order as the store.
The store has no lock of its own. A read/write lock would not help much, because even `GET` changes data: it can
delete an expired key and it updates the LRU order.

## Append-only file

Every write command is added to the file. On startup the file is replayed.

A replay must give the same result at any time, so some commands are changed before they are logged:

| Client sends | Saved in the file | Reason |
|---|---|---|
| `SET k v EX 10` | `SET k v PXAT <time>` | 10 seconds must not start again after a restart |
| `XADD s * f v` | `XADD s <id> f v` | `*` would create a different ID |
| `BLPOP q 5` | `LPOP q` | the item was removed, the waiting does not matter |
| `XREADGROUP`, `XAUTOCLAIM` | `XCLAIM ... TIME <time> RETRYCOUNT <n>` | who has which job, since when, and how many tries |
| key expires or is evicted | `DEL k` | otherwise the key would come back |
| `EXEC` | `MULTI ... EXEC` | apply the whole transaction or nothing |

During a replay, keys do not expire by the clock. The `DEL` commands in the file decide.
Without this rule, an `INCR` in the file could create an expired key again, this time without an expiry.

After a crash the end of the file can be incomplete. The server cuts the file after the last complete command or
transaction. If it finds data it cannot read, it saves that part in `appendonly.aof.corrupt-<time>` first.

When the file gets too big it is rewritten: the current data goes to a new file, which then replaces the old one.

## Rewind

The log has every change in order, so it can also show the data at an earlier moment. Three things were added for this.

**Times.** Before a command the file can have a line like `#TS:1766188800000`. It is the time of the commands after it, and it
is only written when the time changed. The time never goes back, even if the clock of the computer does. Logs without
these lines still work.

**Old logs.** A rewrite would throw the history away, so the old file is kept as `appendonly.aof.history-000001` and so on.
First the old file gets a second name, then the new file takes the place of the old one. So there is always one complete log on
disk, also if the server crashes in between. The oldest files are deleted when all together are bigger than `--history-size`.

A rewritten file starts with a copy of all data, followed by a `#BASE` line. Commands before this line are not changes.
Each file can rebuild the data without the other files.

**Index.** The server remembers the position and time of every 256th change. This finds a moment quickly without keeping the
whole log in memory.

To show a moment, the server replays one file into a second store. This does not use the lock of the live server, so clients
do not wait. Going forward continues from the current place. Going back starts again at the beginning of the file. Keys in
the second store never expire by the clock, only by the `DEL` commands in the log.

Restore reads the key from the second store and runs `DEL` and the commands that create the key on the live server, as one
transaction. It uses the rights of the user. It is logged and sent to the replicas like any other write, so it can be undone too.

A test runs random commands, also with rewrites and a restart, and saves the data after each command. Then it goes to these
moments and compares, on the master and on a replica. Another check killed the server 25 times while it was rewriting the log.

## Replication

The master counts every byte it sends. This count is the offset. It also keeps the last 1 MB in a ring buffer.

- A new replica gets a full copy of the data and then all new commands.
- A replica that reconnects sends its offset. If the buffer still has the missing bytes, it gets only those.
- The replica moves its offset only after a full transaction. If the link breaks inside `MULTI`, it gets the
  whole transaction again.
- Each replica has its own queue, so a slow replica does not slow down clients. Above 256 MB it is disconnected.

## Blocking commands

`BLPOP` on an empty list adds the client to a waiting list and releases the lock. A push wakes the waiting clients,
and each one runs its command again. The first one gets the item. The check and the registration happen under the
same lock, so a push in between cannot be missed.

## Job queue

A consumer group belongs to a stream. It stores the last ID that was given out and a list of open jobs. Each open job
has a worker, a time and a number of tries.

- `XREADGROUP` gives the next entries to one worker and adds them to the open jobs.
- `XACK` removes a job from the open jobs.
- `XAUTOCLAIM` looks for jobs that are open for too long and gives them to another worker.

The server does not detect a crashed worker. It only knows how long a job has been open. The time is saved as an
absolute time, so it also counts while the server is down.

A test runs random queue commands and then compares the master with a replayed log, a rewritten log, a live replica and
a new replica. All of them must be identical.

## Transactions

`MULTI` queues commands and `EXEC` runs all of them under one lock. `WATCH` remembers keys. If one of them changes
before `EXEC`, the transaction is cancelled.

## Login

Clients and the web page use the same login function. Wrong passwords are counted per address. After 10 in one minute the
address has to wait for a minute, and then the server does not even check the password. The count and the check happen under
one lock, so many guesses at the same time cannot get past the limit.

- A right password does not reset the count. Otherwise somebody with one account could guess the passwords of other users.
- Tries during the wait do not make it longer, so nobody can be locked out forever.
- Clients that are already logged in keep working.
- One IPv6 user normally has a whole /64 network, so such a network counts as one address.

`--user` without `--requirepass` is refused, because the default user would still be open for everybody.

## Web page

The page (`--ui-addr`) is built into the program. It asks the server for news once per second. Each login gets its own client, and its commands go through the same
checks and the same lock as commands from `redis-cli`. After a command the server reports which function ran, what was
logged and whether it was sent to replicas. Commands never wait there: `BLPOP` on an empty list returns nil at once.

Without a password the page only answers when it is opened by IP address or as `localhost`. This stops other websites
from reaching it through the browser. With a TLS certificate the page only uses HTTPS.

## Data structures

| Type | Stored as | Cost |
|---|---|---|
| list | array with free space on both sides | push and pop O(1) on average |
| sorted set | map + sorted slice | lookup O(1), rank O(log n), insert O(n) |
| stream | slice sorted by ID | find by ID O(log n) |
| open jobs of a group | slice sorted by ID | find O(log n), confirm the oldest O(1) |
| geo | sorted set, the score is a geohash | search O(n) |
| LRU order | linked list | O(1) |

Redis uses a skip list for sorted sets, which makes inserts O(log n). The slice is simpler, but slower for very
large sets.

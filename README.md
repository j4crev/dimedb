# dimeDB

**D**urable **I**n-**M**emory **E**mbedded **D**ata**B**ase.

An experiment: a database compiled together with its application, so that
there is no query language, protocol or process boundary between them. This is
a prototype of that database as a library.
**Don't keep real data in it.**

| Folder | What it holds |
|---|---|
| [`src/`](src/lib.rs) | The database: the `dimedb` library |
| [`http/`](http/src/lib.rs) | An HTTP server for the example application, for demos and benchmarks |
| [`examples/axum/`](examples/axum/src/main.rs) | The database inside an ordinary web application |
| [`bench/`](bench) | Benchmarks; `bench/rivals/` does the same work on other databases |

## When dimeDB fits, and when it doesn't

Figures are from 10 million accounts on 4 virtual CPUs, in short runs
([deltas](bench/results/2026-11-26-deltas.md)). Over HTTP, the server had 2 of
the CPUs.

| Shines when | Don't use it when |
|---|---|
| All the data fits in memory, with room for 2 to 3 copies (10 million accounts peaked at 3.8 GiB in the in-process benchmark) | The data is, or will grow, larger than memory |
| One application process owns the data | Several application servers must share it, or you need replication or failover |
| Many small writes are guarded by business rules (no overspending, holds that expire), each decided against the newest state | You need ad-hoc queries, SQL, reporting or analytics |
| Clients retry, and a request ID must be applied at most once | The schema will change: there are no migrations or format conversions |
| Many writes arrive at once and share flushes: about 500,000 debits a second in-process, 100,000 to 115,000 over HTTP | Losing a disk must not lose data: there is one copy. This is a prototype, so keep no real data in it |
| Reads are frequent: about 147,000 a second over HTTP | The application must restart quickly with a lot of data: reopening took 8 to 14 s |
| Delay matters at moderate load: 99th percentile 1.1 ms for debits at 10,000 requests a second over HTTP | Writes come one at a time, each waiting for the last: every one pays for a flush, about 4,000 a second here |
| You want no database server to install, run or talk to | Other processes or languages need the data directly, or you need authentication or TLS built in |

## How it works

![dimeDB's architecture](docs/architecture.svg)

An application implements [`Program`](src/program.rs): `check` judges a command
and says what to change, `apply` makes the change.
[`src/app.rs`](src/app.rs) is a hand-written example (seats that can be held and
sold, balances that cannot be overspent, fees that take a share of a balance),
standing in for what a compiler would generate.

```
request → checked against the newest copy → applied to it → batch
batch   → appended to the log → flushed
        → applied to the readers' copy → replies sent
```

- Commands are judged one at a time, in order, under one lock. Whichever thread
  submits them does it, for several at once.
- Changes that arrive during a flush share the next one (group commit).
- The log stores results, not commands, so recovery never re-runs the rules.
- There are two copies of the data. Readers only ever see flushed changes.
- A full log is replaced by a new one. A background thread turns closed logs
  into a snapshot, then removes the logs no longer needed.

## Snapshots

Most snapshots hold only what changed since the one before: of all the changes
to one account or seat, the last. Making such a **delta** reads the closed logs
(and, when merging, the earlier deltas) but none of the state. Its cost follows
what has changed, not how much data there is. A delta names the snapshot it
builds on, and so on back to a **whole** one, which holds all the state.

The application says which changes replace each other
([`Program::part`](src/program.rs)). `Options::snapshots` says how far the
deltas go:

| Setting | Default | |
|---|---:|---|
| `max_deltas` | 16 | After this many in a row, the next takes them all in and builds on the whole snapshot. 0 writes the whole state every time |
| `full_percent` | 100 | The whole state is written again once the deltas would take more than this much of the whole snapshot's size |

It is also written whole the first time, and when the retry window changes.

## What a reply promises

| Reply | Meaning |
|---|---|
| `Done` | The change is flushed and will be there after recovery |
| `Rejected` | Nothing changed. What the decision looked at was flushed |
| `KeyExpired` | The request ID is older than the retry window. Nothing changed now |
| `KeyTooNew` | The request ID is too far ahead of the clock. Nothing changed |
| `DiskFull` | The files are at their size limit. Nothing changed |
| `Unknown` | The disk failed. Reopen and retry the same request ID |

A retried request ID is applied at most once. The same ID with a different
command is refused. After a failed write or flush, or a failed snapshot, the
engine accepts nothing more until it is reopened.

These hold as far as the disk tells the truth about flushes.

## Retry window

Remembering request IDs is what makes retries safe, and keeping every one for
ever uses memory without end. With a retry window
(`Limits::retry_window_ms`; the server's `--retry-window`, 600 seconds), an ID
must say when it was made, in its top 48 bits, as a UUIDv7 does. An ID older
than the window is **refused**, so it can be forgotten without ever being applied
twice.

A client therefore:

- makes the key when it first decides to do something, and reuses it for every
  retry of that thing;
- needs a clock that is roughly right (at most 5 minutes ahead of the server's,
  and less than the window behind);
- on `idempotency_key_expired`, must **not** just try again with a new key. An
  earlier attempt may have worked. It looks the key up instead.

### Looking a request up

`Engine::lookup(id)`, or `GET /requests/{key}`, says what became of a request:

| HTTP answer | Meaning |
|---|---|
| `{"state":"applied","status":200,"response":{...}}` | It was applied; this is what it was answered |
| `{"state":"not_applied","retryable":true}` | Not applied yet. Retrying the same key may apply it |
| `{"state":"not_applied","retryable":false}` | Not applied, and expired, so it never will be |
| `{"state":"unknown"}` | Older than the lookup window: no longer on record |

An expired key is searched for on disk: every log, then the ID files of its time.
That took 33 to 43 ms with 4 million IDs on record. The HTTP server runs at
most 4 such searches at once; more get `503 busy`. The library has no limit.

### What a window costs

Memory, about 105 bytes for each change in the retry window, at peak. Disk,
about 49 bytes for each change in the **lookup window**
(`Limits::lookup_window_ms`; the server's `--lookup-window`, 1 hour), in ID
files. Extrapolated from short runs:

| Changes per second | Memory, 10 min retry window | ID files, 1 hour lookup window |
|---:|---:|---:|
| 100 | 6 MB | 18 MB |
| 1,000 | 63 MB | 176 MB |
| 10,000 | 630 MB | 1.8 GB |
| 110,000 | 7 GB | 19 GB |

Files are removed when a new log starts, or every second while the disk limit is
reached, so a database that goes quiet keeps them. A client whose clock runs
ahead keeps one up to 5 minutes longer.

### Disk limit

With `Options::disk_limit` (the server's `--disk-limit-mb`; off by default), new
changes are refused with `DiskFull` (HTTP 507) while the files, plus room for
one more log and whole snapshot, would pass the limit. Retries, refusals, reads
and lookups still work, and changes are taken again as ID files expire. It is
checked when a log closes, so a burst can pass it by up to a log.

A server started with `--retry-window 0` keeps every ID. A database that has
forgotten IDs refuses to open that way.

## Files

| File | What it is |
|---|---|
| `log-<generation>` | Changes, in the order accepted. Preallocated |
| `snapshot-<generation>` | The state after every earlier log: all of it, or what changed since an earlier snapshot. Without a retry window, the request IDs of what it holds too |
| `ids-<generation>` | With a retry window: the request IDs and replies of that log, kept for the lookup window |
| `spare` | Zeros, ready to become the next log |
| `LOCK` | Keeps a second process out |

The log size is `Options::log_size`, or `--log-mb` (64). Directories made by the
first version are refused, as are those holding a snapshot made before deltas.
There is no conversion.

## Use it as a library

```rust
use dimedb::app::{App, Command};
use dimedb::{Engine, Options};

let db: Engine<App> = Engine::open("data/demo".as_ref(), Options::default())?;
db.call(1, Command::CreateAccount { account: 7, balance: 100 })?;
db.call(2, Command::Debit { account: 7, amount: 30 })?;
let balance = db.read(|state| state.accounts[&7].balance);
```

The library's default has no retry window: any number is a request ID, and all
are kept. Only one process can have a database open.

`Engine::submit` queues a command and sends its outcome to a channel, so one
thread can have many outstanding.

### From async code

```rust
let outcome = db.call_async(3, Command::Debit { account: 7, amount: 1 }).await?;
let found = db.lookup_async(3).await?;
```

These work on any async runtime; the library depends on none.

- `call_async` submits the command **when it is called**. Dropping the future does
  not withdraw it.
- Submitting can still block the calling thread: it waits for the lock commands
  are judged under and, while a batch is full, for the flusher to take it, which
  is as long as a flush takes.
- `lookup_async` searches the files for an expired key on a thread of its own.
  Nothing limits how many searches run at once.

[`examples/axum`](examples/axum/src/main.rs) puts the database in an axum
application: `cargo run --release -p dimedb-axum-example`.

## Run the HTTP server

For demos and benchmarks. An application would use its own web framework and call
the library.

```sh
cargo run --release -p dimedb-http --bin dimedb-server -- data/demo
curl -H "Idempotency-Key: $(uuidgen --time-v7)" -d '{"id":7,"balance":100}' localhost:8080/accounts
curl -H "Idempotency-Key: $(uuidgen --time-v7)" -d '{"amount":30}' localhost:8080/accounts/7/debit
curl -H "Idempotency-Key: $(uuidgen --time-v7)" -d '{"per_million":2500}' localhost:8080/accounts/7/fee
curl localhost:8080/accounts/7
```

| Flag | Default | |
|---|---|---|
| `--listen` | `127.0.0.1:8080` | Address |
| `--workers` | One per CPU | HTTP threads |
| `--log-mb` | 64 | Size of each log |
| `--retry-window` | 600 | Seconds a key can be retried; 0 for ever |
| `--lookup-window` | 3600 | Seconds what became of a key can be looked up |
| `--disk-limit-mb` | 0 | Refuse new changes near this size; 0 for no limit |

The routes are listed in [`http/src/api.rs`](http/src/api.rs). Every `POST` needs
an `Idempotency-Key` holding a UUIDv7 (`uuidgen --time-v7` needs a recent
util-linux). **There is no authentication and no TLS.**

[`http/src/http.rs`](http/src/http.rs) is a small HTTP/1.1 server: keep-alive and
pipelining, limits on sizes, times and connections. It refuses chunked request
bodies, and anything two parsers could read differently.

## Test

```sh
cargo test --release --workspace   # the benchmarks' SQLite needs a C compiler
DIMEDB_SIM_RUNS=100000 cargo test --release --test sim   # a few minutes
DIMEDB_SEED=123 cargo test --release --test sim crashes  # replay one run
```

[`tests/sim.rs`](tests/sim.rs) drives the core and its files against a fake
directory that loses, tears and corrupts unflushed writes, loses unsynced file
creations, renames and removals, fails operations, and crashes during recovery
and snapshots too. In half its runs request IDs expire, and each run picks how
long a chain of deltas may get, down to none. It compares each recovery with its
own record of what was accepted. After each recovery it looks up forgotten IDs
and checks the answers. It is also run with eighteen bugs planted on purpose, and
must find each.

On 2026-11-26, 100,000 runs (96 million operations, 1.45 million recoveries, 1.8
million snapshots, 2.1 million lookups) found no violation. That shows nothing
about faults the fake directory doesn't model. The default 1,500 runs missed a
bug that 100,000 found, so run the long pass after changing recovery.

The simulator drives the core, not the threads in
[`src/engine.rs`](src/engine.rs). [`tests/file.rs`](tests/file.rs) and
[`http/tests/http.rs`](http/tests/http.rs) cover those on real files and sockets.
Both kill a real process with `kill -9`, which tests a process crash, not a power
cut.

## Recovery

Opening loads the whole snapshot that the newest one builds on, applies each
delta from there to the newest, and replays the logs after it. If the newest was
made with a retry window, it first reads the ID files it names that hold IDs not
yet expired.

The last batch of the newest log may exist only in the operating system's
memory. Recovery appends a second copy of it, writes zeros over the rest of that
log, and flushes before anyone sees the batch. Rewriting the batch in place was
the first plan, and the simulator shows that loses acknowledged changes when
power fails during the rewrite.

The database refuses to open if the newest snapshot, one it builds on or an ID
file it names is missing or damaged, a log after it is missing, an older log
does not reach the next, or an unreadable batch is followed by a later one. No
crash explains any of these.

## Benchmark

```sh
bench/compare-http.sh     # over HTTP, with Postgres, Redis and TigerBeetle; needs Docker and 4 CPUs; about 40 minutes
bench/compare.sh          # in-process, with SQLite, Postgres and Redis; needs Docker; about 20 minutes
bench/compare-scale.sh    # in-process, millions of accounts: dimeDB, SQLite, TigerBeetle; about 30 minutes
bench/long-run.sh         # a minute of debits, then kill -9 and reopen
cargo run --release --bin bench -- recover data/recover   # opening, snapshots
```

`ACCOUNTS` sets how many accounts `compare-http.sh` and `long-run.sh` use (10000);
`compare-scale.sh` takes a list in `ACCOUNTS_LIST`. At 10 million, TigerBeetle as
set up here reserves 8 GiB of memory.

Results from before the rename on 2026-11-26 call it somedb.

Results: [dimeDB against the others in one chart](bench/results/2026-11-26-dimedb-vs-rivals.html)
(synthetic, from the next two),
[snapshots of what changed](bench/results/2026-11-26-deltas.md),
[millions of accounts](bench/results/2026-11-26-scale.md),
[SQLite, TigerBeetle and fees](bench/results/2026-11-26-rivals.md),
[ID files, lookups and a disk limit](bench/results/2026-11-26-idfiles.md),
[request IDs left out of snapshots](bench/results/2026-11-26-idlogs.md),
[expiring request IDs, and what causes the cost of
snapshots](bench/results/2026-11-26-expiry.md),
[the first snapshots](bench/results/2026-11-26-snapshots.md), the earlier
comparison [over HTTP](bench/results/2026-11-25-http.md) (made
without snapshots) and [in-process](bench/results/2026-11-25.md).

## Missing, and known limits

- **Request IDs are most of the memory**, even with a retry window. Without a
  window they grow for as long as it runs, and every whole snapshot holds all of
  them.
- **ID files grow with the lookup window**: about 19 GB for an hour at 110,000
  changes a second. Without `--disk-limit-mb` nothing caps it.
- Looking up an expired key reads every log, and slows as ID files pile up.
- **Whole snapshots still cost more with more data.** With random debits of 10
  million accounts, about one snapshot in a dozen was whole (305 MiB), and took
  4.0 to 4.5 s under load. At a steady 10,000 requests a second over HTTP the
  99th percentile was 1.1 ms for debits, in runs of 5 seconds that may not have
  met a whole one. Full-load throughput was still lower than with 10,000
  accounts (102,000 debits a second against 128,000, measured earlier). Nothing
  past 10 million has been tested.
- **Deltas make opening slower and the files larger**: 13.8 s against 10.1 s to
  reopen after the in-process benchmark, with 482 to 504 MiB of snapshot files
  against 305 MiB.
- If the server's clock jumps ahead by more than the window, keys are refused as
  expired even after the clock is put right, until a restart; if a change was
  accepted during the jump, until real time catches up. A refusal is not stored,
  so after a restart with the clock set back, a refused key could be accepted.
  Neither has been tested.
- Writers are not slowed when snapshots fall behind, so logs can pile up.
- All data must fit in memory twice, and a third time while a whole snapshot is
  made (with a retry window, without the request IDs), plus the snapshot's bytes.
- Nothing checks `Program::part`. If it gives two changes the same part and the
  later does not replace the earlier, recovery gets the wrong state.
- **One copy of the data.** Only the newest snapshot and those it builds on are
  kept: if the disk damages any of them, the database cannot be opened. If the
  disk damages the last batch before a reopen has copied it, that batch is
  dropped. Losing the disk loses everything.
- Every open appends a copy of the last batch, which uses space and can grow a
  log past its size. It also rewrites the unused part of that log, so large logs
  open slowly (about 1 s per GiB).
- Closing waits for a snapshot in progress.
- Reads and publishing share one lock, so a slow read delays replies.
- A full batch makes whoever submits wait for the disk. In the HTTP server that
  holds up reads too.
- No authentication, TLS, HTTP/2, compiler, schema changes, stored responses,
  replication or SQL.

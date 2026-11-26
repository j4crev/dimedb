# somedb

An experiment: a database compiled together with its application, so that
there is no query language, protocol or process boundary between them. This is
a prototype: a storage core with an HTTP API in front, in one program.
**Don't keep real data in it.**

## How it works

An application implements [`Program`](src/program.rs): `check` judges a command
and says what to change, `apply` makes the change.
[`src/app.rs`](src/app.rs) is a hand-written example (seats that can be held and
sold, balances that cannot be overspent), standing in for what a compiler would
generate.

```
request → checked against the newest copy → applied to it → batch
batch   → appended to the log → flushed
        → applied to the readers' copy → replies sent
```

- Commands are judged one at a time, in order, under one lock. Whichever HTTP
  thread received them does it, for several at once.
- Changes that arrive during a flush share the next one (group commit).
- The log stores results, not commands, so recovery never re-runs the rules.
- There are two copies of the data. Readers only ever see flushed changes.
- A full log is replaced by a new one. A background thread turns closed logs
  into a snapshot, then removes the logs no longer needed.

## What a reply promises

| Reply | Meaning |
|---|---|
| `Done` | The change is flushed and will be there after recovery |
| `Rejected` | Nothing changed. What the decision looked at was flushed |
| `KeyExpired` | The request ID is older than the retry window. Nothing changed now |
| `KeyTooNew` | The request ID is too far ahead of the clock. Nothing changed |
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
  earlier attempt may have worked. It has to find out from the state. A seat can
  be looked up; **a balance alone does not say whether a particular debit
  happened**, and there is no way yet to look up a key.

The window should be longer than the longest a client keeps retrying. A longer
one costs memory (about 125 bytes for each change in it, at peak) and disk, since
the logs holding its IDs are kept. Opening reads them all again. For a 10 minute
window, extrapolated from short runs:

| Changes per second | Peak memory | Disk for kept logs |
|---:|---:|---:|
| 100 | 8 MB | 250 MB |
| 1,000 | 75 MB | 2.5 GB |
| 10,000 | 750 MB | 13.5 GB |
| 110,000 | 8 GB | 9 GB |

A log is written in 4 KiB blocks, so at low rates a change can take a whole
block, and at full load about 140 bytes. A log is removed once its newest ID is
older than the window, and only when a new log starts: a database that goes quiet
keeps them, and a client whose clock runs ahead keeps one up to 5 minutes longer.
A window of a day at high rates would need the IDs searchable on disk, which
somedb does not do.

A server started with `--retry-window 0` keeps every ID. A database that has
forgotten IDs refuses to open that way.

## Files

| File | What it is |
|---|---|
| `log-<generation>` | Changes, in the order accepted. Preallocated. With a retry window, kept until its request IDs expire |
| `snapshot-<generation>` | The state after every earlier log. Without a retry window, every request ID too |
| `spare` | Zeros, ready to become the next log |
| `LOCK` | Keeps a second process out |

The log size is `Options::log_size`, or `--log-mb` (64). Directories made by the
first version are refused, as are those holding a snapshot made before request
IDs could expire.

## Run the server

```sh
cargo run --release --bin somedb-server -- data/demo
curl -H "Idempotency-Key: $(uuidgen --time-v7)" -d '{"id":7,"balance":100}' localhost:8080/accounts
curl -H "Idempotency-Key: $(uuidgen --time-v7)" -d '{"amount":30}' localhost:8080/accounts/7/debit
curl localhost:8080/accounts/7
```

| Flag | Default | |
|---|---|---|
| `--listen` | `127.0.0.1:8080` | Address |
| `--workers` | One per CPU | HTTP threads |
| `--log-mb` | 64 | Size of each log |
| `--retry-window` | 600 | Seconds a key can be retried; 0 for ever |

The routes are listed in [`src/api.rs`](src/api.rs). Every `POST` needs an
`Idempotency-Key` holding a UUIDv7 (`uuidgen --time-v7` needs a recent
util-linux). **There is no authentication and no TLS.**

[`src/http.rs`](src/http.rs) is a small HTTP/1.1 server: keep-alive and
pipelining, limits on sizes, times and connections. It refuses chunked request
bodies, and anything two parsers could read differently.

## Use it as a library

```rust
use somedb::app::{App, Command};
use somedb::{Engine, Options};

let db: Engine<App> = Engine::open("data/demo".as_ref(), Options::default())?;
db.call(1, Command::CreateAccount { account: 7, balance: 100 })?;
db.call(2, Command::Debit { account: 7, amount: 30 })?;
let balance = db.read(|state| state.accounts[&7].balance);
```

`Engine::submit` queues a command and sends its outcome to a channel, so one
thread can have many outstanding. The library's default has no retry window: any
number is a request ID, and all are kept.

## Test

```sh
cargo test --release
SOMEDB_SIM_RUNS=100000 cargo test --release --test sim   # a few minutes
SOMEDB_SEED=123 cargo test --release --test sim crashes  # replay one run
```

[`tests/sim.rs`](tests/sim.rs) drives the core and its files against a fake
directory that loses, tears and corrupts unflushed writes, loses unsynced file
creations, renames and removals, fails operations, and crashes during recovery
and snapshots too. In half its runs request IDs expire. It compares each recovery
with its own record of what was accepted. It is also run with fourteen bugs
planted on purpose, and must find each.

On 2026-11-26, 100,000 runs (100 million operations, 1.45 million recoveries,
1.75 million snapshots) found no violation. That shows nothing about faults the
fake directory doesn't model. The default 1,500 runs missed a bug that 100,000
found, so run the long pass after changing recovery.

The simulator drives the core, not the threads in
[`src/engine.rs`](src/engine.rs). [`tests/file.rs`](tests/file.rs) and
[`tests/http.rs`](tests/http.rs) cover those on real files and sockets. Both
kill a real process with `kill -9`, which tests a process crash, not a power
cut.

## Recovery

Opening loads the newest snapshot and replays the logs after it. If the snapshot
was made with a retry window, it first reads the logs kept before it, for their
request IDs: the unbroken run that ends where the snapshot begins.

The last batch of the newest log may exist only in the operating system's
memory. Recovery appends a second copy of it, writes zeros over the rest of that
log, and flushes before anyone sees the batch. Rewriting the batch in place was
the first plan, and the simulator shows that loses acknowledged changes when
power fails during the rewrite.

The database refuses to open if a snapshot is damaged, a log after it is
missing, an older log does not reach the next or the snapshot, or an unreadable
batch is followed by a later one. No crash explains any of these. A kept log that
is missing altogether is **not** noticed (see below).

## Benchmark

```sh
bench/compare-http.sh     # over HTTP; needs Docker and 4 CPUs; 25 minutes
bench/compare.sh          # somedb in-process; needs Docker; 14 minutes
bench/long-run.sh         # a minute of debits, then kill -9 and reopen
cargo run --release --bin bench -- recover data/recover   # opening, snapshots
```

Results: [request IDs left out of snapshots](bench/results/2026-11-26-idlogs.md),
[expiring request IDs, and what causes the cost of
snapshots](bench/results/2026-11-26-expiry.md),
[the first snapshots](bench/results/2026-11-26-snapshots.md), the earlier
comparison [over HTTP](bench/results/2026-11-25-http.md) (made
without snapshots) and [in-process](bench/results/2026-11-25.md).

## Missing, and known limits

- **Request IDs are most of the memory**, even with a retry window. Without a
  window they grow for as long as it runs, and are in every snapshot.
- **With a retry window, logs use much disk**, and nothing caps it. A long window
  also opens slowly: 3.5 s after one minute at 135,000 changes a second.
- **A kept log that goes missing is not noticed.** Opening forgets the IDs in it
  and in earlier ones, and a retry of one could be applied twice. A power cut
  does not cause this; disk damage or deleting files could.
- **Snapshots still delay some writes.** At 10,000 debits a second with a retry
  window, 64 MiB logs and a tiny state, the 99th percentile was about 0.7 ms,
  close to logs that never fill. The 99.9th was 2.4 to 7.4 ms against 1.5. A
  snapshot holds all the state, and without a window all the IDs, so larger ones
  cost more: before IDs were left out, the 99th percentile was about 3 ms.
- If the server's clock jumps ahead by more than the window, keys are refused as
  expired even after the clock is put right, until a restart; if a change was
  accepted during the jump, until real time catches up. A refusal is not stored,
  so after a restart with the clock set back, a refused key could be accepted.
  Neither has been tested.
- Writers are not slowed when snapshots fall behind, so logs can pile up.
- All data must fit in memory twice, and a third time while a snapshot is made
  (with a retry window, without the request IDs), plus the snapshot's bytes.
- **One copy of the data.** Only the newest snapshot is kept: if the disk
  damages it, the database cannot be opened. If the disk damages the last batch
  before a reopen has copied it, that batch is dropped. Losing the disk loses
  everything.
- Every open appends a copy of the last batch, which uses space and can grow a
  log past its size. It also rewrites the unused part of that log, so large logs
  open slowly (about 1 s per GiB).
- Closing waits for a snapshot in progress.
- Reads and publishing share one lock, so a slow read delays replies.
- A full batch makes the HTTP threads wait for the disk, reads included.
- No authentication, TLS, HTTP/2, compiler, schema changes, stored responses,
  replication or SQL.

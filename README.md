# dimeDB

**D**urable **I**n-**M**emory **E**mbedded **D**ata**B**ase.

A durable, in-memory transactional state machine embedded directly inside your
Rust process, with two dependencies (`crc32c` and `dimedb-derive`), zero
networking, and no query language, protocol, or database server boundary. This
is a prototype.

### Core embedded library

| Folder | What it holds |
|---|---|
| [`src/`](src/lib.rs) | The embedded database engine (`dimedb` crate): WAL, sliced snapshots, idempotency, invariants, change feed |
| [`derive/`](derive/src/lib.rs) | `#[derive(Encode, Decode, Tables)]` with compile-time layout fingerprinting (`dimedb-derive`) |

### Optional layers & tools

Built on top of the embedded core without pulling networking, Wasm, or CLI
dependencies into `dimedb`:

| Folder | What it holds |
|---|---|
| [`replication/`](replication/src/lib.rs) | Asynchronous TCP log shipping and warm `Standby` replicas (`dimedb-replication`) |
| [`consensus/`](consensus/src/lib.rs) | Raft-based RPO=0 consensus replication and unattended automatic failover (`dimedb-consensus`) |
| [`wasm/`](wasm/src/lib.rs) | Sandboxed WebAssembly rules, hot-swap, shadow mode, and schema-driven `DynamicEngine` (`dimedb-wasm`) |
| [`cli/`](cli/src/main.rs) | The `dimedb` CLI (`diff`, `plan`, `gen`, `export`, `feed`) and `dimedb.toml` schema tooling (`dimedb-cli`) |
| [`http/`](http/src/lib.rs) | An HTTP server for the example application, for demos and benchmarks (`dimedb-http`) |
| [`examples/axum/`](examples/axum/src/main.rs) | The database inside an ordinary web application |
| [`bench/`](bench) | Benchmarks; `bench/rivals/` does the same work on other databases |

## When dimeDB fits, and when it doesn't

Figures are from [the suite](bench/results/2026-11-27-193351-slices-suite.rNTp5s/)
on 4 virtual CPUs, in 5 s runs of transfers (one account debited, another
credited): 10 million accounts in-process, and 10,000 over HTTP, where the
server had 2 of the CPUs. Reopening is from
[`bench recover`](bench/results/2026-11-27-slices-open-10m-raw.txt).

| Shines when | Don't use it when |
|---|---|
| All the data fits in memory, with room for 2 to 3 copies (10 million accounts peaked at 5.3 GiB in the suite, most of it request IDs: 1 million still peaked at 3.5 to 3.7 GiB) | The data is, or will grow, larger than memory |
| One application process owns the data | Several application servers must write to it, or you need automatic failover with consensus |
| Many small writes are guarded by business rules (no overspending, holds that expire), each decided against the newest state | You need ad-hoc queries or SQL inside the engine (offline export to SQLite/JSONL and a change feed are available instead) |
| Clients retry, and a request ID must be applied at most once | The format will change without a clean close: a new version opens only [what the old one closed](#changing-the-program) |
| Many writes arrive at once and share flushes: about 345,000 to 400,000 transfers a second in-process between random accounts (up to 770,000 when most share two accounts), 113,000 to 128,000 over HTTP | Synchronous replication or automatic failover is required (asynchronous log shipping to a warm standby is available via the optional [`dimedb-replication`](replication/src/lib.rs) crate). This is a prototype, so keep no real data in it |
| Reads are frequent: 157,000 to 187,000 a second over HTTP | Cold-restarting a single instance with a lot of data must be instant: reopening 10 million accounts took 2.8 to 4 s with 64 MiB logs and 4.8 to 4.9 s with 1 GiB logs, or 5.3 to 5.5 s after the suite's loads, which leave more to read (rule-only deploys can hot-swap via [`dimedb-wasm`](wasm/src/lib.rs) without restarting, and process deploys can cut over to a warm `Standby` via [`dimedb-replication`](replication/src/lib.rs)) |
| Delay matters at moderate load: 99th percentile 1.2 to 1.4 ms for transfers at 10,000 a second over HTTP | Writes come one at a time, each waiting for the last: every one pays for a flush, about 4,300 to 4,800 a second in-process and 3,000 to 3,400 over HTTP |
| You want no database server to install, run or talk to | Multiple processes must write to the files directly, or you need authentication or TLS built in (rules in other languages can compile to Wasm via `dimedb-wasm`, and downstream consumers can use the change feed or SQLite/JSONL export) |

## What dimeDB will not become

The constraints are the point. The core `dimedb` crate will not get:

- data larger than memory;
- multi-writer sharing, consensus, or built-in networking (asynchronous log shipping to a warm standby lives in the separate [`dimedb-replication`](replication/src/lib.rs) crate);
- SQL, ad-hoc queries or reporting inside the engine (a change feed and offline `dimedb export` to SQLite/JSONL are available instead);
- authentication, TLS, or HTTP/2.

[The roadmap](docs/roadmap.md) says why, and which weaknesses we do mean to fix.

## How it works

```text
  call / call_async / submit                   read(&state)
              │                                      │
              ▼                                      ▼
  ┌───────────────────────────┐          ┌───────────────────────────┐
  │ Writer (single lock)      │          │ Readers' published copy   │
  │  1. request_id & window   │          │  (flushed state only)     │
  │  2. check (Rust or Wasm)  │          └───────────────────────────┘
  │  3. check_invariants      │                       ▲
  │  4. apply to writer copy  │                       │ 2. publish writes
  │  5. append to batch       │                       │
  └─────────────┬─────────────┘                       │
                │ batch (group commit)                │
                ▼                                     │
  ┌───────────────────────────┐   1. append + fsync   │
  │ Flusher thread            ├───────────────────────┼──► WAL (log-*)
  │  • wakes waiting callers  │                       │
  │  • change feed (subscribe)├───────────────────────┴──► Subscribers /
  │  • bounded shipper chan   │                            Standby replicas
  └─────────────┬─────────────┘
                │ on log rotation
                ▼
  ┌───────────────────────────┐          ┌───────────────────────────┐
  │ Housekeeper thread        │          │ Lookup worker pool        │
  │  • writes ids-* files     │          │  (max_concurrent_lookups) │
  │  • copies state slices    │          │  searches logs & ids-*    │
  │  • updates manifest       │          │  for expired request_ids  │
  │  • enforces disk_limit    │          └───────────────────────────┘
  └───────────────────────────┘
```

Every command passes through one serialized writer lock against the newest
in-memory state (including changes currently being flushed), then group-commits
to the WAL on a dedicated flusher thread. Once `fsync` returns, the committed
row writes are applied to the readers' published copy, replies are sent, and
live change-feed subscribers and standby shippers receive the committed batch.
A background housekeeper turns closed logs into `ids-*` files, saves the state
incrementally in `slice-*` files, updates `manifest`, and enforces `disk_limit`.

The state is tables of rows ([`src/table.rs`](src/table.rs)), and an
application implements [`Program`](src/program.rs): `check` judges a command and
says which rows to write. dimeDB makes the writes.
[`src/app.rs`](src/app.rs) is an example (seats that can be held and sold,
balances that cannot be overspent, fees that take a share of a balance):

```rust
#[derive(Debug, Clone, Default, PartialEq, Eq, Tables)]
#[dimedb(writes = Write)]
pub struct State {
    #[dimedb(table = 1)]
    pub seat_count: Table<(), u64>,
    /// Held or sold seats, by number, and by buyer.
    #[dimedb(table = 2)]
    pub seats: Table<u64, Seat, ByBuyer>,
    #[dimedb(table = 3)]
    pub accounts: Table<u64, Account>,
}

// In `check`, a debit:
Accept(vec![Write::Accounts(Row::Put(id, now))], Reply::Balance(now.balance))
```

- A write is a whole row put in place of whatever was there, or a row deleted.
  The derive makes the `Write` type, a variant for each table.
- Since a write replaces its row, the state can be saved a few rows at a time
  while writes go on, and put right by making the writes since. Nothing the
  application writes can break that.
- A table can have an index, a second way to find its rows (seats by buyer). It
  is kept up to date with the rows and rebuilt when they are read back, never
  stored.
- Every field of the state is a table with a tag. A table can be added without a
  new `Program::VERSION`: older files have none of its rows. Removing one is a
  new version.

How rows, commands and replies are stored is derived, not written by hand
([`src/wire.rs`](src/wire.rs)):

```rust
#[derive(Encode, Decode)]
pub enum Seat {
    #[dimedb(tag = 1)]
    Held { buyer: u64, until_ms: u64 },
    #[dimedb(tag = 2)]
    Sold { buyer: u64 },
}
```

A struct is stored as its fields, in the order declared. An enum is stored as
its variant's tag, one byte, then that variant's fields. Every variant must name
its tag, so moving variants around changes nothing. Reordering, adding, removing
or retyping fields, or changing a tag, does change the format: raise
`Program::VERSION` when it does ([Changing the program](#changing-the-program)).
Numbers, `bool`, `String`, `Option`, `Box`, `Vec`, `BTreeMap`, `BTreeSet` and
small tuples are supported. A type can implement `Encode` and `Decode` by hand
instead. Derived implementations compute a compile-time layout fingerprint
(`Encode::LAYOUT_HASH` and `Tables::TABLE_LAYOUTS`) that is stored in the
database's `schema` file and verified on open: changing a row's or reply's
layout or removing a table without raising `Program::VERSION` is refused with
`OpenError::Schema`, while adding a new table or reordering enum variants with
the same tags is allowed.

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
- A full log is replaced by a new one. A background thread then saves the next
  share of the state, and removes the files no longer needed.

## Saving the state

So that opening does not replay every log, the state is saved as it goes, a
**slice** at a time. Each time a log is closed, a background thread copies the
next rows, in the order of tables and keys, from the copy readers see. It takes
them a few thousand at a time, so changes keep being shown in between, and writes
them to a file. A **pass** over every row takes `pass_logs` logs, so each log
costs about the same, however much data there is.

The rows in a slice are not all from one moment. Opening loads every slice still
needed, then makes every write since the oldest of them began. A write replaces a
whole row, so this gives the exact state. A **manifest** lists the slices that
count and where opening starts.

`Options::snapshots` says how:

| Setting | Default | |
|---|---:|---|
| `pass_logs` | 4 | Closed logs over which every row is copied. Fewer make opening quicker and write more |
| `chunk_rows` | 4096 | Rows copied at a time. Changes wait to be shown to readers meanwhile, under 0.3 ms for rows of 32 bytes ([raw](bench/results/2026-11-27-slice-cost-raw.txt)) |

A step goes no further in a table than the last row it had when the step got
there, so rows added meanwhile do not keep it there. Every row is copied at once,
and the earlier slices dropped, when the step is `pass_logs` logs behind, when a
pass has taken longer than that, after a new program version and when tables are
added. So the logs replayed stay within about twice `pass_logs`, whatever rows
come and go. `Engine::close` writes the whole state to one file.

## What a reply promises

| Reply | Meaning |
|---|---|
| `Done` | The change is flushed and will be there after recovery |
| `Rejected` | Nothing changed. What the decision looked at was flushed |
| `KeyExpired` | The request ID is older than the retry window. Nothing changed now |
| `KeyTooNew` | The request ID is too far ahead of the clock. Nothing changed |
| `DiskFull` | The files are at their size limit. Nothing changed |
| `TooManyRows` | The change's rows would pass the row limit. Nothing changed |
| `TooManyIds` | The limit of request IDs held is reached. Nothing changed |
| `Unknown` | The disk failed. Reopen and retry the same request ID |

A retried request ID is applied at most once. The same ID with a different
command is refused. After a failed write or flush, or a failure saving the state, the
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
`Engine::lookup_async` runs these searches on a bounded worker pool
(`Options::max_concurrent_lookups`, default 4); the demo HTTP server also caps
concurrent searches at 4 and answers excess requests with `503 busy`.

### What a window costs

Memory for each change in the retry window. Disk, in ID files, for each change
in the **lookup window** (`Limits::lookup_window_ms`; the server's
`--lookup-window`, 1 hour).

Files are removed when a new log starts, or every second while the disk limit is
reached, so a database that goes quiet keeps them. A client whose clock runs
ahead keeps one up to 5 minutes longer.

### Disk limit

With `Options::disk_limit` (the server's `--disk-limit-mb`; off by default), new
changes are refused with `DiskFull` (HTTP 507) while the files, plus room for
one more log and twice the last slice, would pass the limit. Retries, refusals, reads
and lookups still work, and changes are taken again as ID files expire. It is
checked when a log closes, so a burst can pass it by up to a log.

A server started with `--retry-window 0` keeps every ID. A database that has
forgotten IDs refuses to open that way.

### Capacity limits

All the data and every remembered request ID are in memory. Two limits, both off
by default, stop either growing without end:

| Limit | Server flag | Refuses, with HTTP 507 |
|---|---|---|
| `Limits::max_rows`: rows over every table | `--max-rows` | A change that would leave more rows than the limit, and more than there are: `too_many_rows` |
| `Limits::max_request_ids`: request IDs held in memory | `--max-request-ids` | Any new change while that many are held: `too_many_request_ids` |

A refusal changes nothing and is not stored, so a retry of the same key is
judged again. Retries of accepted requests, the program's own refusals, reads and
lookups are still answered. Changes that add no rows, or remove some, pass the
row limit. The limit of request IDs refuses those too.

With a retry window, IDs are forgotten a 32nd of the window at a time, so each
may count for that much longer than the window, and changes are taken again as
they go. Without one they are never forgotten: once the limit is reached, new
changes are refused until the database is reopened with a higher one.

Neither limit is checked on recovery. A database reopened with a lower one keeps
what it has, and only refuses what would add to it.

## Files

| File | What it is |
|---|---|
| `log-<generation>` | Changes, in the order accepted. Preallocated |
| `ids-<generation>` | The request IDs and replies of that log. Kept for the lookup window, or for ever without a retry window |
| `slice-<generation>` | Some rows of the state, copied after the earlier logs were closed |
| `whole-<generation>` | The whole state after every earlier log, written by `Engine::close` |
| `manifest` | The slices and whole state that count, and where opening starts |
| `schema` | Layout fingerprints for each table and reply, plus optional `dimedb.toml` text |
| `spare` | Zeros, ready to become the next log |
| `LOCK` | Keeps a second process out |

The log size is `Options::log_size`, or `--log-mb` (64). On Unix, database and
backup directories are created with mode `0700` and files (including CLI
exports) with mode `0600`. Stray non-database entries or subdirectories (such as
`lost+found`) are ignored by disk-usage accounting. Every file records the
version of the program that wrote it
([Changing the program](#changing-the-program)). Directories made before the
rename to dimeDB are refused, as are those made by earlier formats of dimeDB,
which includes any made before files recorded a version. There is no conversion
between dimeDB's own formats.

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

`db.close()` stops the database tidily: it writes the whole state to one file,
so that the next open replays nothing, and so that a
[new version of the program](#changing-the-program) can open it. Dropping the
engine is safe too, but does neither.

### Backups

```rust
let copied = db.backup("backups/monday".as_ref())?;
```

`db.backup(path)` copies the running database to a new directory, which must not
exist yet.

- The copy holds everything acknowledged before the call, and perhaps some of
  what came after.
- It is made in `<path>.partial`, and renamed to `path` once it is sure to last.
  A crash leaves `<path>.partial` behind, which must be removed before the next
  backup to that path.
- It starts a new log. Reads and writes go on, but no state is saved during
  the copy, so a long one can hold up writers
  (`Options::max_pending_logs`).
- To restore, stop the application, move the copy into place and open it as the
  database, with the same version of the program and a retry window if there was
  one.
- **Restoring goes back in time.** Changes made after the backup are gone, and
  so are their request IDs: retrying one can apply it to the restored database,
  and a lookup there can say it was never applied.
- The copy is on whatever disk `path` is on. Getting it to another machine is up
  to you.

### Schema config and CLI (`dimedb`)

Instead of maintaining row structs, table tags, limits and invariants by hand,
you can declare them in a `dimedb.toml` file and use the [`dimedb`](cli/src/main.rs) CLI:

```sh
cargo run --release -p dimedb-cli -- diff new.toml --old old.toml --fail-on-breaking
cargo run --release -p dimedb-cli -- plan new.toml --db data/demo --out plan.md
cargo run --release -p dimedb-cli -- gen dimedb.toml --lang rust --out src/schema.rs
cargo run --release -p dimedb-cli -- gen dimedb.toml --lang ts --out client/schema.ts
cargo run --release -p dimedb-cli -- export --config dimedb.toml --db data/demo --sqlite out.db --jsonl out.jsonl
cargo run --release -p dimedb-cli -- feed --config dimedb.toml --db data/demo --from-seq 1
```

- `diff` and `plan` classify every change as `ADDITIVE`, `REVIEW` (invariants),
  or `BREAKING` (requires raising `app.version` and implementing `upgrade_state`
  / `upgrade_reply`), and can compare directly against the `schema` file stored
  in a database directory (`--db`).
- `gen` emits typed Rust (`State`, `Write`, `IndexBy`, `Command`, `Reply`,
  `limits()`, `SCHEMA_TOML`, and `check_invariants()`) or TypeScript client
  types.
- `export` and `feed` decode a database's state files and logs directly from
  `dimedb.toml` without compiling a custom Rust binary, writing SQLite tables
  or NDJSON.

### Built-in invariants

[`src/invariants.rs`](src/invariants.rs) provides reusable checks and helpers for
common transactional rules: non-negative and bounded fields
(`check_non_negative`, `check_bounds`), balance debit/credit/transfer with
conservation (`debit_balance`, `credit_balance`, `transfer_balances`), unique
secondary keys (`check_unique_indexed`, `check_unique`), per-group active quotas
(`check_quota_indexed`), and expiring reserve-then-confirm holds (`Hold<H>`,
`reserve_hold`, `confirm_hold`, `cancel_hold`, `check_hold_transition`).

A `Program` can also implement `Program::check_invariants(state, writes, now_ms)`:
the engine runs it automatically on the writes returned by `check` before they
are applied, rejecting violations with `Outcome::Rejected`.

### Change feed

Every committed transaction is available as an ordered stream of
`ChangeEvent<P>`s ([`src/feed.rs`](src/feed.rs)):

```rust
let mut live = db.subscribe();            // live committed events after flush
let mut replay = db.subscribe_from(1)?;   // backfill from logs, then live
```

Offline readers can scan a directory's logs directly with `feed::read_feed` or
`feed::visit_feed`. When no subscribers are attached, publishing pays only a
single relaxed atomic load.

### Log shipping and warm standby (`dimedb-replication`)

Because logs store committed row writes rather than commands, a standby replica
applies writes directly without running `Program::check`. TCP log shipping and
`Standby` live in the separate [`dimedb-replication`](replication/src/lib.rs)
crate so the core `dimedb` library stays purely embedded with no networking
code; the core only exposes a transport-agnostic `Engine::log_shipper()` /
`Engine::attach_shipper()` hook:

```rust
use dimedb::Options;
use dimedb_replication::{ReplicationConfig, ReplicationServer, Standby};

// Loopback (auth_token optional):
let server = ReplicationServer::bind(&primary, "127.0.0.1:9000")?;
primary.backup("data/standby".as_ref())?;

let mut standby = Standby::<App>::open("data/standby".as_ref(), Options::default())?;
standby.follow_tcp(server.local_addr())?;
let balance = standby.read(|s| s.accounts[&7].balance);

// Promote to a writable Engine (e.g. for failover or zero-downtime deploy):
let new_primary: Engine<App> = standby.promote(Options::default())?;
```

For non-loopback binds, `ReplicationServer::bind_with` requires a non-empty
pre-shared `ReplicationConfig::auth_token` (matched in constant time via
`Standby::follow_tcp_with_token`), enforces `max_connections` (default 16) and
handshake/write timeouts, and ships live batches over a bounded channel so a
stalled standby is disconnected (and backfills on reconnect) rather than
stalling or exhausting memory on the primary. Because the TCP transport itself
is unencrypted, run non-loopback replication over an encrypted tunnel
(WireGuard, Tailscale, SSH, or a TLS proxy).

In-process log shipping (`Engine::attach_shipper` + `Standby::follow_channel`)
is also available. Promoted standbys preserve committed request IDs so in-flight
client retries continue to apply at most once. Replication is asynchronous and
does not include automatic failover or consensus.

### WebAssembly rules, hot-swap, and shadow mode

[`dimedb-wasm`](wasm/src/lib.rs) runs `check` inside a persistent, sandboxed
`wasmtime` instance for any `Program` whose state derives `Tables`, exposing
`host_get`, `host_find` (secondary indexes), `host_emit_put`, and
`host_emit_delete` over the wire encoding.

```rust
use dimedb_wasm::{CompiledRules, WasmConfig, WasmRuntime, shadow_checker};

// Compile off-lock, then hot-swap into a running Engine without restarting:
let compiled = CompiledRules::compile(&wasm_bytes, WasmConfig::default())?;
let rt = WasmRuntime::<App>::from_compiled(&compiled, Reply::Invalid)?;
db.set_checker(Some(rt.into_checker()))?;

// Or shadow a candidate Wasm module against the live rules before cutting over:
let candidate = WasmRuntime::<App>::new(&v2_bytes, WasmConfig::default(), Reply::Invalid)?;
let (checker, report) = shadow_checker::<App>(None, candidate, 64);
db.set_checker(Some(checker))?;
```

- **Sandboxed:** `WasmConfig` bounds each `check` call with Wasmtime fuel
  metering (`consume_fuel`, `fuel_per_check` default `200_000`), linear memory
  limits (`max_memory_bytes` default 16 MiB), and per-call write caps
  (`max_writes_per_check` default `1024`, `max_write_bytes_per_check` default
  1 MiB). Traps or limit exhaustion reject cleanly without affecting the writer.
- **Zero-restart deploys:** Pre-compiling takes ~2.5 ms off-lock and swapping
  into `Engine::set_checker` takes tens of microseconds with all state kept in
  memory. Pass `db.set_checker(None)` to roll back to native `Program::check`.
- **Shadowing:** `shadow_checker` evaluates the candidate module on live
  commands alongside the active rules and records exact `Verdict` mismatches in
  `ShadowReport` without affecting live writes or replies.
- **Schema-driven dynamic mode:** [`dimedb_wasm::dynamic::DynamicEngine`](wasm/src/dynamic.rs)
  drives `Engine` directly from `dimedb.toml` (validating unique table tags in
  `1..=32`) + a `.wasm` rule module with a JSON command/reply/read/lookup API
  (no compiled Rust row structs required), enabling sealed hosts like Unsworn to
  embed dimeDB and expose commands as at-most-once MCP tools.

### From async code

```rust
let outcome = db.call_async(3, Command::Debit { account: 7, amount: 1 }).await?;
let found = db.lookup_async(3).await?;
```

These work on any async runtime; the library depends on none.

- `call_async` submits the command **when it is called**. Dropping the future does
  not withdraw it.
- Submitting can still block the calling thread: it waits for the lock commands
  are judged under and, while a batch is full, for the flusher to take it. That
  is as long as a flush takes, or longer while the flusher waits for the
  housekeeper
  (`Options::max_pending_logs`).
- `lookup_async` searches the files for an expired key on a bounded worker pool
  of at most `Options::max_concurrent_lookups` threads (default 4).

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
curl -H "Idempotency-Key: $(uuidgen --time-v7)" -d '{"id":8,"balance":0}' localhost:8080/accounts
curl -H "Idempotency-Key: $(uuidgen --time-v7)" -d '{"to":8,"amount":5}' localhost:8080/accounts/7/transfer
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
| `--max-rows` | 0 | [Refuse growth past this many rows](#capacity-limits); 0 for no limit |
| `--max-request-ids` | 0 | [Refuse new changes while this many keys are held](#capacity-limits); 0 for no limit |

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
and the saving of the state too. In half its runs request IDs expire, and each
run picks its own mix of commands, and how quickly and in what chunks the state
is saved, with writes going on between chunks. It checks that each step writes in
proportion to the logs it takes in, and that old files stop being needed. Now and
then it closes the database
cleanly, and backs it up, sometimes cutting the copy short. The database's clock
also runs ahead by more than the window and is later put right. It compares each recovery with its own record of what was accepted.
After each recovery it looks up forgotten IDs and checks the answers. A request
ID that was refused as expired, or looked up as never to be applied, must never
be applied later. It is also run with twenty-one bugs planted on purpose, and
must find each.

On 2026-11-27, 100,000 runs (100 million operations, 1.45 million recoveries,
1.27 million saves of a share of the state, 2.0 million lookups, 48,000 clean
closes, 56,000 backups, 100,000 clock jumps, 16 million answers that a request
would never be applied) found no violation.
That shows nothing about faults the fake directory doesn't model, and the
simulator does not change the program's version. The default 1,500 runs missed a
bug that 100,000 found, so run the long pass after changing recovery.

The simulator drives the core, not the threads in
[`src/engine.rs`](src/engine.rs). [`tests/file.rs`](tests/file.rs) and
[`http/tests/http.rs`](http/tests/http.rs) cover those on real files and sockets.
Both kill a real process with `kill -9`, which tests a process crash, not a power
cut. The simulator's databases are also too small for opening to start threads; a
test in [`src/store.rs`](src/store.rs) covers that.

## Recovery

Opening reads the manifest, loads the whole state and slices it lists, then
replays the logs from where it says, making every write since the oldest slice
began. With the default `pass_logs`, that is at most 9 logs once the housekeeper
has caught up, and usually fewer. Writes are made in the
order of their rows, which is about twice as quick as the order they came in
([raw](bench/results/2026-11-27-slice-cost-raw.txt)). It reads the ID files of
earlier logs that hold IDs not yet expired. Request IDs are put in their tables
in batches, on one thread for each processor, up to 8.

The last batch of the newest log may exist only in the operating system's
memory. Recovery appends a second copy of it, writes zeros over the rest of that
log, and flushes before anyone sees the batch. Rewriting the batch in place was
the first plan, and the simulator shows that loses acknowledged changes when
power fails during the rewrite.

The database refuses to open if the manifest, a file it lists or an ID file it
names is missing or damaged, a log after it is missing, an older log
does not reach the next, or an unreadable batch is followed by a later one. No
crash explains any of these. It also refuses files written by a later version of
the program, and changes or slices written by an earlier one
([Changing the program](#changing-the-program)).

## Changing the program

- **Rule-only changes (same wire format):** with [`dimedb-wasm`](wasm/src/lib.rs),
  compile the new Wasm module off-lock (`CompiledRules::compile`) and hot-swap
  it via `Engine::set_checker`—no restart, no `Engine::close`, and all state
  stays in memory. Use `shadow_checker` beforehand to compare live verdicts.
- **Wire-format / schema changes:** run `dimedb diff` / `dimedb plan` to check
  compatibility, then raise [`Program::VERSION`](src/program.rs):

1. Raise `VERSION`.
2. Write `upgrade_state` and `upgrade_reply`, which read what the earlier version
   wrote.
3. Stop the old release with `Engine::close`, and see that it returns `Ok`.
4. Start the new one.

The constraints:

- **Changes are never converted.** A new version reads only an earlier one's
  whole state and stored replies.
- A database that was not closed cleanly does not open with the new version.
  Open it with the old one and close it. Nothing has been changed.
- Once the new version has opened it, earlier versions no longer can. To go back,
  there has to be a copy made before.
- With a lookup window, ID files written by the old version stay for that long,
  so `upgrade_reply` has to read every version whose files may remain.
- Keep the encoding of commands the same. Otherwise a retry of a request made
  before the upgrade is refused as a reuse of its ID. It is not applied twice.
- The first save after an upgrade copies every row, straight away.

The HTTP server and the axum example do not call `close` yet.

## Benchmark

```sh
cargo run --release --bin bench -- run data/transfers 5
cargo run --release --bin bench -- spread data/spread 10000 5
```

`run` measures a hot pair of accounts, a separate seat rush, and indexed reads
alongside hot transfers. `spread` picks two distinct accounts
per transfer. One transfer debits one account and credits the other in one
request. `transfers_s` counts confirmed transfers, not individual row writes;
`p50_us` and `p99_us` time a request through its reply. The timed window omits
warm-up and the drain, but the balance checks include both. The hot and spread
tests check the balances and counters again after reopening. Use throwaway
paths: the benchmark deletes its database directories.

### The suite

```sh
bench/suite.sh            # dimeDB against TigerBeetle; needs Docker and 4 CPUs; about 40 minutes
```

TigerBeetle is the rival that matters, so the suite runs only dimeDB and it:
first `compare-scale.sh` (no HTTP, 1 and 10 million accounts), then
`compare-http.sh`. Both take `[repetitions] [seconds]` (3 and 5).

Contention is the share of transfers that go between the same two hot accounts,
from 0 to 1. The rest go between distinct random accounts. The suite measures 0,
10, 50 and 90 percent. The levels run one after another on the same database, so
later ones find more transfers already stored.

| Variable | Script | Default |
|---|---|---|
| `SYSTEMS` | `compare-scale.sh` | `dimedb tigerbeetle`; also `sqlite`, `tigerbeetle-own` |
| `SYSTEMS` | `compare-http.sh` | `dimedb tigerbeetle`; also `postgres`, `postgres-batch`, `redis` |
| `ACCOUNTS_LIST` | `compare-scale.sh` | `1000000 10000000` |
| `OUTSTANDING` | `compare-scale.sh` | `1 1000 10000` |
| `CONTENTION` | `compare-scale.sh` | `0 10 50 90` |
| `TB_MODES` | `compare-scale.sh` | `plain`; add `balance` to read the balance too |
| `LOADS` | `compare-http.sh` | `scenario:connections:rate[:contention]` |
| `TB_CLIENTS` | `compare-http.sh` | 1; TigerBeetle clients in the HTTP server |
| `TB_WRITERS` | `compare-http.sh` | 1; how many of them write, the rest read |
| `ACCOUNTS` | `compare-http.sh`, `long-run.sh` | 10000 |

TigerBeetle is measured with one client: in a [sweep of 1 to 16
clients](bench/results/2026-11-27-tb-writers-raw.txt), more of them did not make
transfers meaningfully faster, and reads mixed with transfers got slower. Two
writing clients did lower the 99th percentile of transfers, from about 31 to 21
ms.

At 10 million accounts, TigerBeetle as set up here reserves 8 GiB of memory.

Every system does the same transfer, and each reports `transfers_s`. Over HTTP,
balances are checked exactly for the first 100,000 accounts; with more, transfers
among the others are checked by their replies only. The debit numbers elsewhere
in this file are not transfer results. The debit loads remain: `bench run-debit`
and `spread-debit`, and `hot`, `spread`, `mixed` and `fee` for the HTTP load.

Not part of the suite:

```sh
bench/compare.sh          # in-process, with SQLite, Postgres and Redis; needs Docker; about 20 minutes
bench/long-run.sh         # a minute of debits, then kill -9 and reopen
cargo run --release --bin bench -- recover data/recover   # opening, saving the state
cargo run --release --bin bench -- slice-cost 10000000    # copying and replaying in memory
cargo run --release -p dimedb-wasm --bin wasm-bench -- /tmp/rules_v1.wasm /tmp/rules_v2.wasm 2  # native vs Wasm rules + hot-swap
```

Results, all since the state has been saved in slices:
[the suite](bench/results/2026-11-27-193351-slices-suite.rNTp5s/) (dimeDB and
TigerBeetle, with a [chart](bench/results/2026-11-27-193351-slices-suite.rNTp5s/comparison.html)),
[opening and saving with 10 million accounts](bench/results/2026-11-27-slices-open-10m-raw.txt),
[writers while slices are saved](bench/results/2026-11-27-slices-stall-raw.txt),
[copying and replaying in memory](bench/results/2026-11-27-slice-cost-raw.txt) and
[TigerBeetle with 1 to 16 clients](bench/results/2026-11-27-tb-writers-raw.txt).
SQLite, Postgres and Redis have not been run again since.

## Missing, and known limits

[The roadmap](docs/roadmap.md) says which of these we mean to fix.

- **Request IDs are most of the memory**, even with a retry window. Without a
  window they grow for as long as it runs, in memory and as ID files, one for
  each log, all of which opening reads. `Limits::max_request_ids` stops that
  growth in memory by refusing new changes ([Capacity limits](#capacity-limits)).
- **ID files grow with the lookup window** and the rate of changes. Without
  `--disk-limit-mb` nothing caps it.
- Looking up an expired key reads every log, and slows as ID files pile up.
- With a retry window, each save reads the header of each ID file still needed,
  so housekeeping also slows as they pile up.
- **Saving the state writes more than a log's changes**: after each log, one part
  in `pass_logs` of all the rows, whether or not they changed (76 MiB a log of
  305 MiB with 10 million accounts).
- If the server's clock jumps ahead by more than the window, keys are refused as
  expired until real time catches up with the newest time the database has
  stored. Accepting a change stores its time, and so does refusing a key as
  expired, so that the refusal holds after a restart with the clock set back.
  A restart before either has happened forgets the jump.
- With more than `Options::max_pending_logs` (4) closed logs that the
  housekeeper has not dealt with, the flusher waits for it, which holds up every
  writer and lookup, though not the library's reads. `None` turns that off, and
  logs can then pile up.
- All data must fit in memory twice, plus the bytes of the slice being written.
  Opening and closing need a whole file's bytes as well, when there is one.
  `Limits::max_rows` caps how many rows there are, not their size.
- **State must be tables.** Anything else, such as a counter or a list, is a
  table too: a counter is a table with one row, and a list one keyed by
  position.
- **Layout fingerprints catch derived format changes**, but hand-written
  `Encode`/`Decode` implementations that leave `LAYOUT_HASH` at `0` are not
  checked automatically. Tables added, and enum variants reordered with the same
  tags, are harmless.
- **Asynchronous replication only.** `Engine::backup` makes a point-in-time
  copy, and the optional [`dimedb-replication`](replication/src/lib.rs) crate
  ships committed batches to a warm `Standby` with explicit promotion
  (`Standby::promote`), but replication is asynchronous with no automatic
  failover or consensus. The HTTP server and the axum example do not expose
  backups or replication yet.
- Every open appends a copy of the last batch, which uses space and can grow a
  log past its size. It also rewrites the unused part of that log, so large logs
  open slowly.
- Closing waits for a save in progress. `Engine::close` also writes the whole
  state, so it takes longer with more data: 1.2 to 1.5 s with 10 million
  accounts.
- Reads and publishing share one lock, so a slow read delays replies.
- A full batch makes whoever submits wait for the disk, or the housekeeper. In
  the HTTP server that holds up reads too.
- No built-in TLS, HTTP/2, HTTP authentication or in-engine SQL (TCP replication supports a pre-shared `auth_token`, mandatory off loopback, and should run over an encrypted tunnel).

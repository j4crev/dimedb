# What we mean to fix, and what we won't

## Identity

dimeDB is a durable state machine for one process's business rules, called as a
function. All the data is in memory, one writer judges every change against the
newest state, and a request ID is applied at most once. The constraints are the
point: the speed and the simple promises come from what it refuses to do. A
weakness is worth fixing when it gets in the way of that, and not when fixing it
would make dimeDB something else.

## Weaknesses to fix

| Weakness | Why it fits the identity | Plan | Status |
|---|---|---|---|
| Nothing checked `Program::part` | It is the one rule an application must get right, and recovery gets the wrong state without a word if it is wrong | `check_parts`, for tests, set what a snapshot of what changed keeps against every change | Gone: the state is now tables, and a write replaces its row whole, so the store knows which writes replace each other. There is no `part` to get wrong ([Tables](../src/table.rs)) |
| Writers were not slowed when snapshots fell behind | Logs piling up without end is a failure while the data still fits in memory | The flusher waits once too many closed logs have no snapshot | Done: `Options::max_pending_logs`. Under load it froze writers for seconds behind a large snapshot; see the next row |
| No schema changes | The database is compiled with the application, so any release may change the format. Without a way over, data lasts one release | A version in the state encoding. Upgrade only through a clean close that writes a whole snapshot, which the new binary decodes. Old logs are never replayed. No general migrations | Done: [`Program::VERSION`](../src/program.rs), `Engine::close` and [Changing the program](../README.md#changing-the-program) |
| Slow reopening: 8 to 14 s with 10 million accounts, and about 1 s per GiB of log to rewrite its unused part | Every release restarts the database, so this is time out of service | A fast path after a clean close, and a stated budget for reopening | Done. Budget: reopening 10 million accounts with 64 MiB logs takes under 5 s. Request IDs are now put in their tables in batches, on several threads. With 10 million accounts and 64 MiB logs, reopening went from 9 to 13 s to 3.5 to 4.5 s ([before](../bench/results/2026-11-27-open-times-10m-before-raw.txt), [after](../bench/results/2026-11-27-open-times-10m-after-raw.txt)); with 1 GiB logs from 13 to 10 s. Met on 4 virtual CPUs; not checked automatically. Larger logs are outside the budget. Left: IDs replayed from logs, still one at a time; the newest log's replaying and clearing; and housekeeping reading the header of every needed ID file at each snapshot |
| One copy of the data | Real data cannot be kept without a second copy | Consistent backups: copy the state files, ID files and closed logs a recovery needs. Closed logs no longer change, and a state file is never rewritten. Removal of files must wait for the copy | Done: `Engine::backup` copies the files a recovery needs while it runs; tested by the simulator (copies cut short refuse to open or are empty) and on real files ([Backups](../README.md#backups)). Asynchronous log shipping to a warm standby was added later; see below |
| Clock jumps are untested, including a refused key being accepted after a restart | Request IDs carry their time, so this is part of applying each at most once | Add clock jumps to the simulator, then fix what it finds | Done: it found that a key refused as expired during a jump could be applied after a restart with the clock put right. A refusal now waits until the time it rests on is stored, in a frame of its own if need be. Keys are still refused until real time catches up with the stored time |
| Writers froze for seconds behind merged and whole snapshots ([raw](../bench/results/2026-11-27-stall-raw.txt)) | A delay that grows with the data defeats the point of keeping it in memory | Copy the state from memory a slice at a time, so each log costs a fixed share, and list the slices in a manifest | Done, in [the store](../src/store.rs). Replaces deltas, merges and whole snapshots |
| Nothing ties the files together | A file left over, or from another backup, could be taken for the right one | One manifest naming each state file with its length and checksum | Done. The manifest is not kept twice, and log frames are tied by their log's ID and batch number, not chained by checksum |
| Delay with 10 million accounts is measured only in 5 s runs | A short run may miss rare, slow work | Runs long enough to meet several passes | Not started |
| Encoders are written by hand | "Compiled with the application" should not mean writing seven encoders and decoders | The language is Rust: a derive macro for the encoders, and for a starting `part`. No query language or compiler | Done for the encoders: `#[derive(Encode, Decode)]`, in the `dimedb-derive` crate, with a tag required on every enum variant. The example's bytes did not change. The state is now tables (`#[derive(Tables)]`), so `apply` and `part` are not written at all ([Tables](../src/table.rs)) |
| Changing a row's format without raising `VERSION` silently corrupted data | Developers and AI agents routinely add or reorder fields; silent corruption rules it out for real use | Compile-time layout fingerprints stored in a `schema` file and verified on open, plus declarative `dimedb.toml` with `plan`/`diff`/`gen` | Done: `Encode::LAYOUT_HASH` and `Tables::TABLE_LAYOUTS` checked on open (`OpenError::Schema`), and `dimedb-cli` (`diff`, `plan`, `gen` for Rust & TypeScript) |
| Common rules (non-negative balances, unique keys, expiring holds, quotas) had to be coded from scratch | Declarative invariants keep common rules bug-free without turning config into a language | Built-in invariant helpers and a `Program::check_invariants` hook enforced before writes are applied | Done: [`src/invariants.rs`](../src/invariants.rs), `Program::check_invariants`, and codegen from `[[invariants]]` in `dimedb.toml` |
| No way to inspect, report on, or stream data out of a database | Ops and analytics need to read data without putting SQL inside the engine | A committed change feed and offline export to SQLite and JSONL | Done: [`src/feed.rs`](../src/feed.rs) (`Engine::subscribe`, `subscribe_from`, `feed::read_feed`) and `dimedb export` / `dimedb feed` in [`cli/`](../cli/src/export.rs) |
| One copy of the data and deploy downtime on restart | A follower only applies row writes and never runs rules, giving a second copy, read scaling, and warm cutovers without consensus | Asynchronous log shipping over channel/TCP to a warm `Standby` with explicit `promote()` | Done: [`src/replication.rs`](../src/replication.rs) (`Engine::listen_replication_with`, `ReplicationConfig`, `attach_shipper`, `Standby::follow_tcp_with_token`, `Standby::promote`), with bounded shipper channels, connection/timeout caps, and required `auth_token` off loopback |
| Rules required Rust and a full restart to change | Recovery never re-runs rules, so `check` can run in-process in a sandboxed WebAssembly module and be swapped without reloading state | Generic host ABI on `Tables` (`get_encoded`, `find_encoded`, `decode_put`, `decode_delete`), `Engine::set_checker`, `wasmtime` runtime with fuel/memory/write limits, and live `shadow` verdict diffing | Done: [`wasm/`](../wasm/src/lib.rs) (`WasmRuntime`, `CompiledRules`, `DynamicEngine`, `shadow_checker`) and `Engine::set_checker`. Pure Wasm `check` is ~0.24–0.43 µs (up to 798k ops/s end-to-end with fuel metering on tmpfs); pre-compiled live hot-swap takes ~171 µs |

## Will not become

| Not this | Why |
|---|---|
| A database for data larger than memory | Holding everything in memory is where the speed comes from |
| Multi-writer or automatic failover with consensus | One writer in one process is what makes each decision simple and fast. Asynchronous log shipping to a warm standby is supported, but consensus is a different database |
| SQL, ad-hoc queries or reporting inside the engine | A query language brings back the boundary dimeDB exists to remove. Use the change feed or `dimedb export` to SQLite/JSONL instead |
| A server with authentication, TLS or HTTP/2 | The application around it does that. The [`http`](../http/src/lib.rs) crate stays a demo |

## Accepted, as rules for users

- **Request IDs take memory**: about 105 bytes for each change in the retry
  window. It is the price of applying each request once. Size the window for it.
  `Limits::max_request_ids` is the hard stop: new changes are refused while that
  many are held.
- **Keep `read` closures short.** Reads and publishing share a lock, so a slow
  read delays replies.
- **Looking up an expired key is slow**: it reads every log. It should be rare;
  `Engine::lookup_async` bounds concurrent file searches with
  `Options::max_concurrent_lookups` (default 4).

## Order

1. Say in the README what dimeDB will not become. Done.
2. Check `part`, and slow writers when snapshots fall behind. Done.
3. Upgrade through a whole snapshot, and reopen faster: under 5 s with 10
   million accounts and 64 MiB logs. Done.
4. Clock jumps in the simulator. Done, and the bug it found is fixed.
5. Backups. Done.
6. The derive macro. Done.
7. Schema in config (`dimedb.toml`), layout fingerprinting, and `plan`/`diff`/`gen`. Done.
8. Built-in invariants for common rules. Done.
9. Change feed and SQLite/JSONL export. Done.
10. Log shipping to a warm standby with promotion. Done.
11. WebAssembly rules, live hot-swap without restarting, and shadow-mode verdict comparison. Done.
12. Schema-driven `DynamicEngine` and Unsworn + MCP integration (`[dimedb]` embedded & remote modes, `ctx.call`, and at-most-once MCP tools with `lookup`). Done.

New features wait until 3 and 5 are done: together they decide whether dimeDB can
hold data that matters. Both are. Longer runs have no place in this order yet.

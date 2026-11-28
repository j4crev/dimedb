# What we mean to fix, and what we won't

## Identity

dimeDB is a durable, in-memory, embedded state machine for one process's
business rules, called as a function. All the data is in memory, one writer
judges every change against the newest state, and a request ID is applied at
most once. The constraints are the point: the speed and the simple promises
come from what the core refuses to do. A weakness is worth fixing when it gets
in the way of that, and not when fixing it would make the core something else.

Higher-level capabilities that introduce a network, runtime, or schema-tooling
boundary live in separate optional crates on top of `dimedb`:
[`dimedb-replication`](../replication/src/lib.rs) (TCP log shipping and warm
standbys), [`dimedb-wasm`](../wasm/src/lib.rs) (sandboxed Wasm rules, hot-swap,
and `DynamicEngine`), and [`dimedb-cli`](../cli/src/main.rs) (`dimedb.toml`
codegen, diff/plan, and offline export). The core `dimedb` crate stays purely
local and embedded with zero networking.

## Weaknesses to fix

| Weakness | Why it fits the identity | Plan | Status |
|---|---|---|---|
| Parts of reopening and housekeeping are still slow | Every release restarts the database, so this is time out of service | Speed up replaying and clearing the newest log; stop housekeeping reading the header of every needed ID file at each save | Done |
| Delay with 10 million accounts is measured only in 5 s runs | A short run may miss rare, slow work | Runs long enough to meet several passes | Not started |

## Will not become

| Not this | Why |
|---|---|
| A database for data larger than memory | Holding everything in memory is where the speed comes from |
| Multi-writer or automatic failover with consensus | One writer in one process is what makes each decision simple and fast. Asynchronous log shipping to a warm standby lives in the separate `dimedb-replication` crate, and consensus is a different database |
| SQL, ad-hoc queries or reporting inside the engine | A query language brings back the boundary dimeDB exists to remove. Use the change feed or `dimedb export` to SQLite/JSONL instead |
| A server with authentication, TLS or HTTP/2 | The application around it does that. The core crate has no networking, and [`http`](../http/src/lib.rs) stays a demo |

## Accepted, as rules for users

- **Request IDs take memory** for each change in the retry window. It is the
  price of applying each request once. Size the window for it.
  `Limits::max_request_ids` is the hard stop: new changes are refused while that
  many are held.
- **Keep `read` closures short.** Reads and publishing share a lock, so a slow
  read delays replies.
- **Looking up an expired key is slow**: it reads every log. It should be rare;
  `Engine::lookup_async` bounds concurrent file searches with
  `Options::max_concurrent_lookups` (default 4).

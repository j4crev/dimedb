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
[`dimedb-replication`](../replication/src/lib.rs) (asynchronous TCP log shipping
and warm standbys), [`dimedb-consensus`](../consensus/src/lib.rs) (opt-in Raft
RPO=0 replication and unattended automatic failover for embedded clusters),
[`dimedb-wasm`](../wasm/src/lib.rs) (sandboxed Wasm rules, hot-swap, and
`DynamicEngine`), and [`dimedb-cli`](../cli/src/main.rs) (`dimedb.toml` codegen,
diff/plan, and offline export). The core `dimedb` crate stays purely local and
embedded with zero networking.

## Weaknesses to fix

| Weakness | Why it fits the identity | Plan | Status |
|---|---|---|---|
| Parts of reopening and housekeeping are still slow | Every release restarts the database, so this is time out of service | Speed up replaying and clearing the newest log; stop housekeeping reading the header of every needed ID file at each save | Done |
| Delay with 10 million accounts is measured only in 5 s runs | A short run may miss rare, slow work | Runs long enough to meet several passes | Not started |
| Full-pass slicing rewrites untouched cold rows at 50M–100M+ rows | At very large table sizes with hot working sets, copying `1 / pass_logs` of all rows per 64 MiB log creates avoidable write amplification | Leverage `CowBTreeMap` structural sharing (e.g. `dirty_seq` node tagging or `NodeArc` pointer diffing against the prior checkpoint) to checkpoint only mutated key ranges | Not started |

## Accepted, as rules for users

- **Request IDs take memory** for each change in the retry window. It is the
  price of applying each request once. Size the window for it.
  `Limits::max_request_ids` is the hard stop: new changes are refused while that
  many are held.
- **Long-lived `read` closures pin a CoW snapshot.** Reads are lock-free and do
  not block publishing or write replies, but holding a read open delays freeing
  superseded B-tree nodes along mutated paths.
- **Looking up an expired key is slow**: it reads every log. It should be rare;
  `Engine::lookup_async` bounds concurrent file searches with
  `Options::max_concurrent_lookups` (default 4).

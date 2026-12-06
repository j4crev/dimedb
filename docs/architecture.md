# Architecture & Storage

## Execution flow

```text
  call / call_async / submit                            read(&state)
              │                                               │
              ▼                                               ▼
  ┌───────────────────────────┐                  ┌───────────────────────────┐
  │ Writer (single lock)      │                  │ Readers' published copy   │
  │  1. dedupe & retry window │                  │  (flushed state only)     │
  │  2. run check (Rust/Wasm) │                  └─────────────▲─────────────┘
  │  3. verify invariants     │                                │
  │  4. apply to writer copy  │                                │ 2. publish writes
  │  5. queue in commit batch │                                │
  └─────────────┬─────────────┘                                │
                │ group-commit batch                           │
                ▼                                              │
  ┌───────────────────────────┐                                │
  │ Flusher thread            │                                │
  │  1. append + fsync to WAL ├──► WAL (log-*)                 │
  │  2. publish to readers    ├────────────────────────────────┘
  │  3. wake waiting callers  │
  │  4. notify feed & standbys├──► Subscribers / Standby replicas
  └─────────────┬─────────────┘
                │ when WAL fills (log rotation)    lookup / lookup_async
                ▼                                    (expired keys only)
  ┌───────────────────────────┐                                │
  │ Housekeeper thread        │                                ▼
  │  • save ids-* from log    │                  ┌───────────────────────────┐
  │  • copy next slice-*      │                  │ Lookup worker pool        │
  │  • update manifest        │                  │  (max_concurrent_lookups) │
  │  • enforce disk_limit     │                  │  scans logs & ids-* on    │
  │  • prune obsolete files   │                  │  disk for expired keys    │
  └───────────────────────────┘                  └───────────────────────────┘
```

- Commands are judged one at a time, in order, under one lock against the newest
  in-memory state (including changes currently being flushed).
- Changes that arrive during a flush share the next one (group commit) on a
  dedicated flusher thread.
- The log stores committed row writes, not commands, so recovery never re-runs
  business rules.
- `Table` is backed by an `Arc`-node Copy-on-Write B+-tree (`src/btree.rs`).
  When a commit batch is handed to the flusher, it captures an O(1) CoW snapshot
  of the writer's state, sharing ~99.98% of B-tree nodes in RAM with only the
  root-to-leaf paths mutated during the in-flight `fsync` duplicated. Once
  `fsync` returns, the flusher atomically swaps the published `Arc<Snapshot>`
  pointer (wait-free `Engine::read`, zero lock contention with write replies),
  sends replies, and notifies live change-feed subscribers and standby shippers.
  Readers only ever see flushed changes.
- With a retry window (`Limits::retry_window_ms`), `Ids` keeps only the newest
  few seconds of request IDs hot in RAM `HashMap`s and compacts older durable
  buckets into cache-line-blocked Bloom filters (~2 bytes/ID) backed by `ids-*`
  files on disk.
- A full log is replaced by a new one. A background housekeeper thread then
  turns closed logs into `ids-*` files, saves the next slice of state, updates
  `manifest`, enforces `disk_limit`, and removes files no longer needed.

## Tables and wire format

The state is tables of rows ([`src/table.rs`](../src/table.rs)), and an
application implements [`Program`](../src/program.rs): `check` judges a command
and returns which rows to write, and dimeDB applies those writes. See
[`src/app.rs`](../src/app.rs) for a full example (seats that can be held and
sold, balances that cannot be overspent, fees that take a share of a balance):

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
  `#[derive(Tables)]` generates the `Write` enum, one variant per table.
- Because a write replaces its whole row, the state can be saved a few rows at a
  time while writes go on, and brought up to date by replaying writes since.
- A table can have a secondary index (e.g., seats by buyer). It is kept up to
  date with the rows and rebuilt on open, never stored on disk.
- Every field of the state is a table with a tag. A table can be added without a
  new `Program::VERSION`: older files have none of its rows. Removing one
  requires a new version.

Row, command, and reply serialization is derived ([`src/wire.rs`](../src/wire.rs)):

```rust
#[derive(Encode, Decode)]
pub enum Seat {
    #[dimedb(tag = 1)]
    Held { buyer: u64, until_ms: u64 },
    #[dimedb(tag = 2)]
    Sold { buyer: u64 },
}
```

A struct is stored as its fields in declaration order. An enum is stored as its
variant's 1-byte tag followed by that variant's fields. Every variant names its
tag, so reordering variants changes nothing. Reordering, adding, removing, or
retyping fields, or changing a tag, changes the wire format and requires raising
`Program::VERSION` ([Changing the program](guarantees.md#changing-the-program)).

Numbers, `bool`, `String`, `Option`, `Box`, `Vec`, `BTreeMap`, `BTreeSet`, and
small tuples are supported, or a type can implement `Encode` and `Decode` by
hand. Derived implementations compute a compile-time layout fingerprint
(`Encode::LAYOUT_HASH` and `Tables::TABLE_LAYOUTS`) that is stored in the
database's `schema` file and verified on open: changing a row's or reply's
layout or removing a table without raising `Program::VERSION` is refused with
`OpenError::Schema`, while adding a new table or reordering enum variants with
the same tags is allowed.

## Saving the state (sliced snapshots)

So that opening does not replay every log, the state is saved incrementally, a
**slice** at a time. Each time a log closes, the housekeeper clones one
`Arc<Snapshot>` from the published state in nanoseconds (zero lock contention
with readers or publishing) and writes the next share of rows from that single
instant in table and key order to a `slice-*` file. A **pass** over every row
takes `pass_logs` logs, so each log costs about the same regardless of dataset
size.

Opening loads every slice still needed, then replays every write since the
oldest slice's snapshot sequence. Because every write replaces a whole row, this
reconstructs the exact state. A **manifest** lists the active slices and where
replay begins.

`Options::snapshots` controls slicing:

| Setting | Default | Description |
|---|---:|---|
| `pass_logs` | 4 | Closed logs over which every row is copied. Fewer makes opening faster and writes more |
| `chunk_rows` | 4096 | Rows encoded per chunk inside a `slice-*` file (copied lock-free from a single-instant `Arc<Snapshot>`) |

A step goes no further in a table than the last row it had when the step
arrived, so concurrent inserts cannot trap it. Every row is copied at once (and
earlier slices dropped) when a step falls `pass_logs` logs behind, when a pass
takes longer than `pass_logs`, after a program version upgrade, or when tables
are added. Logs replayed on open therefore stay within roughly `2 * pass_logs`.
`Engine::close` writes the whole state to one `whole-*` file.

## Recovery

Opening reads `manifest`, loads the `whole-*` and `slice-*` files it lists, then
replays logs from the manifest's starting point (at most ~9 logs with the
default `pass_logs` once the housekeeper has caught up). Writes are applied in
row order, which is roughly twice as fast as arrival order
([raw](../bench/results/2026-11-27-slice-cost-raw.txt)). Opening also reads the
`ids-*` files of earlier logs that still hold unexpired request IDs, loading
them in parallel across up to 8 threads.

The last batch of the newest log may exist only in OS page cache. Recovery
appends a second copy of it, zeroes the remainder of that log, and flushes
before exposing the state. (Rewriting the batch in place was tested in the
simulator and loses acknowledged changes if power fails mid-rewrite.)

The database refuses to open if `manifest`, a referenced slice/whole file, or a
needed `ids-*` file is missing or damaged; if a later log is missing; if an
older log does not reach the next; or if an unreadable batch is followed by a
later one. It also refuses files written by a later `Program::VERSION`, and logs
or slices written by an earlier version ([Changing the program](guarantees.md#changing-the-program)).

## On-disk files

| File | What it is |
|---|---|
| `log-<generation>` | Committed row writes, in acceptance order. Preallocated |
| `ids-<generation>` | Request IDs and replies from that log. Kept for the lookup window, or forever without a retry window |
| `slice-<generation>` | A slice of rows copied after earlier logs closed |
| `whole-<generation>` | The whole state after all earlier logs, written by `Engine::close` |
| `manifest` | The active slices/whole file and where log replay starts |
| `schema` | Layout fingerprints for each table and reply, plus optional `dimedb.toml` text |
| `spare` | Pre-zeroed file ready to become the next log |
| `LOCK` | Exclusive lock preventing a second process from opening the same directory |

The log size is `Options::log_size` (or `--log-mb`, default 64 MiB). On Unix,
database and backup directories are created with mode `0700` and files
(including CLI exports) with mode `0600`. Stray non-database entries or
subdirectories (such as `lost+found`) are ignored by disk-usage accounting.
Every file records the `Program::VERSION` that wrote it.

## Ephemeral Copy-on-Write Branches

`Engine::fork_branch` (and `DynamicEngine::fork_branch` / `DynamicClusterNode::fork_branch`
in `dimedb-wasm`) creates an isolated in-memory [`Branch`] over a wait-free
published snapshot in O(1) time without touching the live writer, WAL,
publisher, change feed, or Raft log.

Under the hood, each `CowBTreeMap` / `CowBTreeSet` (both typed `Table<K, V, I>`
and `DynamicState`) pins the base snapshot strictly read-only in `TreeEpoch::pins`
and stages all branch mutations (`Some(value)` puts and `None` tombstones) in a
separate per-branch overlay tree:

- The primary writer never loses `writer_id` ownership and never triggers a full
  deep-clone.
- Reads, ordered scans, and secondary index lookups (`Table::find`, `find_json`)
  transparently merge the small overlay over the pinned base snapshot.
- `Branch::call` / `Branch::call_with_writes` enforces the same `Program::check`,
  `Program::check_invariants`, `Limits::max_rows`, and `request_id`
  deduplication rules as the primary engine, and `Branch::diff` returns the
  exact staged row puts and deletes in O(Δ) time.
- For bulk forking (e.g. spawning 100 agent sandboxes), call `Engine::snapshot`
  once and pass it to `Engine::fork_branch_from_snapshot` so every branch shares
  a single pinned base epoch. Dropping a branch unpins its epoch so
  `TreeEpoch` reclaims any superseded base nodes immediately.

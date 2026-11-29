# dimeDB

**D**urable **I**n-**M**emory **E**mbedded **D**ata**B**ase for transactional OLTP-style work.

dimeDB lives directly inside your
Rust process, with no query language or database server boundary.

Early-stage software; evaluate carefully before trusting it
with critical production data.

### Core embedded library

- The database engine (`dimedb`): WAL, sliced snapshots, idempotency, invariants, change feed
- `#[derive(Encode, Decode, Tables)]` with compile-time layout fingerprinting (`dimedb-derive`)

### Optional layers & tools

Built on top of the embedded core:

- The `dimedb` CLI (`diff`, `plan`, `gen`, `export`, `feed`) and `dimedb.toml` / `dimedb.lock` tooling (`dimedb-cli`)
- Asynchronous TCP log shipping and warm `Standby` replicas (`dimedb-replication`)
- Raft-based RPO=0 consensus replication and unattended automatic failover (`dimedb-consensus`)
- Declarative TOML rules & presets (`ledger`, `holds`), sandboxed WebAssembly rules with hot-swap & shadow mode, and schema-driven `DynamicEngine` (`dimedb-wasm`)

## How it works

1. **Serialized rules, lock-free reads of flushed state:** Commands are judged
   one at a time against the newest in-memory state, then group-committed to
   the WAL. Readers see a second published copy containing only flushed writes.
2. **State is tables of rows:** Your app derives `Tables`, `Encode`, and
   `Decode` and implements [`Program`](src/program.rs). `check` returns whole
   row puts/deletes; the engine applies them, logs results (not commands), and
   maintains any secondary indexes.
3. **Sliced snapshots:** A background housekeeper incrementally copies state to
   `slice-*` files and turns closed logs into `ids-*` files so restarts replay
   only a bounded number of logs.
4. **Compile-time schema safety:** Derived types embed layout fingerprints
   verified on open—accidental breaking layout changes are refused with
   `OpenError::Schema`.

See [docs/architecture.md](docs/architecture.md) for the full execution
diagram, sliced snapshots, recovery semantics, and on-disk file format.

## When dimeDB fits, and when it doesn't

Figures are from [the suite](bench/results/2026-11-27-193351-slices-suite.rNTp5s/)
on 4 virtual CPUs in 5 s transfer runs (debit one account, credit another):
10M accounts in-process, and 10,000 over HTTP (server on 2 CPUs). Reopening is
from [`bench recover`](bench/results/2026-11-27-slices-open-10m-raw.txt).

| Shines when | Don't use it when |
|---|---|
| All data fits in memory, with room for 2–3 copies (10M accounts peaked at 5.3 GiB in the suite, mostly request IDs) | The dataset is, or will grow, larger than memory |
| One process owns the state, or a small 3–5 node cluster runs [`dimedb-consensus`](docs/replication.md#raft-consensus--automatic-failover-dimedb-consensus) | Many independent writers must mutate files directly or scale writes horizontally past one leader |
| Small writes are guarded by strict business rules (no overspending, expiring holds), each decided against the newest state | You need ad-hoc queries or SQL inside the engine (offline export to SQLite/JSONL and a live change feed are available instead) |
| Clients retry and every `request_id` must apply at most once | Wire formats change without a clean close: a new `Program::VERSION` opens only [what the old one closed](docs/guarantees.md#changing-the-program) |
| Concurrent writes share flushes (group commit): ~345k–400k transfers/s in-process across random accounts (up to 770k hot), 113k–128k/s over HTTP | Writes arrive strictly one at a time, each waiting for `fsync` (~4,300–4,800/s in-process, 3,000–3,400/s over HTTP) |
| Reads are frequent (157k–187k/s over HTTP) and tail latency matters (1.2–1.4 ms p99 at 10k transfers/s over HTTP) | Cold-restarting a single large instance must be instant (reopening 10M accounts took 2.8–4.9 s; use [`dimedb-wasm`](docs/schema-and-wasm.md#webassembly-rules-hot-swap-and-shadow-mode) for zero-restart rule deploys, [`dimedb-replication`](docs/replication.md) for warm cutovers, or [`dimedb-consensus`](docs/replication.md#raft-consensus--automatic-failover-dimedb-consensus) for automatic failover) |
| You want no separate database server to install, run, or operate | You need built-in TLS, HTTP/2, or auth (replication and consensus require a pre-shared `auth_token` off loopback and expect an encrypted private network or tunnel) |

## Quick start

**1. Declare your schema** in `dimedb.toml`:

```toml
[app]
name = "Ledger"
version = 1

[[tables]]
name = "accounts"
key = "u64"
fields = [{ name = "balance", type = "u64", default = "0" }]

[[commands]]
name = "Deposit"
fields = [{ name = "account", type = "u64" }, { name = "amount", type = "u64" }]

[[commands]]
name = "Debit"
fields = [{ name = "account", type = "u64" }, { name = "amount", type = "u64" }]

[[replies]]
name = "Balance"
fields = [{ name = "balance", type = "u64" }]

[[replies]]
name = "Insufficient"
```

**2. Add `dimedb` and generate the Rust types** (or `--lang wasm-rust` for
Wasm rules, `--lang ts` for TypeScript clients):

```sh
cargo add dimedb
cargo install --git https://github.com/j4crev/dimedb dimedb-cli
dimedb gen dimedb.toml --lang rust --out src/schema.rs
```

**3. Write your rules and call the engine:**

```rust
mod schema;

use std::path::Path;
use dimedb::{Engine, Options, Outcome, Program, Row, Verdict};
use schema::{Account, Command, Reply, State, Write};

struct Ledger;

impl Program for Ledger {
    type State = State;
    type Command = Command;
    type Reply = Reply;
    const VERSION: u32 = schema::VERSION;
    const SCHEMA: Option<&'static str> = Some(schema::SCHEMA_TOML);

    fn check(state: &State, cmd: &Command, _now_ms: u64) -> Verdict<Write, Reply> {
        match *cmd {
            Command::Deposit { account, amount } => {
                let balance = state.accounts.get(&account).map_or(0, |a| a.balance) + amount;
                Verdict::Accept(vec![Write::Accounts(Row::Put(account, Account { balance }))], Reply::Balance { balance })
            }
            Command::Debit { account, amount } => {
                let cur = state.accounts.get(&account).map_or(0, |a| a.balance);
                match cur.checked_sub(amount) {
                    Some(balance) => Verdict::Accept(vec![Write::Accounts(Row::Put(account, Account { balance }))], Reply::Balance { balance }),
                    None => Verdict::Reject(Reply::Insufficient),
                }
            }
        }
    }
}

let db: Engine<Ledger> = Engine::open(Path::new("data/ledger"), Options::default())?;

// Every call takes a request_id and applies at most once:
assert_eq!(db.call(1, Command::Deposit { account: 7, amount: 100 })?, Outcome::Done(Reply::Balance { balance: 100 }));
assert_eq!(db.call(2, Command::Debit { account: 7, amount: 30 })?,    Outcome::Done(Reply::Balance { balance: 70 }));
assert_eq!(db.call(2, Command::Debit { account: 7, amount: 30 })?,    Outcome::Done(Reply::Balance { balance: 70 })); // retry: not debited twice
assert_eq!(db.call(3, Command::Debit { account: 7, amount: 99 })?,    Outcome::Rejected(Reply::Insufficient));

let balance = db.read(|s| s.accounts[&7].balance); // 70
db.close()?;
```

- **`VERSION`:** Bump `[app] version` only for breaking
  wire-format changes (editing or removing fields, removing a table, or
  changing a tag). Adding a table, reordering variants, or hot-swapping Wasm
  rules does not require bumping it.
- **Clean shutdown:** Calling `db.close()` writes the whole
  state to one file so the next open replays nothing and a higher version can
  upgrade it; dropping the engine is crash-safe too.
- **Async & lookups:** `db.call_async(id, cmd).await` and
  `db.lookup_async(id).await` work on any async runtime with zero runtime
  dependencies.
- **No CLI / pure Rust?** You can also write `#[derive(Tables, Encode, Decode)]`
  structs and enums directly without `dimedb.toml`
  ([docs/schema-and-wasm.md](docs/schema-and-wasm.md#three-ways-to-define-a-schema)).
- **No Rust rules at all (schema-driven / polyglot hosts)?** With `dimedb-wasm`,
  you can declare `[app] preset = "ledger"` (or `"holds"`) or inline
  `[commands.rule]` blocks in `dimedb.toml` and open `DynamicEngine::open_with_rules`
  with `None` for the Wasm module—falling back to `.wasm` only for commands that
  need custom logic ([docs/schema-and-wasm.md](docs/schema-and-wasm.md#declarative-rules-presets-and-tiered-wasm-fallback)).

## Documentation

| Topic | Guide |
|---|---|
| Internals, tables, wire format, sliced snapshots, recovery, files | [docs/architecture.md](docs/architecture.md) |
| Guarantees, retry/lookup windows, limits, backups, upgrades, known limits | [docs/guarantees.md](docs/guarantees.md) |
| Async warm standbys (`dimedb-replication`) & Raft consensus (`dimedb-consensus`) | [docs/replication.md](docs/replication.md) |
| `dimedb.toml` / `dimedb.lock` CLI, invariants, change feed, Wasm rules & `DynamicEngine` | [docs/schema-and-wasm.md](docs/schema-and-wasm.md) |

## License

[MIT](LICENSE)

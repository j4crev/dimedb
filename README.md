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
- In-process language bindings for Node.js/Bun (`bindings/node`), Python (`bindings/python`), and zero-cgo Go (`bindings/go` + shared C ABI `bindings/ffi`) ([docs/bindings.md](docs/bindings.md))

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

No CLI install or database server required.

**1. Declare your schema** in `dimedb.toml` (using the built-in `ledger` preset,
or declare your own `[[tables]]`, `[[commands]]`, and `[commands.rule]` blocks):

```toml
[app]
name = "Ledger"
version = 1
preset = "ledger" # accounts table + CreateAccount, Deposit, Debit, Transfer
```

**2. Add `dimedb` and `dimedb-wasm`:**

```sh
cargo add dimedb dimedb-wasm serde_json
```

**3. Open the engine and run at-most-once transactions:**

```rust
use std::path::Path;
use dimedb::Options;
use dimedb_wasm::WasmConfig;
use dimedb_wasm::dynamic::{DynamicEngine, DynamicSchema};
use serde_json::json;

let schema = DynamicSchema::from_toml(&std::fs::read_to_string("dimedb.toml")?)?;
// Pass `None` when every command is handled by a preset or `[commands.rule]`,
// or `Some(&wasm_bytes)` to fall back to Wasm for custom commands:
let db = DynamicEngine::open_with_rules(
    Path::new("data/ledger"),
    schema,
    None,
    Options::default(),
    WasmConfig::default(),
)?;

// Every call takes a request_id and applies at most once:
assert_eq!(db.call_json("CreateAccount", 1, &json!({ "account": 7, "balance": 100 }))?, json!({ "outcome": "done",     "reply": { "kind": "Ok" } }));
assert_eq!(db.call_json("Debit",         2, &json!({ "account": 7, "amount": 30 }))?,   json!({ "outcome": "done",     "reply": { "kind": "Balance", "balance": 70 } }));
assert_eq!(db.call_json("Debit",         2, &json!({ "account": 7, "amount": 30 }))?,   json!({ "outcome": "done",     "reply": { "kind": "Balance", "balance": 70 } })); // retry: not debited twice
assert_eq!(db.call_json("Debit",         3, &json!({ "account": 7, "amount": 99 }))?,   json!({ "outcome": "rejected", "reply": { "kind": "Insufficient", "balance": 70 } }));

let account = db.get_json("accounts", &json!(7))?; // { "balance": 70, "credited": 100, "debited": 30 }
```

- **Pure Rust (zero JSON / zero `dimedb-wasm`):** For maximum in-process
  throughput (~400k tx/s), add only `dimedb` and derive
  `#[derive(Tables, Encode, Decode)]` with `impl Program` directly in Rust
  ([docs/schema-and-wasm.md](docs/schema-and-wasm.md#three-ways-to-define-a-schema)).
- **Custom rules without Wasm, or tiered Wasm fallback:** Add inline
  `[commands.rule]` blocks (`load`, `require`, `put`, `delete`, `reply`) right
  in `dimedb.toml`, or pass `Some(&wasm_bytes)` to `open_with_rules` for
  commands that need arbitrary Rust/Wasm logic
  ([docs/schema-and-wasm.md](docs/schema-and-wasm.md#declarative-rules-presets-and-tiered-wasm-fallback)).
- **Optional `dimedb-cli`:** Install the `dimedb` CLI only when you want schema
  `diff`/`plan`, static codegen (`dimedb gen --lang rust|ts|wasm-rust`), or
  offline `export`/`feed`. Prebuilt binaries for Linux and macOS:
  `curl -fsSL https://raw.githubusercontent.com/j4crev/dimedb/main/install.sh | sh`
  ([other options](docs/schema-and-wasm.md#installing-the-cli)).
- **Async, lookups, and clean shutdown:** `db.call_json_async(cmd, id, &args).await`
  and `db.lookup_json_async(id).await` work on any async runtime with zero
  runtime dependencies; dropping the engine is crash-safe, and `Engine::close()`
  writes a single snapshot for instant restarts and `VERSION` upgrades.

## Documentation

| Topic | Guide |
|---|---|
| Internals, tables, wire format, sliced snapshots, recovery, files | [docs/architecture.md](docs/architecture.md) |
| Guarantees, retry/lookup windows, limits, backups, upgrades, known limits | [docs/guarantees.md](docs/guarantees.md) |
| Async warm standbys (`dimedb-replication`) & Raft consensus (`dimedb-consensus`) | [docs/replication.md](docs/replication.md) |
| `dimedb.toml` / `dimedb.lock` CLI, invariants, change feed, Wasm rules & `DynamicEngine` | [docs/schema-and-wasm.md](docs/schema-and-wasm.md) |
| In-process JS/TS, Python, and Go (`CGO_ENABLED=0`) bindings & C ABI | [docs/bindings.md](docs/bindings.md) |

## License

[MIT](LICENSE)

# dimeDB

`dimeDB` (**D**urable **I**n-**M**emory **E**mbedded **D**ata**B**ase) is an embedded transactional database that runs directly inside your Rust, Node.js/Bun, Python, or Go process—with no separate database server to install or manage.

## The basics

- **Built for fast, strict state changes:** Ideal for balances, ledgers, holds, quotas, inventory, and state machines where every write must be checked against the latest state before it succeeds (for example, preventing an account from going negative).
- **In-memory speed, saved to disk:** Your active dataset stays in memory for fast reads and high-throughput writes, while every committed change is durably logged and snapshotted to disk so data survives crashes and restarts.
- **Named commands instead of SQL:** Instead of writing SQL queries, you define tables and named commands (such as `CreateAccount`, `Debit`, or `Transfer`) using built-in presets (`ledger`, `holds`), declarative rules in `dimedb.toml`, native Rust types, or WebAssembly.
- **Safe retries out of the box:** Every write takes a `request_id` and is guaranteed to run **at most once**. If a client or AI agent retries after a network timeout, `dimeDB` returns the original result without applying the change twice. *(Note: `dimeDB` has no auto-incrementing IDs—your app provides each row's ID, such as a UUID or existing user/account ID.)*
- **When to use it:** Best when your active dataset fits in RAM and is owned by a single process (or replicated across a small cluster). If your dataset will grow larger than RAM or you need SQL, joins, full-text search, or vector search, look at [`rodeDB`](https://github.com/j4crev/rodedb) instead.

## Quick start

### Rust

**1. Create `dimedb.toml`** (using the built-in `ledger` preset, or define your own tables and rules):

```toml
[app]
name = "Ledger"
version = 1
preset = "ledger" # provides `accounts` table + CreateAccount, Deposit, Debit, Transfer
```

**2. Add dependencies:**

```sh
cargo add dimedb dimedb-wasm serde_json
```

**3. Open the database and run commands:**

```rust
use std::path::Path;
use dimedb::Options;
use dimedb_wasm::WasmConfig;
use dimedb_wasm::dynamic::{DynamicEngine, DynamicSchema};
use serde_json::json;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let schema = DynamicSchema::from_toml(&std::fs::read_to_string("dimedb.toml")?)?;
    let db = DynamicEngine::open_with_rules(
        Path::new("data/ledger"),
        schema,
        None,
        Options::default(),
        WasmConfig::default(),
    )?;

    let account_id: u64 = 1001;

    // Every write takes a unique request_id (1, 2, 3...) and runs at most once:
    db.call_json("CreateAccount", 1, &json!({ "account": account_id, "balance": 100 }))?;
    db.call_json("Debit", 2, &json!({ "account": account_id, "amount": 30 }))?;

    // Retrying the same request_id returns the original outcome without debiting twice:
    db.call_json("Debit", 2, &json!({ "account": account_id, "amount": 30 }))?;

    // Lock-free in-memory read -> { "balance": 70, "credited": 100, "debited": 30 }
    let account = db.get_json("accounts", &json!(account_id))?;
    println!("{account:?}");

    Ok(())
}
```

*(For pure-Rust projects that want compile-time typed tables without `dimedb.toml` or JSON, add just `dimedb` and see [Schemas, Rules & WebAssembly](docs/schema-and-wasm.md).)*

### Node.js / Bun, Python, and Go

Embed `dimeDB` directly in other languages using prebuilt Linux and macOS binaries (no Rust toolchain required):

- **JavaScript / TypeScript (Node 18+ & Bun):** `npm install @dimedb/dimedb` (or `bun add @dimedb/dimedb`) — [guide](docs/bindings.md#nodejs--bun-dimedbdimedb)
- **Python (3.9+):** `pip install dimedb` (or `uv add dimedb`) — [guide](docs/bindings.md#python-dimedb)
- **Go (`CGO_ENABLED=0`):** `go get github.com/j4crev/dimedb/bindings/go@latest` — [guide](docs/bindings.md#go-cgo_enabled0--shared-c-abi-libdimedb)

## Documentation

- **[Schemas, Rules, CLI & WebAssembly](docs/schema-and-wasm.md)** — Defining tables and rules in `dimedb.toml`, pure-Rust `Program` trait, the optional `dimedb` CLI, change feeds, and hot-swappable Wasm rules.
- **[Language Bindings](docs/bindings.md)** — Using `dimeDB` in Node.js/Bun, Python, Go, and C.
- **[Guarantees & Operations](docs/guarantees.md)** — Durability, retry windows, backups, schema upgrades, and limits.
- **[Replication & Consensus](docs/replication.md)** — Warm standby replicas and automatic Raft failover.
- **[Architecture](docs/architecture.md)** — How tables, logs, snapshots, and crash recovery work under the hood.
- **[Benchmarks](bench/README.md)** & **[Methodology](docs/benchmarks.md)** — Throughput, latency, and recovery measurements.
- **[Roadmap](docs/roadmap.md)** — Design goals and planned improvements.

## License

Licensed under the [MIT License](LICENSE).

# Schema Tooling, Invariants, Change Feed & Wasm Rules

## Three ways to define a schema

| Workflow | `table` / `tag` attributes | `Program::VERSION` | Best for |
|---|---|---|---|
| **Hand-written Rust** (`#[derive(Tables, Encode, Decode)]`) | Required on every table field and enum variant | Required on `impl Program`; bump + implement `upgrade_state` / `upgrade_reply` on breaking wire changes | Pure Rust apps with zero extra tooling |
| **Schema-first Rust** (`dimedb.toml` + `dimedb gen --lang rust`) | Optional in `dimedb.toml` (`dimedb.lock` pins them); `gen` emits the Rust attributes | Still wired into `impl Program` (`const VERSION: u32 = schema::VERSION;`), driven from `[app] version` in `dimedb.toml` | Rust apps that want `dimedb diff` / `plan`, TypeScript bindings, and offline `export` / `feed` |
| **Dynamic + declarative / Wasm** (`dimedb.toml` + `DynamicEngine` / Unsworn) | Optional in `dimedb.toml` (`dimedb.lock` pins them) | Handled internally — you never implement `Program` or `Program::VERSION` in Rust (use `dimedb diff` to guard against breaking field edits) | Polyglot / sealed hosts (like Unsworn), zero-toolchain presets/TOML rules, and zero-restart Wasm rule deploys |

## Schema config (`dimedb.toml`), `dimedb.lock`, and CLI

Instead of maintaining row structs, table tags, limits, and invariants by hand,
you can declare them in `dimedb.toml` and drive them with the
[`dimedb`](../cli/src/main.rs) CLI (`dimedb-cli`).

### Installing the CLI

The CLI is optional tooling; the library needs no install. Each release
publishes static Linux (x86_64, aarch64; musl) and macOS (Apple silicon,
Intel) binaries. To install the latest into `~/.local/bin`:

```sh
curl -fsSL https://raw.githubusercontent.com/j4crev/dimedb/main/install.sh | sh
```

The script checks the archive's SHA-256 and, when the GitHub CLI (`gh`) is
installed and signed in, the release's build attestation. Set
`DIMEDB_VERSION=v0.4.2` to pin a release, `DIMEDB_INSTALL_DIR` to install
elsewhere, and `DIMEDB_VERIFY=1` to require the attestation check (or `0` to
skip it). The binaries and `.sha256` files can also be downloaded by hand from
the [releases page](https://github.com/j4crev/dimedb/releases).

To build from source instead (this compiles a bundled SQLite, so it takes a
while):

```sh
cargo install --locked --git https://github.com/j4crev/dimedb dimedb-cli
```

### Commands

Once installed, run these as `dimedb diff …`, `dimedb gen …`, and so on. From
a checkout, `cargo run --release -p dimedb-cli --` runs the CLI without
installing it:

```sh
cargo run --release -p dimedb-cli -- diff new.toml --old old.toml --fail-on-breaking
cargo run --release -p dimedb-cli -- plan new.toml --db data/demo --out plan.md
cargo run --release -p dimedb-cli -- gen dimedb.toml --lang rust --out src/schema.rs
cargo run --release -p dimedb-cli -- gen dimedb.toml --lang ts --out client/schema.ts
cargo run --release -p dimedb-cli -- gen dimedb.toml --lang wasm-rust --out rules/src/gen.rs
cargo run --release -p dimedb-cli -- export --config dimedb.toml --db data/demo --sqlite out.db --jsonl out.jsonl
cargo run --release -p dimedb-cli -- feed --config dimedb.toml --db data/demo --from-seq 1
```

- **Optional tags & `dimedb.lock`:** Table and enum variant tags in `dimedb.toml`
  are optional. When omitted, dimeDB assigns stable tags and records them in a
  sibling `dimedb.lock` file so subsequent edits never silently shift wire tags.
  Commit `dimedb.lock` alongside `dimedb.toml`.
- **`diff` and `plan`:** Classify every change as `ADDITIVE`, `REVIEW`
  (invariants), or `BREAKING` (requires raising `app.version` and implementing
  `upgrade_state` / `upgrade_reply`), comparing against either `--old <file>` or
  a live database directory's stored `schema` file (`--db`).
- **`gen`:** Emits:
  - `--lang rust`: typed `State`, `Write`, `IndexBy`, `Command`, `Reply`,
    `limits()`, `SCHEMA_TOML`, and `check_invariants()`.
  - `--lang ts`: TypeScript client types.
  - `--lang wasm-rust`: a guest SDK (`wasm32-unknown-unknown`) with typed
    commands, replies, table getters/indexes, and write emitters for writing
    Wasm rules in Rust.
- **`export` and `feed`:** Decode a database's state files and logs directly
  from `dimedb.toml` without compiling a custom Rust binary, writing SQLite
  tables or NDJSON.

## Built-in invariants

[`src/invariants.rs`](../src/invariants.rs) provides reusable helpers for common
transactional rules:

- Non-negative and bounded fields (`check_non_negative`, `check_bounds`)
- Balance debit, credit, and transfer with conservation (`debit_balance`,
  `credit_balance`, `transfer_balances`)
- Unique secondary keys (`check_unique_indexed`, `check_unique`)
- Per-group active quotas (`check_quota_indexed`)
- Expiring reserve-then-confirm holds (`Hold<H>`, `reserve_hold`,
  `confirm_hold`, `cancel_hold`, `check_hold_transition`)

A `Program` can also implement `Program::check_invariants(state, writes, now_ms)`:
the engine runs it automatically on the writes returned by `check` before they
are applied, rejecting violations with `Outcome::Rejected`.

## Change feed

Every committed transaction is available as an ordered stream of
`ChangeEvent<P>`s ([`src/feed.rs`](../src/feed.rs)):

```rust
let mut live = db.subscribe();            // live committed events after flush
let mut replay = db.subscribe_from(1)?;   // backfill from logs, then live
```

Offline consumers can scan a directory's logs directly with `feed::read_feed` or
`feed::visit_feed`. When no subscribers are attached, publishing pays only a
single relaxed atomic load.

## WebAssembly rules, hot-swap, and shadow mode

[`dimedb-wasm`](../wasm/src/lib.rs) executes `check` inside a persistent,
sandboxed `wasmtime` instance for any `Program` whose state derives `Tables`,
exposing `host_get`, `host_find` (secondary indexes), `host_emit_put`, and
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
- **Schema-driven dynamic mode:**
  [`dimedb_wasm::dynamic::DynamicEngine`](../wasm/src/dynamic.rs) drives
  `Engine` directly from `dimedb.toml` (+ optional `dimedb.lock`, validating
  unique table tags) with a JSON API—no compiled Rust row structs required:
  - `open_with_rules(dir, schema, wasm_bytes: Option<&[u8]>, opts, wasm_cfg)` (declarative rules, Wasm rules, or both)
  - `call_json` (at-most-once command execution)
  - `get_json` (point lookup by primary key)
  - `list_json` (paginated table scan)
  - `find_json` (secondary index query)
  - `lookup_json` (request ID status lookup)
  - `hot_swap` (zero-restart Wasm rule replacement)
  - With the `consensus` Cargo feature enabled, `DynamicClusterNode::open_with_rules` runs the
    same dynamic JSON API on top of `dimedb-consensus`.

## Declarative rules, presets, and tiered Wasm fallback

For hosts like Unsworn—or any `DynamicEngine` / `DynamicClusterNode` user who
wants transactional state without compiling a `.wasm` module—`dimedb.toml`
supports built-in **presets** and inline **`[commands.rule]`** blocks evaluated
natively in Rust with checked arithmetic:

```toml
[app]
name = "Wallet"
version = 1
preset = "ledger" # expands accounts + CreateAccount, Deposit, Debit, Transfer

# Extend a preset with custom declarative commands (still zero Wasm):
[[commands]]
name = "ApplyFee"
fields = [
  { name = "account", type = "u64" },
  { name = "fee", type = "u64" },
]

[commands.rule]
load = { old = { get = "accounts", key = "cmd.account", or_reject = "NoSuchAccount" } }
require = [
  { check = "cmd.fee > 0", reject = "Invalid" },
  { check = "old.balance >= cmd.fee", reject = "Insufficient", with = { balance = "old.balance" } },
]
put = [
  { table = "accounts", key = "cmd.account", set = {
    balance  = "old.balance - cmd.fee",
    credited = "old.credited",
    debited  = "old.debited + cmd.fee",
  }},
]
reply = { kind = "Balance", balance = "old.balance - cmd.fee" }
```

```rust
use dimedb::Options;
use dimedb_wasm::{WasmConfig, dynamic::{DynamicEngine, DynamicSchema}};
use serde_json::json;

let schema = DynamicSchema::from_toml(&std::fs::read_to_string("dimedb.toml")?)?;
// Pass `None` when every command is covered by a preset or `[commands.rule]`,
// or `Some(&wasm_bytes)` to fall back to Wasm for commands without a TOML rule.
let eng = DynamicEngine::open_with_rules(
    dir,
    schema,
    None,
    Options::default(),
    WasmConfig::default(),
)?;

eng.call_json("CreateAccount", 1, &json!({ "account": 7, "balance": 100 }))?;
eng.call_json("Debit", 2, &json!({ "account": 7, "amount": 30 }))?;
```

- **Built-in presets:** `preset = "ledger"` (`accounts` + `CreateAccount`, `Deposit`, `Debit`, `Transfer`) and `preset = "holds"` (`holds` with `owner` index + `Reserve`, `Confirm`, `Cancel`), or `presets = ["ledger", "holds"]`. User-declared tables, commands, or replies with the same name override the preset defaults.
- **Load primitives:** `get = "<table>"` with `key` (and optional `or_reject`), or `count = "<table>"` with optional `index`, `value`, and `where = "row.until_ms > now_ms"`.
- **Tiered Wasm fallback:** When `wasm_bytes` is `Some(...)`, commands with `[commands.rule]` execute natively and any command without one dispatches to the Wasm module. `dimedb_wasm::codegen::generate_wasm_rust(&schema)` emits typed guest bindings directly from a parsed `DynamicSchema`.

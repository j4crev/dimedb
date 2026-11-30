# `@dimedb/dimedb` — Node.js & Bun In-Process Binding

In-process native binding for [dimeDB](https://github.com/j4crev/dimedb) powered by `napi-rs` and `DynamicEngine` (`dimedb-wasm`).

- **Zero separate database server:** runs directly inside your Node.js (18+) or Bun process.
- **Prebuilt native addons included:** ships prebuilt binaries for Linux (`x64`, `arm64`) and macOS (`arm64`, `x64`)—no Rust toolchain required.
- **Lock-free in-memory reads:** `db.get()`, `db.list()`, and `db.find()` run synchronously in native Rust against dimeDB's Copy-on-Write B-tree.
- **Async group-committed writes:** concurrent `await db.call(...)` promises share `Flusher` `fsync` batches without running JS inside the writer lock.
- **Declarative TOML rules & Wasm hot-swap:** configure `[app] preset = "ledger"` / `"holds"`, inline `[commands.rule]` blocks, or fallback `.wasm` rules with live `db.hotSwap(wasmBytes)`.

## Install

```sh
npm install @dimedb/dimedb
# or
bun add @dimedb/dimedb
```

## Quick Start

```ts
import { randomInt } from "node:crypto";
import { DimeDB, uuidv7 } from "@dimedb/dimedb";

const db = DimeDB.open("data/ledger", {
  schemaToml: `
[app]
name = "Ledger"
version = 1
preset = "ledger"
`, // or schemaPath: "dimedb.toml"
  retryWindowMs: 600_000,
  lookupWindowMs: 3_600_000,
});

// dimeDB has no auto-increment: your app generates or supplies each row's primary key.
// The `ledger` preset uses `u64` keys (custom tables also support `String` / `u128`).
const accountId = randomInt(1, 2 ** 48);

await db.call("CreateAccount", uuidv7(), { account: accountId, balance: 100 });
const res = await db.call("Debit", uuidv7(), { account: accountId, amount: 30 });
// { outcome: "done", reply: { kind: "Balance", balance: 70 } }

const acct = db.get("accounts", accountId);
// { balance: 70, credited: 100, debited: 30 }

db.close();
```

Full API, schema syntax, and other language bindings: [docs/bindings.md](https://github.com/j4crev/dimedb/blob/main/docs/bindings.md) and [docs/schema-and-wasm.md](https://github.com/j4crev/dimedb/blob/main/docs/schema-and-wasm.md).

## Build from Source

```sh
cd bindings/node
npm run build
npm test          # Node.js
npm run test:bun  # Bun
```

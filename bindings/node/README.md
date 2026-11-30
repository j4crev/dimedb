# `@dimedb/dimedb` — Node.js & Bun In-Process Binding

In-process native binding for [dimeDB](../../README.md) powered by `napi-rs` and `DynamicEngine` (`dimedb-wasm`).

- **Zero separate database server:** runs directly inside your Node.js or Bun process.
- **Lock-free in-memory reads:** `db.get()`, `db.list()`, and `db.find()` run synchronously in native Rust against dimeDB's Copy-on-Write B-tree.
- **Async group-committed writes:** concurrent `await db.call(...)` promises share `Flusher` `fsync` batches without running JS inside the writer lock.
- **Declarative TOML rules & Wasm hot-swap:** configure `[app] preset = "ledger"` / `"holds"`, inline `[commands.rule]` blocks, or fallback `.wasm` rules with live `db.hotSwap(wasmBytes)`.

## Build & Test

```sh
cd bindings/node
npm run build
npm test          # Node.js
npm run test:bun  # Bun
```

## Quick Start

```ts
import { DimeDB, uuidv7 } from "@dimedb/dimedb";

const db = DimeDB.open("data/ledger", {
  schemaToml: `
[app]
name = "Ledger"
version = 1
preset = "ledger"
`,
  retryWindowMs: 600_000,
  lookupWindowMs: 3_600_000,
});

await db.call("CreateAccount", uuidv7(), { account: 7, balance: 100 });
const res = await db.call("Debit", uuidv7(), { account: 7, amount: 30 });
// { outcome: "done", reply: { kind: "Balance", balance: 70 } }

const acct = db.get("accounts", 7);
// { balance: 70, credited: 100, debited: 30 }

db.close();
```

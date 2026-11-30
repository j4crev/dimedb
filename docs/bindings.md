# In-Process Language Bindings (JS/TS, Python, Go)

dimeDB can be embedded directly inside **Node.js / Bun (JS/TS)**, **Python**, and **Go** processes with no separate database server.

All three bindings wrap [`DynamicEngine`](../wasm/src/dynamic.rs) (`dimedb-wasm`) so business rules declared in `dimedb.toml` (presets or `[commands.rule]`) or compiled `.wasm` modules execute **inside the native Rust/Wasm core**—never invoking JS, Python, or Go callbacks under the writer lock. Reads (`get`, `list`, `find`) run lock-free against dimeDB's Copy-on-Write B-tree, while concurrent writes share `Flusher` group-commit batches.

| Language | Directory | Mechanism | Async / Concurrency Model | Build / Toolchain |
|---|---|---|---|---|
| **JS / TS** (Node & Bun) | [`bindings/node/`](../bindings/node/) | `napi-rs` native addon | `await db.call(...)` on `napi` Tokio pool + `Pending` future (zero thread-per-call) | Rust (`cargo`) to build `.node` |
| **Python** (single-process) | [`bindings/python/`](../bindings/python/) | `PyO3` + `maturin` | Sync `db.call()` releases GIL; `await db.call_async()` uses `Engine::submit` + `loop.call_soon_threadsafe` | `uv` / `maturin` to build wheel |
| **Go** (`CGO_ENABLED=0`) | [`bindings/go/`](../bindings/go/) | `ebitengine/purego` + [`bindings/ffi/`](../bindings/ffi/) (`libdimedb.so`/`.dylib`) | `db.Call(ctx, ...)` uses non-blocking `dimedb_submit` → Go `chan` + 1 completion poller goroutine | `CGO_ENABLED=0 go build` (zero C/Rust toolchain at Go build time) |

---

## Node.js & Bun (`bindings/node`)

```sh
cd bindings/node
npm run build
npm test          # Node.js
npm run test:bun  # Bun
```

```ts
import { DimeDB, uuidv7 } from "@dimedb/dimedb";

const db = DimeDB.open("data/ledger", {
  schemaPath: "dimedb.toml", // or schemaToml: "..."
  retryWindowMs: 600_000,
  lookupWindowMs: 3_600_000,
});

await db.call("CreateAccount", uuidv7(), { account: 7, balance: 100 });
const res = await db.call("Debit", uuidv7(), { account: 7, amount: 30 });
// { outcome: "done", reply: { kind: "Balance", balance: 70 } }

const acct = db.get("accounts", 7);       // lock-free in-memory read
const page = db.list("accounts", { limit: 50 });
const hits = db.find("holds", "owner", 42);
db.close();
```

- Supports `call`, `callSync`, `lookup`, `lookupSync`, `get`, `list`, `find`, `hotSwap`, `backup`, `publishedSeq`, `stats`, `isStopped`, `close`, `[Symbol.dispose]`, and a built-in RFC 9562 `uuidv7()` helper.
- TypeScript definitions ship in [`bindings/node/index.d.ts`](../bindings/node/index.d.ts).

---

## Python (`bindings/python`)

Designed for **single-process** Python applications (`asyncio` / single-worker FastAPI, workers, scripts, CLI tools). Because dimeDB holds an exclusive `LOCK` on the database directory, do not open the same directory from multiple `gunicorn`/`uvicorn --workers N` processes simultaneously.

```sh
cd bindings/python
uv venv
uv pip install maturin pytest
uv run maturin develop --release
uv run pytest
```

```python
import asyncio
from dimedb import DimeDB, uuidv7

async def main() -> None:
    async with DimeDB.open(
        "data/ledger",
        schema_path="dimedb.toml", # or schema_toml="..."
        retry_window_ms=600_000,
        lookup_window_ms=3_600_000,
    ) as db:
        await db.call_async("CreateAccount", uuidv7(), {"account": 7, "balance": 100})
        res = await db.call_async("Debit", uuidv7(), {"account": 7, "amount": 30})
        acct = db.get("accounts", 7)

asyncio.run(main())
```

- `db.call()` / `db.lookup()` / `db.backup()` / `db.hot_swap()` release the GIL while running I/O.
- `await db.call_async()` submits non-blockingly via `DynamicEngine::submit_json` and wakes waiting `asyncio.Future`s in batches via `loop.call_soon_threadsafe` (compatible with both stdlib `asyncio` and `uvloop`).
- Type stubs ship in [`bindings/python/python/dimedb/__init__.pyi`](../bindings/python/python/dimedb/__init__.pyi).

---

## Go (`bindings/go`) & Shared C ABI (`bindings/ffi`)

The Go binding uses [`ebitengine/purego`](https://github.com/ebitengine/purego) against the C ABI shared library built from [`bindings/ffi/`](../bindings/ffi/src/lib.rs) (`libdimedb.so` on Linux, `libdimedb.dylib` on macOS). Go applications compile with **`CGO_ENABLED=0`**—requiring neither `gcc` nor `rustc` at Go build time—while keeping full cross-compilation and avoiding `cgo` OS-thread explosion by routing `db.Call(ctx, ...)` through non-blocking `dimedb_submit` + a single batched completion poller goroutine.

```sh
# 1. Build libdimedb.so / libdimedb.dylib
cargo build --release -p dimedb-ffi

# 2. Test Go binding with CGO_ENABLED=0
cd bindings/go
CGO_ENABLED=0 go test -v ./...
```

```go
db, err := dimedb.Open("data/ledger", dimedb.Options{
    SchemaPath:     "dimedb.toml", // or SchemaToml: "..."
    RetryWindowMs:  dimedb.Uint64(600_000),
    LookupWindowMs: dimedb.Uint64(3_600_000),
})
if err != nil {
    log.Fatal(err)
}
defer db.Close()

ctx := context.Background()
_, _ = db.Call(ctx, "CreateAccount", dimedb.UUIDv7(), map[string]any{"account": 7, "balance": 100})
res, _ := db.Call(ctx, "Debit", dimedb.UUIDv7(), map[string]any{"account": 7, "amount": 30})

var acct struct {
    Balance  uint64 `json:"balance"`
    Credited uint64 `json:"credited"`
    Debited  uint64 `json:"debited"`
}
found, _ := db.Get("accounts", 7, &acct)
```

The C header lives at [`bindings/ffi/include/dimedb.h`](../bindings/ffi/include/dimedb.h) and can also be called from C/C++, Zig, C#/.NET (`P/Invoke`), or Bun (`bun:ffi`).

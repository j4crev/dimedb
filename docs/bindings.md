# In-Process Language Bindings (JS/TS, Python, Go)

dimeDB can be embedded directly inside **Node.js / Bun (JS/TS)**, **Python**, and **Go** processes with no separate database server and no Rust toolchain required for supported platforms.

All three bindings wrap [`DynamicEngine`](../wasm/src/dynamic.rs) (`dimedb-wasm`) so business rules declared in `dimedb.toml` (presets or `[commands.rule]`) or compiled `.wasm` modules execute **inside the native Rust/Wasm core**—never invoking JS, Python, or Go callbacks under the writer lock. Reads (`get`, `list`, `find`) run lock-free against dimeDB's Copy-on-Write B-tree, while concurrent writes share `Flusher` group-commit batches.

| Language | Package / Module | Mechanism | Async / Concurrency Model | Prebuilt platforms |
|---|---|---|---|---|
| **JS / TS** (Node 18+ & Bun) | [`@dimedb/dimedb`](https://www.npmjs.com/package/@dimedb/dimedb) ([`bindings/node/`](../bindings/node/)) | `napi-rs` native addon | `await db.call(...)` on `napi` Tokio pool + `Pending` future (zero thread-per-call) | Linux (`x64`, `arm64`), macOS (`arm64`, `x64`) |
| **Python** (3.9+, single-process) | [`dimedb`](https://pypi.org/project/dimedb/) ([`bindings/python/`](../bindings/python/)) | `PyO3` (`cp39-abi3`) | Sync `db.call()` releases GIL; `await db.call_async()` uses `Engine::submit` + `loop.call_soon_threadsafe` | Linux `manylinux_2_28` (`x86_64`, `aarch64`), macOS (`arm64`, `x86_64`) |
| **Go** (1.23+, `CGO_ENABLED=0`) | [`github.com/j4crev/dimedb/bindings/go`](../bindings/go/) + [`libdimedb`](https://github.com/j4crev/dimedb/releases) | `ebitengine/purego` + C ABI ([`bindings/ffi/`](../bindings/ffi/)) | `db.Call(ctx, ...)` uses non-blocking `dimedb_submit` → Go `chan` + 1 completion poller goroutine | Linux (`x86_64`, `aarch64`), macOS (`arm64`, `x86_64`) |

> **Schema, rules & primary keys:** Every binding accepts either `schemaPath` (`dimedb.toml` on disk) or inline `schemaToml`—using built-in presets (`ledger`, `holds`), declarative `[commands.rule]` blocks, or optional `.wasm` bytes with live `hotSwap` / `hot_swap`. Because dimeDB is a deterministic, idempotent state machine, it has **no auto-incrementing IDs**—your application is responsible for generating or supplying each row's primary key (e.g., an ID from your auth/billing system or a generated ID). The `ledger` preset uses `u64` account IDs; custom `[[tables]]` also support `String`, `u128` (UUIDs), and other wire types. See [docs/schema-and-wasm.md](schema-and-wasm.md) for the full TOML schema reference.

---

## Node.js & Bun (`@dimedb/dimedb`)

### Install

```sh
npm install @dimedb/dimedb
# or
bun add @dimedb/dimedb
```

Prebuilt `.node` binaries for Linux (`x64`, `arm64`) and macOS (`arm64`, `x64`) are bundled inside the package—no Rust or C compiler is needed at install time.

### Quick Start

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
const accountId = randomInt(1, 2 ** 48);

await db.call("CreateAccount", uuidv7(), { account: accountId, balance: 100 });
const res = await db.call("Debit", uuidv7(), { account: accountId, amount: 30 });
// { outcome: "done", reply: { kind: "Balance", balance: 70 } }

const acct = db.get("accounts", accountId); // lock-free in-memory read
const page = db.list("accounts", { limit: 50 });
const hits = db.find("holds", "owner", accountId);
db.close();
```

- Supports `call`, `callSync`, `lookup`, `lookupSync`, `get`, `list`, `find`, `hotSwap`, `backup`, `publishedSeq`, `stats`, `isStopped`, `close`, `[Symbol.dispose]`, and a built-in RFC 9562 `uuidv7()` helper.
- TypeScript definitions ship in [`bindings/node/index.d.ts`](../bindings/node/index.d.ts).

---

## Python (`dimedb`)

Designed for **single-process** Python applications (`asyncio` / single-worker FastAPI, workers, scripts, CLI tools). Because dimeDB holds an exclusive `LOCK` on the database directory, do not open the same directory from multiple `gunicorn`/`uvicorn --workers N` processes simultaneously.

### Install

```sh
pip install dimedb
# or
uv add dimedb
```

Prebuilt `cp39-abi3` wheels are published to PyPI for Python 3.9+ on Linux (`manylinux_2_28` `x86_64`/`aarch64`) and macOS (`arm64`/`x86_64`)—no Rust toolchain required.

### Quick Start

```python
import asyncio
import secrets
from dimedb import DimeDB, uuidv7

SCHEMA = """
[app]
name = "Ledger"
version = 1
preset = "ledger"
"""

async def main() -> None:
    async with DimeDB.open(
        "data/ledger",
        schema_toml=SCHEMA,  # or schema_path="dimedb.toml"
        retry_window_ms=600_000,
        lookup_window_ms=3_600_000,
    ) as db:
        # dimeDB has no auto-increment: your app generates or supplies each row's primary key.
        account_id = secrets.randbits(63)

        await db.call_async("CreateAccount", uuidv7(), {"account": account_id, "balance": 100})
        res = await db.call_async("Debit", uuidv7(), {"account": account_id, "amount": 30})
        # {"outcome": "done", "reply": {"kind": "Balance", "balance": 70}}
        acct = db.get("accounts", account_id)
        # {"balance": 70, "credited": 100, "debited": 30}

asyncio.run(main())
```

- `db.call()` / `db.lookup()` / `db.backup()` / `db.hot_swap()` release the GIL while running I/O.
- `await db.call_async()` submits non-blockingly via `DynamicEngine::submit_json` and wakes waiting `asyncio.Future`s in batches via `loop.call_soon_threadsafe` (compatible with both stdlib `asyncio` and `uvloop`).
- Type stubs ship in [`bindings/python/python/dimedb/__init__.pyi`](../bindings/python/python/dimedb/__init__.pyi).

---

## Go (`CGO_ENABLED=0`) & Shared C ABI (`libdimedb`)

The Go binding uses [`ebitengine/purego`](https://github.com/ebitengine/purego) against the C ABI shared library (`libdimedb.so` on Linux, `libdimedb.dylib` on macOS). Go applications compile with **`CGO_ENABLED=0`**—requiring neither `gcc` nor `rustc` at Go build time—while keeping full cross-compilation and avoiding `cgo` OS-thread explosion by routing `db.Call(ctx, ...)` through non-blocking `dimedb_submit` + a single batched completion poller goroutine.

### Install

1. **Add the Go module:**

```sh
go get github.com/j4crev/dimedb/bindings/go@latest
```

2. **Download the prebuilt `libdimedb` shared library** from [GitHub Releases](https://github.com/j4crev/dimedb/releases) for your target:

```sh
# Pick your target triple:
#   Linux x86_64:  x86_64-unknown-linux-gnu
#   Linux arm64:   aarch64-unknown-linux-gnu
#   macOS arm64:   aarch64-apple-darwin
#   macOS Intel:   x86_64-apple-darwin
TARGET=x86_64-unknown-linux-gnu
curl -fsSL "https://github.com/j4crev/dimedb/releases/latest/download/libdimedb-${TARGET}.tar.gz" | tar -xz
```

Place `libdimedb.so` (Linux) or `libdimedb.dylib` (macOS) next to your Go binary, on your system library search path, or point `DIMEDB_LIB_PATH` / `Options.LibraryPath` at it.

### Quick Start

```go
package main

import (
	"context"
	"fmt"
	"log"
	"math/rand/v2"

	dimedb "github.com/j4crev/dimedb/bindings/go"
)

const schema = `
[app]
name = "Ledger"
version = 1
preset = "ledger"
`

func main() {
	db, err := dimedb.Open("data/ledger", dimedb.Options{
		SchemaToml:     schema, // or SchemaPath: "dimedb.toml"
		RetryWindowMs:  dimedb.Uint64(600_000),
		LookupWindowMs: dimedb.Uint64(3_600_000),
	})
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	// dimeDB has no auto-increment: your app generates or supplies each row's primary key.
	accountID := rand.Uint64()

	ctx := context.Background()
	_, _ = db.Call(ctx, "CreateAccount", dimedb.UUIDv7(), map[string]any{"account": accountID, "balance": 100})
	res, _ := db.Call(ctx, "Debit", dimedb.UUIDv7(), map[string]any{"account": accountID, "amount": 30})
	fmt.Println(res.Outcome, string(res.Reply))

	var acct struct {
		Balance  uint64 `json:"balance"`
		Credited uint64 `json:"credited"`
		Debited  uint64 `json:"debited"`
	}
	if found, _ := db.Get("accounts", accountID, &acct); found {
		fmt.Printf("account %d balance = %d\n", accountID, acct.Balance)
	}
}
```

Build and run without `cgo`:

```sh
CGO_ENABLED=0 DIMEDB_LIB_PATH=/path/to/libdimedb.so go run .
```

The C header (`include/dimedb.h`) and static library (`libdimedb.a`) are also included in every `libdimedb-<target>.tar.gz` release archive (source at [`bindings/ffi/include/dimedb.h`](../bindings/ffi/include/dimedb.h)) for C/C++, Zig, C#/.NET (`P/Invoke`), or Bun (`bun:ffi`).

---

## Building from source

If you're developing on dimeDB or targeting a platform without prebuilt artifacts:

```sh
# Node.js / Bun
cd bindings/node && npm run build && npm test   # or: npm run test:bun

# Python
cd bindings/python && uv venv && uv pip install maturin pytest
uv run maturin develop --release && uv run pytest

# Go + shared C ABI
cargo build --release -p dimedb-ffi
cd bindings/go && CGO_ENABLED=0 go test -v ./...
```

# `dimedb` — Go In-Process Binding (`CGO_ENABLED=0`)

Zero-cgo (`CGO_ENABLED=0`) in-process Go binding for [dimeDB](../../README.md) powered by [`ebitengine/purego`](https://github.com/ebitengine/purego) and the shared [`dimedb-ffi`](../ffi/src/lib.rs) library (`libdimedb.so` / `libdimedb.dylib`).

- **No `cgo`, no C compiler, no Rust toolchain required at Go build time:** cross-compile cleanly with `CGO_ENABLED=0 go build`.
- **Zero OS thread explosion under high goroutine concurrency:** `db.Call(ctx, ...)` submits non-blockingly via `Engine::submit` and parks goroutines on normal Go channels while a single background poller drains completed group-commit batches.
- **Lock-free in-memory reads:** `db.Get()`, `db.List()`, and `db.Find()` read straight from dimeDB's Copy-on-Write B-tree.

## Build & Test

```sh
# 1. Build libdimedb.so / libdimedb.dylib once
cargo build --release -p dimedb-ffi

# 2. Run Go tests with CGO_ENABLED=0 (purego)
cd bindings/go
CGO_ENABLED=0 go test -v ./...
```

By default, `dimedb.Open` looks for `libdimedb.so` (Linux) or `libdimedb.dylib` (macOS) in:
1. `Options.LibraryPath`
2. `DIMEDB_LIB_PATH` environment variable
3. Next to the running Go executable
4. `../../target/release/` or `../../target/debug/` (repo dev layout)
5. Standard dynamic loader search paths (`LD_LIBRARY_PATH` / `DYLD_LIBRARY_PATH`)

## Quick Start

```go
package main

import (
	"context"
	"fmt"
	"log"

	dimedb "github.com/j4crev/dimedb/bindings/go"
)

const schema = `
[app]
name = "Ledger"
version = 1
preset = "ledger"
`

type Account struct {
	Balance  uint64 `json:"balance"`
	Credited uint64 `json:"credited"`
	Debited  uint64 `json:"debited"`
}

func main() {
	db, err := dimedb.Open("data/ledger", dimedb.Options{
		SchemaToml:     schema,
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
	fmt.Println(res.Outcome, string(res.Reply))

	var acct Account
	if found, _ := db.Get("accounts", 7, &acct); found {
		fmt.Printf("account 7 balance = %d\n", acct.Balance)
	}
}
```

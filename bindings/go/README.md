# `dimedb` — Go In-Process Binding

Zero-cgo in-process Go binding for [dimeDB](https://github.com/j4crev/dimedb) powered by [`ebitengine/purego`](https://github.com/ebitengine/purego) and the shared [`dimedb-ffi`](../ffi/src/lib.rs) library (`libdimedb.so` / `libdimedb.dylib`).

- **No `cgo`, no C compiler, no Rust toolchain required at Go build time:** cross-compile cleanly with `CGO_ENABLED=0 go build`.
- **Zero OS thread explosion under high goroutine concurrency:** `db.Call(ctx, ...)` submits non-blockingly via `Engine::submit` and parks goroutines on normal Go channels while a single background poller drains completed group-commit batches.
- **Lock-free in-memory reads:** `db.Get()`, `db.List()`, and `db.Find()` read straight from dimeDB's Copy-on-Write B-tree.

## Install

1. **Add the Go module:**

```sh
go get github.com/j4crev/dimedb/bindings/go@latest
```

2. **Download the prebuilt `libdimedb` shared library** from [GitHub Releases](https://github.com/j4crev/dimedb/releases):

```sh
# Target triples:
#   Linux x86_64:  x86_64-unknown-linux-gnu
#   Linux arm64:   aarch64-unknown-linux-gnu
#   macOS arm64:   aarch64-apple-darwin
#   macOS Intel:   x86_64-apple-darwin
TARGET=x86_64-unknown-linux-gnu
curl -fsSL "https://github.com/j4crev/dimedb/releases/latest/download/libdimedb-${TARGET}.tar.gz" | tar -xz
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
	"math/rand/v2"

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
		SchemaToml:     schema, // or SchemaPath: "dimedb.toml"
		RetryWindowMs:  dimedb.Uint64(600_000),
		LookupWindowMs: dimedb.Uint64(3_600_000),
	})
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	// dimeDB has no auto-increment: your app generates or supplies each row's primary key.
	// The `ledger` preset uses `u64` keys (custom tables also support `String` / `u128`).
	accountID := rand.Uint64()

	ctx := context.Background()
	_, _ = db.Call(ctx, "CreateAccount", dimedb.UUIDv7(), map[string]any{"account": accountID, "balance": 100})
	res, _ := db.Call(ctx, "Debit", dimedb.UUIDv7(), map[string]any{"account": accountID, "amount": 30})
	fmt.Println(res.Outcome, string(res.Reply))

	var acct Account
	if found, _ := db.Get("accounts", accountID, &acct); found {
		fmt.Printf("account %d balance = %d\n", accountID, acct.Balance)
	}
}
```

Run with `CGO_ENABLED=0`:

```sh
CGO_ENABLED=0 DIMEDB_LIB_PATH=/path/to/libdimedb.so go run .
```

## Build from Source

```sh
# 1. Build libdimedb.so / libdimedb.dylib once
cargo build --release -p dimedb-ffi

# 2. Run Go tests with CGO_ENABLED=0 (purego)
cd bindings/go
CGO_ENABLED=0 go test -v ./...
```

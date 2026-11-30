# `dimedb` — Python In-Process Binding

In-process native extension for [dimeDB](https://github.com/j4crev/dimedb) powered by `PyO3`, `maturin`, and `DynamicEngine` (`dimedb-wasm`).

- **Single-process embedded engine:** runs directly inside your Python (3.9+) process (ideal for single-process `asyncio` / FastAPI services, workers, CLI tools, and scripts; not shared across multiple `gunicorn` worker processes).
- **Prebuilt wheels included:** ships `cp39-abi3` wheels for Linux (`manylinux_2_28` `x86_64`, `aarch64`) and macOS (`arm64`, `x86_64`)—no Rust toolchain required.
- **Zero Python callbacks under the writer lock:** rules run natively in Rust (`[commands.rule]` / presets) or sandboxed Wasm.
- **GIL-free I/O and true `asyncio` group commit:** synchronous `db.call()` releases the GIL while waiting for `fsync`; `await db.call_async()` submits non-blockingly and wakes waiting coroutines on the active event loop in batches.
- **Lock-free in-memory reads:** `db.get()`, `db.list()`, and `db.find()` read straight from dimeDB's Copy-on-Write B-tree.

## Install

```sh
pip install dimedb
# or
uv add dimedb
```

## Quick Start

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
        # The `ledger` preset uses `u64` keys (custom tables also support `String` / `u128`).
        account_id = secrets.randbits(63)

        await db.call_async("CreateAccount", uuidv7(), {"account": account_id, "balance": 100})
        res = await db.call_async("Debit", uuidv7(), {"account": account_id, "amount": 30})
        # {"outcome": "done", "reply": {"kind": "Balance", "balance": 70}}

        acct = db.get("accounts", account_id)
        # {"balance": 70, "credited": 100, "debited": 30}

asyncio.run(main())
```

Full API, schema syntax, and other language bindings: [docs/bindings.md](https://github.com/j4crev/dimedb/blob/main/docs/bindings.md) and [docs/schema-and-wasm.md](https://github.com/j4crev/dimedb/blob/main/docs/schema-and-wasm.md).

## Build from Source

```sh
cd bindings/python
uv venv
uv pip install maturin pytest
uv run maturin develop --release
uv run pytest
```

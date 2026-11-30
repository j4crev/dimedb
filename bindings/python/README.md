# `dimedb` — Python In-Process Binding

In-process native extension for [dimeDB](../../README.md) powered by `PyO3`, `maturin`, and `DynamicEngine` (`dimedb-wasm`).

- **Single-process embedded engine:** runs directly inside your Python process (ideal for single-process `asyncio` / FastAPI services, workers, CLI tools, and scripts; not shared across multiple `gunicorn` worker processes).
- **Zero Python callbacks under the writer lock:** rules run natively in Rust (`[commands.rule]` / presets) or sandboxed Wasm.
- **GIL-free I/O and true `asyncio` group commit:** synchronous `db.call()` releases the GIL while waiting for `fsync`; `await db.call_async()` submits non-blockingly and wakes waiting coroutines on the active event loop in batches.
- **Lock-free in-memory reads:** `db.get()`, `db.list()`, and `db.find()` read straight from dimeDB's Copy-on-Write B-tree.

## Build & Test

```sh
cd bindings/python
uv venv
uv pip install maturin pytest
uv run maturin develop --release
uv run pytest
```

## Quick Start

```python
import asyncio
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
        schema_toml=SCHEMA,
        retry_window_ms=600_000,
        lookup_window_ms=3_600_000,
    ) as db:
        await db.call_async("CreateAccount", uuidv7(), {"account": 7, "balance": 100})
        res = await db.call_async("Debit", uuidv7(), {"account": 7, "amount": 30})
        # {"outcome": "done", "reply": {"kind": "Balance", "balance": 70}}

        acct = db.get("accounts", 7)
        # {"balance": 70, "credited": 100, "debited": 30}

asyncio.run(main())
```

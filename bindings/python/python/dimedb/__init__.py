from __future__ import annotations

import asyncio
import os
import time
from pathlib import Path
from typing import Any

from ._native import _NativeDimeDB

__all__ = ["DimeDB", "uuidv7"]


def uuidv7(now_ms: int | None = None) -> str:
    """Generate an RFC 9562 UUIDv7 string (48-bit Unix ms timestamp in top bits).

    Compatible with dimeDB's `retry_window_ms` and `lookup_window_ms`.
    """
    ts = int(time.time() * 1000) if now_ms is None else int(now_ms)
    raw = bytearray(os.urandom(16))
    raw[0:6] = (ts & 0xFFFFFFFFFFFF).to_bytes(6, "big")
    raw[6] = (raw[6] & 0x0F) | 0x70  # version 7
    raw[8] = (raw[8] & 0x3F) | 0x80  # RFC 4122 variant
    h = raw.hex()
    return f"{h[0:8]}-{h[8:12]}-{h[12:16]}-{h[16:20]}-{h[20:32]}"


class DimeDB:
    """In-process durable in-memory transactional state machine for Python."""

    def __init__(self, inner: _NativeDimeDB) -> None:
        self._inner = inner

    @classmethod
    def open(
        cls,
        dir: str | os.PathLike[str],
        *,
        schema_path: str | os.PathLike[str] | None = None,
        schema_toml: str | None = None,
        lock_toml: str | None = None,
        wasm_path: str | os.PathLike[str] | None = None,
        wasm_bytes: bytes | bytearray | memoryview | None = None,
        log_size: int | None = None,
        retry_window_ms: int | None = None,
        lookup_window_ms: int | None = None,
        key_skew_ms: int | None = None,
        disk_limit: int | None = None,
        max_rows: int | None = None,
        max_request_ids: int | None = None,
        max_batch_ops: int | None = None,
        max_waiters: int | None = None,
        max_concurrent_lookups: int | None = None,
        fuel_per_check: int | None = None,
        max_memory_bytes: int | None = None,
        max_writes_per_check: int | None = None,
        max_write_bytes_per_check: int | None = None,
    ) -> DimeDB:
        inner = _NativeDimeDB.open(
            os.fspath(dir),
            schema_path=os.fspath(schema_path) if schema_path is not None else None,
            schema_toml=schema_toml,
            lock_toml=lock_toml,
            wasm_path=os.fspath(wasm_path) if wasm_path is not None else None,
            wasm_bytes=bytes(wasm_bytes) if wasm_bytes is not None else None,
            log_size=log_size,
            retry_window_ms=retry_window_ms,
            lookup_window_ms=lookup_window_ms,
            key_skew_ms=key_skew_ms,
            disk_limit=disk_limit,
            max_rows=max_rows,
            max_request_ids=max_request_ids,
            max_batch_ops=max_batch_ops,
            max_waiters=max_waiters,
            max_concurrent_lookups=max_concurrent_lookups,
            fuel_per_check=fuel_per_check,
            max_memory_bytes=max_memory_bytes,
            max_writes_per_check=max_writes_per_check,
            max_write_bytes_per_check=max_write_bytes_per_check,
        )
        return cls(inner)

    def call(
        self,
        command: str,
        request_id: str | int,
        args: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Execute a command synchronously (releases the GIL while waiting for fsync)."""
        return self._inner.call(command, request_id, args)

    def call_async(
        self,
        command: str,
        request_id: str | int,
        args: dict[str, Any] | None = None,
    ) -> asyncio.Future[dict[str, Any]]:
        """Execute a command asynchronously on the running asyncio loop.

        Concurrent `call_async` coroutines share group-commit batches without
        spawning per-call threads or running Python inside the writer lock.
        """
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[dict[str, Any]] = loop.create_future()
        self._inner.submit_future(command, request_id, args, loop, fut)
        return fut

    def lookup(self, request_id: str | int) -> dict[str, Any]:
        """Look up the outcome of a `request_id` synchronously (releases the GIL)."""
        return self._inner.lookup(request_id)

    async def lookup_async(self, request_id: str | int) -> dict[str, Any]:
        """Look up the outcome of a `request_id` without blocking the event loop."""
        return await asyncio.to_thread(self._inner.lookup, request_id)

    def get(self, table: str, key: Any) -> dict[str, Any] | None:
        """Lock-free in-memory point read by primary key."""
        return self._inner.get(table, key)

    def list(
        self,
        table: str,
        *,
        after: Any = None,
        limit: int = 0,
    ) -> dict[str, Any]:
        """Lock-free paginated scan in logical key order."""
        return self._inner.list(table, after=after, limit=limit)

    def find(
        self,
        table: str,
        field: str,
        value: Any,
        *,
        limit: int = 0,
    ) -> dict[str, Any]:
        """Lock-free secondary-index query."""
        return self._inner.find(table, field, value, limit=limit)

    def hot_swap(self, wasm_bytes: bytes | bytearray | memoryview) -> dict[str, int]:
        """Hot-swap the WebAssembly rules module without restarting."""
        return self._inner.hot_swap(bytes(wasm_bytes))

    def backup(self, target_dir: str | os.PathLike[str]) -> dict[str, int]:
        """Create a consistent backup copy in `target_dir`."""
        return self._inner.backup(os.fspath(target_dir))

    def published_seq(self) -> int:
        return self._inner.published_seq()

    def stats(self) -> dict[str, int]:
        return self._inner.stats()

    def is_stopped(self) -> bool:
        return self._inner.is_stopped()

    def close(self) -> None:
        """Cleanly close the database, writing a whole-state snapshot."""
        self._inner.close()

    def __enter__(self) -> DimeDB:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    async def __aenter__(self) -> DimeDB:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await asyncio.to_thread(self.close)

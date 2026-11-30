import asyncio
import os
from typing import Any

def uuidv7(now_ms: int | None = None) -> str: ...

class DimeDB:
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
    ) -> DimeDB: ...
    def call(
        self,
        command: str,
        request_id: str | int,
        args: dict[str, Any] | None = None,
    ) -> dict[str, Any]: ...
    def call_async(
        self,
        command: str,
        request_id: str | int,
        args: dict[str, Any] | None = None,
    ) -> asyncio.Future[dict[str, Any]]: ...
    def lookup(self, request_id: str | int) -> dict[str, Any]: ...
    async def lookup_async(self, request_id: str | int) -> dict[str, Any]: ...
    def get(self, table: str, key: Any) -> dict[str, Any] | None: ...
    def list(
        self,
        table: str,
        *,
        after: Any = None,
        limit: int = 0,
    ) -> dict[str, Any]: ...
    def find(
        self,
        table: str,
        field: str,
        value: Any,
        *,
        limit: int = 0,
    ) -> dict[str, Any]: ...
    def hot_swap(self, wasm_bytes: bytes | bytearray | memoryview) -> dict[str, int]: ...
    def backup(self, target_dir: str | os.PathLike[str]) -> dict[str, int]: ...
    def published_seq(self) -> int: ...
    def stats(self) -> dict[str, int]: ...
    def is_stopped(self) -> bool: ...
    def close(self) -> None: ...
    def __enter__(self) -> DimeDB: ...
    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None: ...
    async def __aenter__(self) -> DimeDB: ...
    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None: ...

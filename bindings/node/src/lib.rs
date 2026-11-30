use std::path::Path;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use dimedb::{Limits, Options};
use dimedb_wasm::WasmConfig;
use dimedb_wasm::dynamic::{DynamicEngine, DynamicSchema, parse_request_id};
use napi::bindgen_prelude::*;
use napi_derive::napi;
use serde_json::Value as JsonValue;

#[napi(object)]
#[derive(Default)]
pub struct OpenOptions {
    /// Path to a `dimedb.toml` schema file (automatically loads sibling `dimedb.lock` if present).
    pub schema_path: Option<String>,
    /// Inline `dimedb.toml` schema text (alternative to `schemaPath`).
    pub schema_toml: Option<String>,
    /// Optional inline `dimedb.lock` text when using `schemaToml`.
    pub lock_toml: Option<String>,
    /// Optional path to a compiled `.wasm` rules module (fallback for commands without `[commands.rule]`).
    pub wasm_path: Option<String>,
    /// Optional raw `.wasm` rules module bytes.
    pub wasm_bytes: Option<Buffer>,
    /// Size of each WAL file in bytes (default: 64 MiB).
    pub log_size: Option<i64>,
    /// Retry window in milliseconds (requires UUIDv7 request IDs when set).
    pub retry_window_ms: Option<i64>,
    /// Lookup window in milliseconds (defaults to `retryWindowMs`).
    pub lookup_window_ms: Option<i64>,
    /// Maximum allowed clock skew for future UUIDv7 keys in milliseconds (default: 300_000).
    pub key_skew_ms: Option<i64>,
    /// Maximum on-disk database size in bytes before refusing new writes with `disk_full`.
    pub disk_limit: Option<i64>,
    /// Maximum total rows across all tables.
    pub max_rows: Option<i64>,
    /// Maximum request IDs held in memory.
    pub max_request_ids: Option<i64>,
    /// Maximum operations per commit batch (1 disables group commit).
    pub max_batch_ops: Option<u32>,
    /// Maximum waiters per commit batch (default: 16_384).
    pub max_waiters: Option<u32>,
    /// Maximum concurrent disk lookup workers (default: 4).
    pub max_concurrent_lookups: Option<u32>,
    /// Wasmtime fuel budget per `check` call (default: 200_000).
    pub fuel_per_check: Option<i64>,
    /// Maximum Wasm linear memory in bytes (default: 16 MiB).
    pub max_memory_bytes: Option<u32>,
    /// Maximum writes emitted per Wasm `check` call (default: 1_024).
    pub max_writes_per_check: Option<u32>,
    /// Maximum write payload bytes per Wasm `check` call (default: 1 MiB).
    pub max_write_bytes_per_check: Option<u32>,
}

#[napi(object)]
pub struct EngineStats {
    pub batches: i64,
    pub changes: i64,
}

#[napi(object)]
pub struct BackupResult {
    pub files: u32,
    pub bytes: i64,
}

#[napi(object)]
pub struct SwapResult {
    pub compile_us: i64,
    pub instantiate_us: i64,
}

fn to_u64(val: i64, field: &str) -> Result<u64> {
    u64::try_from(val).map_err(|_| Error::from_reason(format!("{field} must be non-negative")))
}

fn parse_req_id(val: &JsonValue) -> Result<u128> {
    parse_request_id(val).map_err(Error::from_reason)
}

#[napi]
pub struct NativeDimeDB {
    inner: Arc<RwLock<Option<Arc<DynamicEngine>>>>,
}

impl NativeDimeDB {
    fn engine(&self) -> Result<Arc<DynamicEngine>> {
        let guard = self
            .inner
            .read()
            .map_err(|_| Error::from_reason("database lock poisoned"))?;
        guard
            .as_ref()
            .cloned()
            .ok_or_else(|| Error::from_reason("database is closed"))
    }
}

#[napi]
impl NativeDimeDB {
    /// Opens a dimeDB database in `dir` using `schemaPath` or `schemaToml`.
    #[napi(factory)]
    pub fn open(dir: String, opts: OpenOptions) -> Result<Self> {
        let schema = match (opts.schema_path.as_deref(), opts.schema_toml.as_deref()) {
            (Some(path), None) => {
                DynamicSchema::from_file(Path::new(path)).map_err(Error::from_reason)?
            }
            (None, Some(toml_src)) => {
                let (s, _, _) = DynamicSchema::from_toml_with_lock(
                    toml_src,
                    opts.lock_toml.as_deref(),
                )
                .map_err(Error::from_reason)?;
                s
            }
            (Some(_), Some(_)) => {
                return Err(Error::from_reason(
                    "specify either schemaPath or schemaToml, not both",
                ));
            }
            (None, None) => {
                return Err(Error::from_reason(
                    "either schemaPath or schemaToml is required",
                ));
            }
        };

        let wasm_owned: Option<Vec<u8>> = match (opts.wasm_path.as_deref(), opts.wasm_bytes) {
            (Some(path), None) => Some(std::fs::read(path).map_err(|e| {
                Error::from_reason(format!("failed to read wasm file `{path}`: {e}"))
            })?),
            (None, Some(buf)) => Some(buf.to_vec()),
            (Some(_), Some(_)) => {
                return Err(Error::from_reason(
                    "specify either wasmPath or wasmBytes, not both",
                ));
            }
            (None, None) => None,
        };

        let mut limits = Limits::default();
        if let Some(v) = opts.retry_window_ms {
            limits.retry_window_ms = Some(to_u64(v, "retryWindowMs")?);
        }
        if let Some(v) = opts.lookup_window_ms {
            limits.lookup_window_ms = Some(to_u64(v, "lookupWindowMs")?);
        }
        if let Some(v) = opts.key_skew_ms {
            limits.key_skew_ms = to_u64(v, "keySkewMs")?;
        }
        if let Some(v) = opts.max_rows {
            limits.max_rows = Some(to_u64(v, "maxRows")?);
        }
        if let Some(v) = opts.max_request_ids {
            limits.max_request_ids = Some(to_u64(v, "maxRequestIds")?);
        }
        if let Some(v) = opts.max_batch_ops {
            limits.max_batch_ops = v as usize;
        }
        if let Some(v) = opts.max_waiters {
            limits.max_waiters = v as usize;
        }

        let mut engine_opts = Options::default();
        engine_opts.limits = limits;
        if let Some(v) = opts.log_size {
            engine_opts.log_size = to_u64(v, "logSize")?;
        }
        if let Some(v) = opts.disk_limit {
            engine_opts.disk_limit = Some(to_u64(v, "diskLimit")?);
        }
        if let Some(v) = opts.max_concurrent_lookups {
            engine_opts.max_concurrent_lookups = v as usize;
        }

        let mut wasm_cfg = WasmConfig::default();
        if let Some(v) = opts.fuel_per_check {
            wasm_cfg.fuel_per_check = to_u64(v, "fuelPerCheck")?;
        }
        if let Some(v) = opts.max_memory_bytes {
            wasm_cfg.max_memory_bytes = v as usize;
        }
        if let Some(v) = opts.max_writes_per_check {
            wasm_cfg.max_writes_per_check = v as usize;
        }
        if let Some(v) = opts.max_write_bytes_per_check {
            wasm_cfg.max_write_bytes_per_check = v as usize;
        }

        let engine = DynamicEngine::open_with_rules(
            Path::new(&dir),
            schema,
            wasm_owned.as_deref(),
            engine_opts,
            wasm_cfg,
        )
        .map_err(Error::from_reason)?;

        Ok(NativeDimeDB {
            inner: Arc::new(RwLock::new(Some(Arc::new(engine)))),
        })
    }

    /// Executes a command asynchronously, sharing group-commit batches across concurrent promises.
    #[napi]
    pub async fn call(
        &self,
        command: String,
        request_id: JsonValue,
        args: JsonValue,
    ) -> Result<JsonValue> {
        let req_id = parse_req_id(&request_id)?;
        let engine = self.engine()?;
        engine
            .call_json_async(&command, req_id, &args)
            .await
            .map_err(Error::from_reason)
    }

    /// Executes a command synchronously, blocking the calling thread until durable.
    #[napi]
    pub fn call_sync(
        &self,
        command: String,
        request_id: JsonValue,
        args: JsonValue,
    ) -> Result<JsonValue> {
        let req_id = parse_req_id(&request_id)?;
        let engine = self.engine()?;
        engine
            .call_json(&command, req_id, &args)
            .map_err(Error::from_reason)
    }

    /// Looks up the status of a `requestId` asynchronously.
    #[napi]
    pub async fn lookup(&self, request_id: JsonValue) -> Result<JsonValue> {
        let req_id = parse_req_id(&request_id)?;
        let engine = self.engine()?;
        engine
            .lookup_json_async(req_id)
            .await
            .map_err(Error::from_reason)
    }

    /// Looks up the status of a `requestId` synchronously.
    #[napi]
    pub fn lookup_sync(&self, request_id: JsonValue) -> Result<JsonValue> {
        let req_id = parse_req_id(&request_id)?;
        let engine = self.engine()?;
        engine.lookup_json(req_id).map_err(Error::from_reason)
    }

    /// Lock-free in-memory point read of one row by primary key from `table`.
    #[napi]
    pub fn get(&self, table: String, key: JsonValue) -> Result<Option<JsonValue>> {
        let guard = self
            .inner
            .read()
            .map_err(|_| Error::from_reason("database lock poisoned"))?;
        let engine = guard
            .as_ref()
            .ok_or_else(|| Error::from_reason("database is closed"))?;
        engine.get_json(&table, &key).map_err(Error::from_reason)
    }

    /// Lock-free paginated table scan in logical key order.
    #[napi]
    pub fn list(
        &self,
        table: String,
        after: Option<JsonValue>,
        limit: Option<u32>,
    ) -> Result<JsonValue> {
        let guard = self
            .inner
            .read()
            .map_err(|_| Error::from_reason("database lock poisoned"))?;
        let engine = guard
            .as_ref()
            .ok_or_else(|| Error::from_reason("database is closed"))?;
        engine
            .list_json(&table, after.as_ref(), limit.unwrap_or(0) as usize)
            .map_err(Error::from_reason)
    }

    /// Lock-free O(log N + limit) secondary-index query.
    #[napi]
    pub fn find(
        &self,
        table: String,
        field: String,
        value: JsonValue,
        limit: Option<u32>,
    ) -> Result<JsonValue> {
        let guard = self
            .inner
            .read()
            .map_err(|_| Error::from_reason("database lock poisoned"))?;
        let engine = guard
            .as_ref()
            .ok_or_else(|| Error::from_reason("database is closed"))?;
        engine
            .find_json(&table, &field, &value, limit.unwrap_or(0) as usize)
            .map_err(Error::from_reason)
    }

    /// Hot-swaps the WebAssembly rules module without restarting or losing state.
    #[napi]
    pub fn hot_swap(&self, wasm_bytes: Buffer) -> Result<SwapResult> {
        let engine = self.engine()?;
        let stats = engine
            .hot_swap(wasm_bytes.as_ref())
            .map_err(Error::from_reason)?;
        Ok(SwapResult {
            compile_us: stats.compile_us as i64,
            instantiate_us: stats.instantiate_us as i64,
        })
    }

    /// Creates a consistent backup of the running database in `targetDir`.
    #[napi]
    pub fn backup(&self, target_dir: String) -> Result<BackupResult> {
        let engine = self.engine()?;
        let copied = engine
            .backup(Path::new(&target_dir))
            .map_err(Error::from_reason)?;
        Ok(BackupResult {
            files: copied.files as u32,
            bytes: copied.bytes as i64,
        })
    }

    /// Last sequence number committed and visible to readers.
    #[napi]
    pub fn published_seq(&self) -> Result<i64> {
        let engine = self.engine()?;
        Ok(engine.published_seq() as i64)
    }

    /// Engine commit counters.
    #[napi]
    pub fn stats(&self) -> Result<EngineStats> {
        let engine = self.engine()?;
        let s = engine.stats();
        Ok(EngineStats {
            batches: s.batches as i64,
            changes: s.changes as i64,
        })
    }

    /// Returns true if the engine is closed or stopped after a disk error.
    #[napi]
    pub fn is_stopped(&self) -> Result<bool> {
        let guard = self
            .inner
            .read()
            .map_err(|_| Error::from_reason("database lock poisoned"))?;
        Ok(guard.as_ref().is_none_or(|e| e.is_stopped()))
    }

    /// Cleanly closes the database, writing a whole-state snapshot for fast reopens.
    /// Calling `close()` more than once is a no-op.
    #[napi]
    pub fn close(&self) -> Result<()> {
        let taken = {
            let mut guard = self
                .inner
                .write()
                .map_err(|_| Error::from_reason("database lock poisoned"))?;
            guard.take()
        };
        let Some(mut arc) = taken else {
            return Ok(());
        };
        // Wait briefly for any in-flight async calls to drop their Arc handle so
        // we can write a clean whole-state snapshot.
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            match Arc::try_unwrap(arc) {
                Ok(engine) => return engine.close().map_err(Error::from_reason),
                Err(still_shared) => {
                    if Instant::now() >= deadline {
                        // Drop our handle cleanly (crash-safe) rather than hanging.
                        drop(still_shared);
                        return Ok(());
                    }
                    arc = still_shared;
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        }
    }
}

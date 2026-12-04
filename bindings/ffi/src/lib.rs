//! C ABI shared/static library for embedding `dimedb` (`DynamicEngine`) in Go
//! (`purego` / `cgo`), C/C++, Zig, C#, Ruby, and other languages.
//!
//! All functions accept only scalar integers and pointers (no structs by value
//! and no C callbacks) so callers using `ebitengine/purego` (`CGO_ENABLED=0`)
//! can bind them directly across Linux and macOS (amd64 & arm64).

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::Path;
use std::slice;
use std::sync::mpsc::{Receiver, RecvTimeoutError};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use dimedb::{Completion, Limits, Options, Sink};
use dimedb_wasm::WasmConfig;
use dimedb_wasm::dynamic::{DynamicEngine, DynamicReply, DynamicSchema, parse_request_id};
use serde::Deserialize;
use serde_json::{Value as JsonValue, json};

#[derive(Debug, Deserialize)]
struct OpenConfig {
    dir: String,
    schema_path: Option<String>,
    schema_toml: Option<String>,
    lock_toml: Option<String>,
    wasm_path: Option<String>,
    log_size: Option<u64>,
    retry_window_ms: Option<u64>,
    lookup_window_ms: Option<u64>,
    key_skew_ms: Option<u64>,
    disk_limit: Option<u64>,
    max_rows: Option<u64>,
    max_request_ids: Option<u64>,
    max_batch_ops: Option<usize>,
    max_waiters: Option<usize>,
    max_concurrent_lookups: Option<usize>,
    fuel_per_check: Option<u64>,
    max_memory_bytes: Option<usize>,
    max_writes_per_check: Option<usize>,
    max_write_bytes_per_check: Option<usize>,
}

/// Opaque handle returned by [`dimedb_open`].
pub struct DimeDbHandle {
    engine: RwLock<Option<Arc<DynamicEngine>>>,
    sink: RwLock<Option<Arc<dyn Sink<DynamicReply>>>>,
    rx: Mutex<Receiver<Completion<DynamicReply>>>,
}

impl DimeDbHandle {
    fn get_engine(&self) -> Result<Arc<DynamicEngine>, String> {
        let guard = self
            .engine
            .read()
            .map_err(|_| "database lock poisoned".to_string())?;
        guard
            .as_ref()
            .cloned()
            .ok_or_else(|| "database is closed".to_string())
    }

    fn get_sink(&self) -> Result<Arc<dyn Sink<DynamicReply>>, String> {
        let guard = self
            .sink
            .read()
            .map_err(|_| "sink lock poisoned".to_string())?;
        guard
            .as_ref()
            .cloned()
            .ok_or_else(|| "database is closed".to_string())
    }
}

unsafe fn read_bytes<'a>(ptr: *const u8, len: usize) -> Result<&'a [u8], String> {
    if len == 0 {
        return Ok(&[]);
    }
    if ptr.is_null() {
        return Err("null pointer with non-zero length".to_string());
    }
    Ok(unsafe { slice::from_raw_parts(ptr, len) })
}

unsafe fn read_str<'a>(ptr: *const u8, len: usize) -> Result<&'a str, String> {
    let bytes = unsafe { read_bytes(ptr, len)? };
    std::str::from_utf8(bytes).map_err(|e| format!("invalid UTF-8: {e}"))
}

unsafe fn write_out(buf: Vec<u8>, out_ptr: *mut *mut u8, out_len: *mut usize) {
    if out_ptr.is_null() || out_len.is_null() {
        return;
    }
    let boxed: Box<[u8]> = buf.into_boxed_slice();
    let len = boxed.len();
    let ptr = Box::into_raw(boxed) as *mut u8;
    unsafe {
        *out_ptr = ptr;
        *out_len = len;
    }
}

unsafe fn clear_out(out_ptr: *mut *mut u8, out_len: *mut usize) {
    if !out_ptr.is_null() {
        unsafe { *out_ptr = std::ptr::null_mut() };
    }
    if !out_len.is_null() {
        unsafe { *out_len = 0 };
    }
}

unsafe fn write_err(msg: String, out_ptr: *mut *mut u8, out_len: *mut usize) -> i32 {
    unsafe { write_out(msg.into_bytes(), out_ptr, out_len) };
    -1
}

unsafe fn write_json(val: &JsonValue, out_ptr: *mut *mut u8, out_len: *mut usize) -> i32 {
    match serde_json::to_vec(val) {
        Ok(bytes) => {
            unsafe { write_out(bytes, out_ptr, out_len) };
            0
        }
        Err(e) => unsafe { write_err(format!("JSON encode error: {e}"), out_ptr, out_len) },
    }
}

fn parse_req_id_str(s: &str) -> Result<u128, String> {
    parse_request_id(&JsonValue::String(s.to_string()))
}

fn parse_json_or_empty(bytes: &[u8]) -> Result<JsonValue, String> {
    if bytes.is_empty() {
        return Ok(json!({}));
    }
    serde_json::from_slice(bytes).map_err(|e| format!("invalid JSON: {e}"))
}

fn run_guarded(
    out_ptr: *mut *mut u8,
    out_len: *mut usize,
    f: impl FnOnce() -> Result<Option<Vec<u8>>, String>,
) -> i32 {
    unsafe { clear_out(out_ptr, out_len) };
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(Ok(Some(bytes))) => {
            unsafe { write_out(bytes, out_ptr, out_len) };
            0
        }
        Ok(Ok(None)) => 0,
        Ok(Err(e)) => unsafe { write_err(e, out_ptr, out_len) },
        Err(_) => unsafe {
            write_err("internal panic in dimedb-ffi".to_string(), out_ptr, out_len)
        },
    }
}

/// Frees any buffer allocated by a `dimedb_*` call.
///
/// # Safety
/// `ptr` and `len` must have been returned by a `dimedb_*` function and not
/// already freed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dimedb_free_buf(ptr: *mut u8, len: usize) {
    if ptr.is_null() {
        return;
    }
    let slice_ptr = std::ptr::slice_from_raw_parts_mut(ptr, len);
    unsafe {
        drop(Box::from_raw(slice_ptr));
    }
}

/// Opens a dimeDB `DynamicEngine` from a JSON config object and optional raw
/// Wasm bytes. Returns NULL on error (with UTF-8 error message in `err_ptr`).
///
/// # Safety
/// Pointer/length pairs must point to valid readable memory; `err_ptr`/`err_len`
/// may be NULL or point to writable outputs.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dimedb_open(
    config_json_ptr: *const u8,
    config_json_len: usize,
    wasm_ptr: *const u8,
    wasm_len: usize,
    err_ptr: *mut *mut u8,
    err_len: *mut usize,
) -> *mut DimeDbHandle {
    unsafe { clear_out(err_ptr, err_len) };
    let res = catch_unwind(AssertUnwindSafe(|| -> Result<DimeDbHandle, String> {
        let cfg_bytes = unsafe { read_bytes(config_json_ptr, config_json_len)? };
        let cfg: OpenConfig =
            serde_json::from_slice(cfg_bytes).map_err(|e| format!("invalid config JSON: {e}"))?;

        let schema = match (cfg.schema_path.as_deref(), cfg.schema_toml.as_deref()) {
            (Some(path), None) => DynamicSchema::from_file(Path::new(path))?,
            (None, Some(src)) => {
                let (s, _, _) = DynamicSchema::from_toml_with_lock(src, cfg.lock_toml.as_deref())?;
                s
            }
            (Some(_), Some(_)) => {
                return Err("specify either schema_path or schema_toml, not both".to_string());
            }
            (None, None) => {
                return Err("either schema_path or schema_toml is required".to_string());
            }
        };

        let wasm_arg = if wasm_len > 0 {
            Some(unsafe { read_bytes(wasm_ptr, wasm_len)? }.to_vec())
        } else {
            None
        };
        let wasm_owned = match (cfg.wasm_path.as_deref(), wasm_arg) {
            (Some(path), None) => Some(
                std::fs::read(path)
                    .map_err(|e| format!("failed to read wasm file `{path}`: {e}"))?,
            ),
            (None, Some(bytes)) => Some(bytes),
            (Some(_), Some(_)) => {
                return Err("specify either wasm_path or wasm_bytes, not both".to_string());
            }
            (None, None) => None,
        };

        let mut limits = Limits::default();
        if let Some(v) = cfg.retry_window_ms {
            limits.retry_window_ms = Some(v);
        }
        if let Some(v) = cfg.lookup_window_ms {
            limits.lookup_window_ms = Some(v);
        }
        if let Some(v) = cfg.key_skew_ms {
            limits.key_skew_ms = v;
        }
        if let Some(v) = cfg.max_rows {
            limits.max_rows = Some(v);
        }
        if let Some(v) = cfg.max_request_ids {
            limits.max_request_ids = Some(v);
        }
        if let Some(v) = cfg.max_batch_ops {
            limits.max_batch_ops = v;
        }
        if let Some(v) = cfg.max_waiters {
            limits.max_waiters = v;
        }

        let mut opts = Options::default();
        opts.limits = limits;
        if let Some(v) = cfg.log_size {
            opts.log_size = v;
        }
        if let Some(v) = cfg.disk_limit {
            opts.disk_limit = Some(v);
        }
        if let Some(v) = cfg.max_concurrent_lookups {
            opts.max_concurrent_lookups = v;
        }

        let mut wasm_cfg = WasmConfig::default();
        if let Some(v) = cfg.fuel_per_check {
            wasm_cfg.fuel_per_check = v;
        }
        if let Some(v) = cfg.max_memory_bytes {
            wasm_cfg.max_memory_bytes = v;
        }
        if let Some(v) = cfg.max_writes_per_check {
            wasm_cfg.max_writes_per_check = v;
        }
        if let Some(v) = cfg.max_write_bytes_per_check {
            wasm_cfg.max_write_bytes_per_check = v;
        }

        let engine = DynamicEngine::open_with_rules(
            Path::new(&cfg.dir),
            schema,
            wasm_owned.as_deref(),
            opts,
            wasm_cfg,
        )?;
        let (sink, rx) = DynamicEngine::completions();
        Ok(DimeDbHandle {
            engine: RwLock::new(Some(Arc::new(engine))),
            sink: RwLock::new(Some(sink)),
            rx: Mutex::new(rx),
        })
    }));

    match res {
        Ok(Ok(handle)) => Box::into_raw(Box::new(handle)),
        Ok(Err(e)) => {
            unsafe { write_err(e, err_ptr, err_len) };
            std::ptr::null_mut()
        }
        Err(_) => {
            unsafe {
                write_err(
                    "internal panic in dimedb_open".to_string(),
                    err_ptr,
                    err_len,
                )
            };
            std::ptr::null_mut()
        }
    }
}

/// Signals any thread blocked in [`dimedb_poll_completions`] to wake up
/// immediately and return `-1`, without freeing `handle`. Call this and wait
/// for your poller thread/goroutine to exit before calling [`dimedb_close`].
///
/// # Safety
/// `handle` must be a valid pointer returned by [`dimedb_open`], or NULL.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dimedb_begin_close(handle: *mut DimeDbHandle) {
    if handle.is_null() {
        return;
    }
    let _ = catch_unwind(AssertUnwindSafe(|| {
        let h = unsafe { &*handle };
        if let Ok(mut s) = h.sink.write() {
            s.take();
        }
    }));
}

/// Closes the database cleanly (writing a whole-state snapshot) and frees the
/// handle. Must be called once when no other calls are using `handle`.
///
/// # Safety
/// `handle` must be a valid pointer returned by [`dimedb_open`], or NULL.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dimedb_close(
    handle: *mut DimeDbHandle,
    err_ptr: *mut *mut u8,
    err_len: *mut usize,
) -> i32 {
    unsafe { clear_out(err_ptr, err_len) };
    if handle.is_null() {
        return 0;
    }
    let res = catch_unwind(AssertUnwindSafe(|| -> Result<(), String> {
        let boxed = unsafe { Box::from_raw(handle) };
        // Drop the sink first so any background poller wakes with Disconnected.
        if let Ok(mut s) = boxed.sink.write() {
            s.take();
        }
        let taken = boxed
            .engine
            .write()
            .map_err(|_| "database lock poisoned".to_string())?
            .take();
        let Some(mut arc) = taken else {
            return Ok(());
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            match Arc::try_unwrap(arc) {
                Ok(engine) => return engine.close(),
                Err(still_shared) => {
                    if Instant::now() >= deadline {
                        drop(still_shared);
                        return Ok(());
                    }
                    arc = still_shared;
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        }
    }));
    match res {
        Ok(Ok(())) => 0,
        Ok(Err(e)) => unsafe { write_err(e, err_ptr, err_len) },
        Err(_) => unsafe {
            write_err(
                "internal panic in dimedb_close".to_string(),
                err_ptr,
                err_len,
            )
        },
    }
}

/// Synchronous command execution (blocks until durable).
///
/// # Safety
/// `handle` must be valid; pointer/length pairs must be valid memory.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dimedb_call_sync(
    handle: *mut DimeDbHandle,
    cmd_ptr: *const u8,
    cmd_len: usize,
    req_id_ptr: *const u8,
    req_id_len: usize,
    args_json_ptr: *const u8,
    args_json_len: usize,
    out_ptr: *mut *mut u8,
    out_len: *mut usize,
) -> i32 {
    if handle.is_null() {
        unsafe { clear_out(out_ptr, out_len) };
        return -2;
    }
    run_guarded(out_ptr, out_len, || {
        let h = unsafe { &*handle };
        let cmd = unsafe { read_str(cmd_ptr, cmd_len)? };
        let req_id = parse_req_id_str(unsafe { read_str(req_id_ptr, req_id_len)? })?;
        let args = parse_json_or_empty(unsafe { read_bytes(args_json_ptr, args_json_len)? })?;
        let engine = h.get_engine()?;
        let outcome = engine.call_json(cmd, req_id, &args)?;
        serde_json::to_vec(&outcome)
            .map(Some)
            .map_err(|e| format!("JSON encode error: {e}"))
    })
}

/// Non-blocking command submission. Queues the command into the current
/// group-commit batch and returns immediately; the outcome is later drained via
/// [`dimedb_poll_completions`] under `tag`.
///
/// # Safety
/// `handle` must be valid; pointer/length pairs must be valid memory.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dimedb_submit(
    handle: *mut DimeDbHandle,
    cmd_ptr: *const u8,
    cmd_len: usize,
    req_id_ptr: *const u8,
    req_id_len: usize,
    args_json_ptr: *const u8,
    args_json_len: usize,
    tag: u64,
    err_ptr: *mut *mut u8,
    err_len: *mut usize,
) -> i32 {
    if handle.is_null() {
        unsafe { clear_out(err_ptr, err_len) };
        return -2;
    }
    run_guarded(err_ptr, err_len, || {
        let h = unsafe { &*handle };
        let cmd = unsafe { read_str(cmd_ptr, cmd_len)? };
        let req_id = parse_req_id_str(unsafe { read_str(req_id_ptr, req_id_len)? })?;
        let args = parse_json_or_empty(unsafe { read_bytes(args_json_ptr, args_json_len)? })?;
        let engine = h.get_engine()?;
        let sink = h.get_sink()?;
        engine.submit_json(cmd, req_id, &args, tag, &sink)?;
        Ok(None)
    })
}

/// Blocks up to `timeout_ms` for at least one completion from [`dimedb_submit`],
/// then drains all immediately available completions into a single binary buffer:
/// `[count: u32 LE] ([tag: u64 LE][json_len: u32 LE][outcome_json...])*`.
///
/// Returns `1` if completions were written, `0` on timeout, `-1` if closed,
/// `-2` if handle is NULL.
///
/// # Safety
/// `handle` must be valid; `out_ptr`/`out_len` must be valid writable pointers.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dimedb_poll_completions(
    handle: *mut DimeDbHandle,
    timeout_ms: u32,
    out_ptr: *mut *mut u8,
    out_len: *mut usize,
) -> i32 {
    unsafe { clear_out(out_ptr, out_len) };
    if handle.is_null() {
        return -2;
    }
    let res = catch_unwind(AssertUnwindSafe(|| -> i32 {
        let h = unsafe { &*handle };
        let rx = match h.rx.lock() {
            Ok(g) => g,
            Err(_) => return -1,
        };
        let first = match rx.recv_timeout(Duration::from_millis(u64::from(timeout_ms))) {
            Ok(item) => item,
            Err(RecvTimeoutError::Timeout) => {
                // If engine was closed while waiting, signal closed.
                if h.engine.read().map_or(true, |g| g.is_none()) {
                    return -1;
                }
                return 0;
            }
            Err(RecvTimeoutError::Disconnected) => return -1,
        };
        let mut items = vec![first];
        while items.len() < 4096 {
            match rx.try_recv() {
                Ok(item) => items.push(item),
                Err(_) => break,
            }
        }
        drop(rx);

        let Ok(engine) = h.get_engine() else {
            return -1;
        };

        let mut buf = Vec::with_capacity(4 + items.len() * 64);
        buf.extend_from_slice(&(items.len() as u32).to_le_bytes());
        for (tag, outcome) in items {
            let val = engine.outcome_to_json(outcome);
            let json_bytes =
                serde_json::to_vec(&val).unwrap_or_else(|_| b"{\"outcome\":\"unknown\"}".to_vec());
            buf.extend_from_slice(&tag.to_le_bytes());
            buf.extend_from_slice(&(json_bytes.len() as u32).to_le_bytes());
            buf.extend_from_slice(&json_bytes);
        }
        unsafe { write_out(buf, out_ptr, out_len) };
        1
    }));
    res.unwrap_or(-1)
}

/// Looks up the status of a `request_id`.
///
/// # Safety
/// `handle` must be valid; pointer/length pairs must be valid memory.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dimedb_lookup(
    handle: *mut DimeDbHandle,
    req_id_ptr: *const u8,
    req_id_len: usize,
    out_ptr: *mut *mut u8,
    out_len: *mut usize,
) -> i32 {
    if handle.is_null() {
        unsafe { clear_out(out_ptr, out_len) };
        return -2;
    }
    run_guarded(out_ptr, out_len, || {
        let h = unsafe { &*handle };
        let req_id = parse_req_id_str(unsafe { read_str(req_id_ptr, req_id_len)? })?;
        let engine = h.get_engine()?;
        let val = engine.lookup_json(req_id)?;
        serde_json::to_vec(&val)
            .map(Some)
            .map_err(|e| format!("JSON encode error: {e}"))
    })
}

/// Lock-free in-memory point read by primary key. Writes JSON object or `null`.
///
/// # Safety
/// `handle` must be valid; pointer/length pairs must be valid memory.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dimedb_get(
    handle: *mut DimeDbHandle,
    table_ptr: *const u8,
    table_len: usize,
    key_json_ptr: *const u8,
    key_json_len: usize,
    out_ptr: *mut *mut u8,
    out_len: *mut usize,
) -> i32 {
    if handle.is_null() {
        unsafe { clear_out(out_ptr, out_len) };
        return -2;
    }
    run_guarded(out_ptr, out_len, || {
        let h = unsafe { &*handle };
        let table = unsafe { read_str(table_ptr, table_len)? };
        let key_bytes = unsafe { read_bytes(key_json_ptr, key_json_len)? };
        let key: JsonValue =
            serde_json::from_slice(key_bytes).map_err(|e| format!("invalid key JSON: {e}"))?;
        let guard = h
            .engine
            .read()
            .map_err(|_| "database lock poisoned".to_string())?;
        let engine = guard
            .as_ref()
            .ok_or_else(|| "database is closed".to_string())?;
        let val = engine.get_json(table, &key)?.unwrap_or(JsonValue::Null);
        serde_json::to_vec(&val)
            .map(Some)
            .map_err(|e| format!("JSON encode error: {e}"))
    })
}

/// Lock-free paginated scan over `table` in logical key order.
///
/// # Safety
/// `handle` must be valid; pointer/length pairs must be valid memory.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dimedb_list(
    handle: *mut DimeDbHandle,
    table_ptr: *const u8,
    table_len: usize,
    after_json_ptr: *const u8,
    after_json_len: usize,
    limit: u32,
    out_ptr: *mut *mut u8,
    out_len: *mut usize,
) -> i32 {
    if handle.is_null() {
        unsafe { clear_out(out_ptr, out_len) };
        return -2;
    }
    run_guarded(out_ptr, out_len, || {
        let h = unsafe { &*handle };
        let table = unsafe { read_str(table_ptr, table_len)? };
        let after = if after_json_len == 0 {
            None
        } else {
            let bytes = unsafe { read_bytes(after_json_ptr, after_json_len)? };
            let v: JsonValue =
                serde_json::from_slice(bytes).map_err(|e| format!("invalid after JSON: {e}"))?;
            if v.is_null() { None } else { Some(v) }
        };
        let guard = h
            .engine
            .read()
            .map_err(|_| "database lock poisoned".to_string())?;
        let engine = guard
            .as_ref()
            .ok_or_else(|| "database is closed".to_string())?;
        let val = engine.list_json(table, after.as_ref(), limit as usize)?;
        serde_json::to_vec(&val)
            .map(Some)
            .map_err(|e| format!("JSON encode error: {e}"))
    })
}

/// Lock-free secondary-index query.
///
/// # Safety
/// `handle` must be valid; pointer/length pairs must be valid memory.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dimedb_find(
    handle: *mut DimeDbHandle,
    table_ptr: *const u8,
    table_len: usize,
    field_ptr: *const u8,
    field_len: usize,
    value_json_ptr: *const u8,
    value_json_len: usize,
    limit: u32,
    out_ptr: *mut *mut u8,
    out_len: *mut usize,
) -> i32 {
    if handle.is_null() {
        unsafe { clear_out(out_ptr, out_len) };
        return -2;
    }
    run_guarded(out_ptr, out_len, || {
        let h = unsafe { &*handle };
        let table = unsafe { read_str(table_ptr, table_len)? };
        let field = unsafe { read_str(field_ptr, field_len)? };
        let value_bytes = unsafe { read_bytes(value_json_ptr, value_json_len)? };
        let value: JsonValue =
            serde_json::from_slice(value_bytes).map_err(|e| format!("invalid value JSON: {e}"))?;
        let guard = h
            .engine
            .read()
            .map_err(|_| "database lock poisoned".to_string())?;
        let engine = guard
            .as_ref()
            .ok_or_else(|| "database is closed".to_string())?;
        let val = engine.find_json(table, field, &value, limit as usize)?;
        serde_json::to_vec(&val)
            .map(Some)
            .map_err(|e| format!("JSON encode error: {e}"))
    })
}

/// Hot-swaps the Wasm rule module without restarting.
///
/// # Safety
/// `handle` must be valid; `wasm_ptr`/`wasm_len` must be readable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dimedb_hot_swap(
    handle: *mut DimeDbHandle,
    wasm_ptr: *const u8,
    wasm_len: usize,
    out_ptr: *mut *mut u8,
    out_len: *mut usize,
) -> i32 {
    if handle.is_null() {
        unsafe { clear_out(out_ptr, out_len) };
        return -2;
    }
    run_guarded(out_ptr, out_len, || {
        let h = unsafe { &*handle };
        let bytes = unsafe { read_bytes(wasm_ptr, wasm_len)? };
        let engine = h.get_engine()?;
        let stats = engine.hot_swap(bytes)?;
        let val = json!({
            "compile_us": stats.compile_us,
            "instantiate_us": stats.instantiate_us,
        });
        serde_json::to_vec(&val)
            .map(Some)
            .map_err(|e| format!("JSON encode error: {e}"))
    })
}

/// Creates a consistent backup in `target_dir`.
///
/// # Safety
/// `handle` must be valid; `target_dir_ptr`/`target_dir_len` must be readable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dimedb_backup(
    handle: *mut DimeDbHandle,
    target_dir_ptr: *const u8,
    target_dir_len: usize,
    out_ptr: *mut *mut u8,
    out_len: *mut usize,
) -> i32 {
    if handle.is_null() {
        unsafe { clear_out(out_ptr, out_len) };
        return -2;
    }
    run_guarded(out_ptr, out_len, || {
        let h = unsafe { &*handle };
        let target = unsafe { read_str(target_dir_ptr, target_dir_len)? };
        let engine = h.get_engine()?;
        let copied = engine.backup(Path::new(target))?;
        let val = json!({
            "files": copied.files,
            "bytes": copied.bytes,
        });
        serde_json::to_vec(&val)
            .map(Some)
            .map_err(|e| format!("JSON encode error: {e}"))
    })
}

/// Returns the last committed sequence number visible to readers (`0` if invalid/closed).
///
/// # Safety
/// `handle` must be valid or NULL.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dimedb_published_seq(handle: *mut DimeDbHandle) -> u64 {
    if handle.is_null() {
        return 0;
    }
    catch_unwind(AssertUnwindSafe(|| {
        let h = unsafe { &*handle };
        h.get_engine().map_or(0, |e| e.published_seq())
    }))
    .unwrap_or(0)
}

/// Returns engine counters as JSON `{ "batches": ..., "changes": ... }`.
///
/// # Safety
/// `handle` must be valid; `out_ptr`/`out_len` must be valid writable pointers.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dimedb_stats(
    handle: *mut DimeDbHandle,
    out_ptr: *mut *mut u8,
    out_len: *mut usize,
) -> i32 {
    if handle.is_null() {
        unsafe { clear_out(out_ptr, out_len) };
        return -2;
    }
    unsafe { clear_out(out_ptr, out_len) };
    match catch_unwind(AssertUnwindSafe(|| -> Result<JsonValue, String> {
        let h = unsafe { &*handle };
        let engine = h.get_engine()?;
        let s = engine.stats();
        Ok(json!({
            "batches": s.batches,
            "changes": s.changes,
        }))
    })) {
        Ok(Ok(val)) => unsafe { write_json(&val, out_ptr, out_len) },
        Ok(Err(e)) => unsafe { write_err(e, out_ptr, out_len) },
        Err(_) => unsafe {
            write_err(
                "internal panic in dimedb_stats".to_string(),
                out_ptr,
                out_len,
            )
        },
    }
}

/// Returns `1` if the engine is stopped or closed, `0` otherwise.
///
/// # Safety
/// `handle` must be valid or NULL.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dimedb_is_stopped(handle: *mut DimeDbHandle) -> i32 {
    if handle.is_null() {
        return 1;
    }
    catch_unwind(AssertUnwindSafe(|| {
        let h = unsafe { &*handle };
        let stopped = h
            .engine
            .read()
            .map_or(true, |g| g.as_ref().is_none_or(|e| e.is_stopped()));
        i32::from(stopped)
    }))
    .unwrap_or(1)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn take_string(ptr: *mut u8, len: usize) -> String {
        if ptr.is_null() {
            return String::new();
        }
        let s = unsafe { std::str::from_utf8(slice::from_raw_parts(ptr, len)) }
            .expect("utf8")
            .to_string();
        unsafe { dimedb_free_buf(ptr, len) };
        s
    }

    #[test]
    fn ffi_open_submit_poll_get_and_close() {
        let dir = std::env::temp_dir().join(format!(
            "dimedb-ffi-test-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let cfg = json!({
            "dir": dir.to_string_lossy(),
            "schema_toml": "[app]\nname = \"Ledger\"\nversion = 1\npreset = \"ledger\"\n",
        });
        let cfg_bytes = serde_json::to_vec(&cfg).unwrap();
        let mut out_ptr: *mut u8 = std::ptr::null_mut();
        let mut out_len: usize = 0;

        let handle = unsafe {
            dimedb_open(
                cfg_bytes.as_ptr(),
                cfg_bytes.len(),
                std::ptr::null(),
                0,
                &mut out_ptr,
                &mut out_len,
            )
        };
        assert!(
            !handle.is_null(),
            "open error: {}",
            take_string(out_ptr, out_len)
        );

        // Non-blocking submit + poll_completions
        let cmd = b"CreateAccount";
        let req_id = b"1";
        let args = br#"{"account":7,"balance":100}"#;
        let rc = unsafe {
            dimedb_submit(
                handle,
                cmd.as_ptr(),
                cmd.len(),
                req_id.as_ptr(),
                req_id.len(),
                args.as_ptr(),
                args.len(),
                42,
                &mut out_ptr,
                &mut out_len,
            )
        };
        assert_eq!(rc, 0, "submit error: {}", take_string(out_ptr, out_len));

        let prc = unsafe { dimedb_poll_completions(handle, 5000, &mut out_ptr, &mut out_len) };
        assert_eq!(prc, 1);
        let raw = unsafe { slice::from_raw_parts(out_ptr, out_len) };
        let count = u32::from_le_bytes(raw[0..4].try_into().unwrap());
        assert_eq!(count, 1);
        let tag = u64::from_le_bytes(raw[4..12].try_into().unwrap());
        assert_eq!(tag, 42);
        let jlen = u32::from_le_bytes(raw[12..16].try_into().unwrap()) as usize;
        let outcome: JsonValue = serde_json::from_slice(&raw[16..16 + jlen]).unwrap();
        assert_eq!(
            outcome,
            json!({ "outcome": "done", "reply": { "kind": "Ok" } })
        );
        unsafe { dimedb_free_buf(out_ptr, out_len) };

        // Point read
        let tbl = b"accounts";
        let key = b"7";
        let grc = unsafe {
            dimedb_get(
                handle,
                tbl.as_ptr(),
                tbl.len(),
                key.as_ptr(),
                key.len(),
                &mut out_ptr,
                &mut out_len,
            )
        };
        assert_eq!(grc, 0);
        let acct: JsonValue = serde_json::from_str(&take_string(out_ptr, out_len)).unwrap();
        assert_eq!(acct["balance"], 100);

        let crc = unsafe { dimedb_close(handle, &mut out_ptr, &mut out_len) };
        assert_eq!(crc, 0, "close error: {}", take_string(out_ptr, out_len));
        let _ = std::fs::remove_dir_all(&dir);
    }
}

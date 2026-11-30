//! Generic WebAssembly rule runtime, hot-swap, and shadow mode for dimeDB.
//!
//! Any [`dimedb::Program`] whose [`dimedb::Tables`] state derives `Tables` can
//! evaluate `check` inside a persistent, sandboxed `wasmtime` instance and
//! hot-swap rule modules at runtime via [`dimedb::Engine::set_checker`] without
//! restarting or reloading state.
//!
//! # Host ABI (`env` module)
//!
//! - `host_get(table: u32, key_ptr: u32, key_len: u32, out_ptr: u32, out_cap: u32) -> i32`
//!   Returns encoded value length (`>= 0`), `-1` if missing/invalid, `-2` if buffer too small.
//! - `host_find(table: u32, idx_key_ptr: u32, idx_key_len: u32, out_ptr: u32, out_cap: u32) -> i32`
//!   Writes `[count: u32, (key_len: u32, key_bytes..., val_len: u32, val_bytes...)*]` into
//!   `out_ptr..out_ptr+out_cap` and returns total bytes written (`>= 4`), `-1` on invalid key/table,
//!   or `-2` if buffer too small.
//! - `host_emit_put(table: u32, key_ptr: u32, key_len: u32, val_ptr: u32, val_len: u32) -> i32`
//!   Appends a decoded `Row::Put` write to the current command's write list. Returns `0` on success.
//! - `host_emit_delete(table: u32, key_ptr: u32, key_len: u32) -> i32`
//!   Appends a decoded `Row::Delete` write to the current command's write list. Returns `0` on success.
//!
//! # Guest exports
//!
//! - `memory`: linear memory
//! - `scratch_ptr() -> u32`: base offset of a >= 8 KiB scratch region in linear memory
//! - `check(cmd_ptr: u32, cmd_len: u32, now_ms: u64, reply_ptr: u32, reply_cap: u32) -> i64`
//!   Returns `reply_len >= 0` for `Verdict::Accept`, or `-(reply_len + 1) < 0` for `Verdict::Reject`.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use dimedb::table::Tables;
use dimedb::wire::{Decode, Encode, Reader};
use dimedb::{Checker, Program, Verdict, Write};
use wasmtime::{
    Caller, Config, Engine, Linker, Memory, Module, Store, StoreLimits, StoreLimitsBuilder,
    TypedFunc,
};

pub mod codegen;
pub mod dynamic;
pub mod rules;

const CMD_OFFSET: u32 = 0;
const REPLY_OFFSET: u32 = 4096;
const REPLY_CAP: u32 = 4096;

const MAX_VAL_BUF_RETAIN: usize = 64 * 1024;

#[derive(Debug, Clone, Copy)]
pub struct WasmConfig {
    /// Enable Wasmtime fuel metering to bound each `check` execution.
    pub consume_fuel: bool,
    /// Fuel budget per `check` call when `consume_fuel` is true.
    pub fuel_per_check: u64,
    /// Maximum linear memory a guest Wasm instance may allocate (in bytes).
    pub max_memory_bytes: usize,
    /// Maximum number of row writes a single `check` call may emit.
    pub max_writes_per_check: usize,
    /// Maximum total key + value bytes a single `check` call may emit.
    pub max_write_bytes_per_check: usize,
}

impl Default for WasmConfig {
    fn default() -> Self {
        WasmConfig {
            consume_fuel: true,
            fuel_per_check: 200_000,
            max_memory_bytes: 16 * 1024 * 1024,
            max_writes_per_check: 1024,
            max_write_bytes_per_check: 1024 * 1024,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct SwapStats {
    pub compile_us: u64,
    pub instantiate_us: u64,
}

/// A pre-compiled Wasm rule module ready for fast (~30 µs) instantiation.
pub struct CompiledRules {
    engine: Engine,
    module: Module,
    config: WasmConfig,
    compile_us: u64,
}

impl CompiledRules {
    /// Compiles `wasm_bytes` off the writer lock so hot-swapping only pays
    /// instantiation time.
    pub fn compile(wasm_bytes: &[u8], config: WasmConfig) -> Result<Self, String> {
        let mut wt_cfg = Config::new();
        wt_cfg.consume_fuel(config.consume_fuel);
        let engine = Engine::new(&wt_cfg).map_err(|e| e.to_string())?;
        let t0 = Instant::now();
        let module = Module::new(&engine, wasm_bytes).map_err(|e| e.to_string())?;
        let compile_us = t0.elapsed().as_micros() as u64;
        Ok(CompiledRules {
            engine,
            module,
            config,
            compile_us,
        })
    }

    pub fn compile_us(&self) -> u64 {
        self.compile_us
    }
}

pub(crate) struct HostCtx<P: Program> {
    /// Non-null only for the synchronous duration of `WasmRuntime::check`.
    state_ptr: *const P::State,
    writes: Vec<Write<P>>,
    write_bytes: usize,
    emit_failed: bool,
    consume_fuel: bool,
    max_writes: usize,
    max_write_bytes: usize,
    limits: StoreLimits,
    /// Reusable buffers to avoid per-call heap allocations in host functions.
    key_buf: Vec<u8>,
    val_buf: Vec<u8>,
}

// Safety: `WasmRuntime<P>` is owned exclusively by the single writer (or caller)
// and `state_ptr` is cleared by `StateGuard` before `check` returns or unwinds.
unsafe impl<P: Program> Send for HostCtx<P> {}

/// RAII guard that binds `state_ptr` for the duration of one `check` call and
/// unconditionally clears it (even if a host callback panics in an unwind build).
pub(crate) struct StateGuard<'a, P: Program> {
    pub(crate) store: &'a mut Store<HostCtx<P>>,
}

impl<P: Program> StateGuard<'_, P> {
    pub(crate) fn enter<'a>(
        store: &'a mut Store<HostCtx<P>>,
        state: &P::State,
    ) -> StateGuard<'a, P> {
        let ctx = store.data_mut();
        ctx.state_ptr = state as *const P::State;
        ctx.writes.clear();
        ctx.write_bytes = 0;
        ctx.emit_failed = false;
        StateGuard { store }
    }

    pub(crate) fn emit_failed(&self) -> bool {
        self.store.data().emit_failed
    }

    pub(crate) fn take_writes(&mut self) -> Vec<Write<P>> {
        std::mem::take(&mut self.store.data_mut().writes)
    }
}

impl<P: Program> Drop for StateGuard<'_, P> {
    fn drop(&mut self) {
        let ctx = self.store.data_mut();
        ctx.state_ptr = std::ptr::null();
        ctx.write_bytes = 0;
        ctx.emit_failed = false;
        if ctx.val_buf.capacity() > MAX_VAL_BUF_RETAIN {
            ctx.val_buf = Vec::with_capacity(128);
        }
    }
}

/// Persistent, pre-instantiated WebAssembly rule evaluator for any [`Program`].
pub struct WasmRuntime<P: Program> {
    engine: Engine,
    module: Module,
    linker: Linker<HostCtx<P>>,
    config: WasmConfig,
    store: Store<HostCtx<P>>,
    memory: Memory,
    check_fn: TypedFunc<(u32, u32, u64, u32, u32), i64>,
    scratch_base: u32,
    cmd_buf: Vec<u8>,
    reply_buf: Vec<u8>,
    reject_on_trap: P::Reply,
}

impl<P: Program> WasmRuntime<P> {
    /// Compiles and instantiates `wasm_bytes` into a new runtime.
    /// `reject_on_trap` is returned as `Verdict::Reject` if a Wasm rule traps
    /// or exhausts its fuel budget.
    pub fn new(
        wasm_bytes: &[u8],
        config: WasmConfig,
        reject_on_trap: P::Reply,
    ) -> Result<Self, String> {
        let compiled = CompiledRules::compile(wasm_bytes, config)?;
        Self::from_compiled(&compiled, reject_on_trap)
    }

    /// Instantiates a pre-compiled [`CompiledRules`] into a runtime.
    pub fn from_compiled(
        compiled: &CompiledRules,
        reject_on_trap: P::Reply,
    ) -> Result<Self, String> {
        let linker = build_linker::<P>(&compiled.engine)?;
        let (store, memory, check_fn, scratch_base, _) =
            instantiate_module::<P>(&compiled.engine, &linker, &compiled.module, compiled.config)?;
        Ok(WasmRuntime {
            engine: compiled.engine.clone(),
            module: compiled.module.clone(),
            linker,
            config: compiled.config,
            store,
            memory,
            check_fn,
            scratch_base,
            cmd_buf: Vec::with_capacity(128),
            reply_buf: vec![0u8; 256],
            reject_on_trap,
        })
    }

    /// Compiles and hot-swaps a new Wasm module into this runtime in place.
    pub fn swap(&mut self, wasm_bytes: &[u8]) -> Result<SwapStats, String> {
        let t0 = Instant::now();
        let module = Module::new(&self.engine, wasm_bytes).map_err(|e| e.to_string())?;
        let compile_us = t0.elapsed().as_micros() as u64;
        let (store, memory, check_fn, scratch_base, instantiate_us) =
            instantiate_module::<P>(&self.engine, &self.linker, &module, self.config)?;
        self.module = module;
        self.store = store;
        self.memory = memory;
        self.check_fn = check_fn;
        self.scratch_base = scratch_base;
        Ok(SwapStats {
            compile_us,
            instantiate_us,
        })
    }

    /// Evaluates one command against `state` using the active Wasm module.
    pub fn check(
        &mut self,
        state: &P::State,
        command: &P::Command,
        now_ms: u64,
    ) -> Verdict<Write<P>, P::Reply> {
        self.cmd_buf.clear();
        command.encode(&mut self.cmd_buf);
        if self.cmd_buf.len() > REPLY_OFFSET as usize {
            return Verdict::Reject(self.reject_on_trap.clone());
        }
        let Some(cmd_ptr) = self.scratch_base.checked_add(CMD_OFFSET) else {
            return Verdict::Reject(self.reject_on_trap.clone());
        };
        let Some(reply_ptr) = self.scratch_base.checked_add(REPLY_OFFSET) else {
            return Verdict::Reject(self.reject_on_trap.clone());
        };

        if self
            .memory
            .write(&mut self.store, cmd_ptr as usize, &self.cmd_buf)
            .is_err()
        {
            return Verdict::Reject(self.reject_on_trap.clone());
        }

        if self.config.consume_fuel {
            let _ = self.store.set_fuel(self.config.fuel_per_check);
        }
        let (res, writes, emit_failed) = {
            let mut guard = StateGuard::enter(&mut self.store, state);
            let res = self.check_fn.call(
                &mut *guard.store,
                (
                    cmd_ptr,
                    self.cmd_buf.len() as u32,
                    now_ms,
                    reply_ptr,
                    REPLY_CAP,
                ),
            );
            let emit_failed = guard.emit_failed();
            let writes = guard.take_writes();
            (res, writes, emit_failed)
        };

        let Ok(code) = res else {
            // Re-instantiate clean linear memory & store after any trap (`H6`)!
            if let Ok((store, memory, check_fn, scratch_base, _)) =
                instantiate_module::<P>(&self.engine, &self.linker, &self.module, self.config)
            {
                self.store = store;
                self.memory = memory;
                self.check_fn = check_fn;
                self.scratch_base = scratch_base;
            }
            return Verdict::Reject(self.reject_on_trap.clone());
        };
        // Reject partial/torn write lists if any host_emit_* failed (`C4`)!
        if emit_failed {
            return Verdict::Reject(self.reject_on_trap.clone());
        }
        let (accepted, reply_len) = if code >= 0 {
            (true, code as usize)
        } else {
            (false, (-(code + 1)) as usize)
        };
        if reply_len > REPLY_CAP as usize {
            return Verdict::Reject(self.reject_on_trap.clone());
        }
        if self.reply_buf.len() < reply_len {
            self.reply_buf.resize(reply_len, 0);
        }
        let slice = &mut self.reply_buf[..reply_len];
        if self
            .memory
            .read(&self.store, reply_ptr as usize, slice)
            .is_err()
        {
            return Verdict::Reject(self.reject_on_trap.clone());
        }
        let mut r = Reader::new(slice);
        let Some(reply) = P::Reply::decode(&mut r).filter(|_| r.is_empty()) else {
            return Verdict::Reject(self.reject_on_trap.clone());
        };
        if accepted {
            Verdict::Accept(writes, reply)
        } else {
            Verdict::Reject(reply)
        }
    }

    /// Converts this runtime into a [`Checker<P>`] that can be installed on any
    /// [`dimedb::Engine<P>`] via [`dimedb::Engine::set_checker`].
    pub fn into_checker(mut self) -> Checker<P> {
        Box::new(move |state, command, now_ms| self.check(state, command, now_ms))
    }
}

fn charge_host_fuel<P: Program>(caller: &mut Caller<'_, HostCtx<P>>, bytes: usize) {
    if caller.data().consume_fuel
        && let Ok(cur) = caller.get_fuel()
    {
        let cost = 16u64.saturating_add((bytes as u64) / 16);
        let _ = caller.set_fuel(cur.saturating_sub(cost));
    }
}

fn build_linker<P: Program>(engine: &Engine) -> Result<Linker<HostCtx<P>>, String> {
    let mut linker: Linker<HostCtx<P>> = Linker::new(engine);

    linker
        .func_wrap(
            "env",
            "host_get",
            |mut caller: Caller<'_, HostCtx<P>>,
             table: u32,
             key_ptr: u32,
             key_len: u32,
             out_ptr: u32,
             out_cap: u32|
             -> i32 {
                let Ok(table) = u8::try_from(table) else {
                    return -1;
                };
                let Some(mem) = caller.get_export("memory").and_then(|e| e.into_memory()) else {
                    return -1;
                };
                let key_len = key_len as usize;
                let Some(key_end) = (key_ptr as usize).checked_add(key_len) else {
                    return -1;
                };
                let (data, store) = mem.data_and_store_mut(&mut caller);
                let Some(key_slice) = data.get(key_ptr as usize..key_end) else {
                    return -1;
                };
                store.key_buf.clear();
                store.key_buf.extend_from_slice(key_slice);
                let state_ptr = store.state_ptr;
                if state_ptr.is_null() {
                    return -1;
                }
                store.val_buf.clear();
                // Safety: `state_ptr` is valid for the duration of `check`.
                let state = unsafe { &*state_ptr };
                let found = match state.get_encoded(table, &store.key_buf, &mut store.val_buf) {
                    Some(true) => true,
                    Some(false) | None => false,
                };
                if !found {
                    charge_host_fuel(&mut caller, key_len);
                    return -1;
                }
                let n = store.val_buf.len();
                if n > out_cap as usize {
                    charge_host_fuel(&mut caller, key_len.saturating_add(n));
                    return -2;
                }
                let Some(out_end) = (out_ptr as usize).checked_add(n) else {
                    return -2;
                };
                let Some(dst) = data.get_mut(out_ptr as usize..out_end) else {
                    return -2;
                };
                dst.copy_from_slice(&store.val_buf);
                charge_host_fuel(&mut caller, key_len.saturating_add(n));
                n as i32
            },
        )
        .map_err(|e| e.to_string())?;

    linker
        .func_wrap(
            "env",
            "host_find",
            |mut caller: Caller<'_, HostCtx<P>>,
             table: u32,
             idx_key_ptr: u32,
             idx_key_len: u32,
             out_ptr: u32,
             out_cap: u32|
             -> i32 {
                let Ok(table) = u8::try_from(table) else {
                    return -1;
                };
                let Some(mem) = caller.get_export("memory").and_then(|e| e.into_memory()) else {
                    return -1;
                };
                let idx_len = idx_key_len as usize;
                let Some(idx_end) = (idx_key_ptr as usize).checked_add(idx_len) else {
                    return -1;
                };
                let (data, store) = mem.data_and_store_mut(&mut caller);
                let Some(key_slice) = data.get(idx_key_ptr as usize..idx_end) else {
                    return -1;
                };
                store.key_buf.clear();
                store.key_buf.extend_from_slice(key_slice);
                let state_ptr = store.state_ptr;
                if state_ptr.is_null() {
                    return -1;
                }
                store.val_buf.clear();
                // Reserve 4 bytes for the row count prefix.
                store.val_buf.extend_from_slice(&0u32.to_le_bytes());
                // Safety: `state_ptr` is valid for the duration of `check`.
                let state = unsafe { &*state_ptr };
                let Some(count) = state.find_encoded(table, &store.key_buf, &mut store.val_buf)
                else {
                    charge_host_fuel(&mut caller, idx_len);
                    return -1;
                };
                store.val_buf[0..4].copy_from_slice(&count.to_le_bytes());
                let n = store.val_buf.len();
                if n > out_cap as usize {
                    charge_host_fuel(&mut caller, idx_len.saturating_add(n));
                    return -2;
                }
                let Some(out_end) = (out_ptr as usize).checked_add(n) else {
                    return -2;
                };
                let Some(dst) = data.get_mut(out_ptr as usize..out_end) else {
                    return -2;
                };
                dst.copy_from_slice(&store.val_buf);
                charge_host_fuel(&mut caller, idx_len.saturating_add(n));
                n as i32
            },
        )
        .map_err(|e| e.to_string())?;

    linker
        .func_wrap(
            "env",
            "host_emit_put",
            |mut caller: Caller<'_, HostCtx<P>>,
             table: u32,
             key_ptr: u32,
             key_len: u32,
             val_ptr: u32,
             val_len: u32|
             -> i32 {
                let Ok(table) = u8::try_from(table) else {
                    caller.data_mut().emit_failed = true;
                    return -1;
                };
                let Some(mem) = caller.get_export("memory").and_then(|e| e.into_memory()) else {
                    caller.data_mut().emit_failed = true;
                    return -1;
                };
                let Some(key_end) = (key_ptr as usize).checked_add(key_len as usize) else {
                    caller.data_mut().emit_failed = true;
                    return -1;
                };
                let Some(val_end) = (val_ptr as usize).checked_add(val_len as usize) else {
                    caller.data_mut().emit_failed = true;
                    return -1;
                };
                let (data, store) = mem.data_and_store_mut(&mut caller);
                let Some(k) = data.get(key_ptr as usize..key_end) else {
                    store.emit_failed = true;
                    return -1;
                };
                let Some(v) = data.get(val_ptr as usize..val_end) else {
                    store.emit_failed = true;
                    return -1;
                };
                if store.writes.len() >= store.max_writes {
                    store.emit_failed = true;
                    return -3;
                }
                let Some(entry_bytes) = (key_len as usize).checked_add(val_len as usize) else {
                    store.emit_failed = true;
                    return -3;
                };
                let Some(next_bytes) = store.write_bytes.checked_add(entry_bytes) else {
                    store.emit_failed = true;
                    return -3;
                };
                if next_bytes > store.max_write_bytes {
                    store.emit_failed = true;
                    return -3;
                }
                let Some(write) = P::State::decode_put(table, k, v) else {
                    store.emit_failed = true;
                    return -1;
                };
                store.write_bytes = next_bytes;
                store.writes.push(write);
                charge_host_fuel(&mut caller, entry_bytes);
                0
            },
        )
        .map_err(|e| e.to_string())?;

    linker
        .func_wrap(
            "env",
            "host_emit_delete",
            |mut caller: Caller<'_, HostCtx<P>>, table: u32, key_ptr: u32, key_len: u32| -> i32 {
                let Ok(table) = u8::try_from(table) else {
                    caller.data_mut().emit_failed = true;
                    return -1;
                };
                let Some(mem) = caller.get_export("memory").and_then(|e| e.into_memory()) else {
                    caller.data_mut().emit_failed = true;
                    return -1;
                };
                let Some(key_end) = (key_ptr as usize).checked_add(key_len as usize) else {
                    caller.data_mut().emit_failed = true;
                    return -1;
                };
                let (data, store) = mem.data_and_store_mut(&mut caller);
                let Some(k) = data.get(key_ptr as usize..key_end) else {
                    store.emit_failed = true;
                    return -1;
                };
                if store.writes.len() >= store.max_writes {
                    store.emit_failed = true;
                    return -3;
                }
                let Some(next_bytes) = store.write_bytes.checked_add(key_len as usize) else {
                    store.emit_failed = true;
                    return -3;
                };
                if next_bytes > store.max_write_bytes {
                    store.emit_failed = true;
                    return -3;
                }
                let Some(write) = P::State::decode_delete(table, k) else {
                    store.emit_failed = true;
                    return -1;
                };
                store.write_bytes = next_bytes;
                store.writes.push(write);
                charge_host_fuel(&mut caller, key_len as usize);
                0
            },
        )
        .map_err(|e| e.to_string())?;

    Ok(linker)
}

fn instantiate_module<P: Program>(
    engine: &Engine,
    linker: &Linker<HostCtx<P>>,
    module: &Module,
    config: WasmConfig,
) -> Result<
    (
        Store<HostCtx<P>>,
        Memory,
        TypedFunc<(u32, u32, u64, u32, u32), i64>,
        u32,
        u64,
    ),
    String,
> {
    let t1 = Instant::now();
    let limits = StoreLimitsBuilder::new()
        .memory_size(config.max_memory_bytes)
        .instances(1)
        .tables(16)
        .memories(1)
        .build();
    let mut store = Store::new(
        engine,
        HostCtx {
            state_ptr: std::ptr::null(),
            writes: Vec::with_capacity(4),
            write_bytes: 0,
            emit_failed: false,
            consume_fuel: config.consume_fuel,
            max_writes: config.max_writes_per_check,
            max_write_bytes: config.max_write_bytes_per_check,
            limits,
            key_buf: Vec::with_capacity(32),
            val_buf: Vec::with_capacity(128),
        },
    );
    store.limiter(|ctx| &mut ctx.limits);
    if config.consume_fuel {
        store
            .set_fuel(config.fuel_per_check.max(10_000))
            .map_err(|e| e.to_string())?;
    }
    let instance = linker
        .instantiate(&mut store, module)
        .map_err(|e| e.to_string())?;
    let memory = instance
        .get_memory(&mut store, "memory")
        .ok_or("wasm module missing `memory` export")?;
    let scratch_fn = instance
        .get_typed_func::<(), u32>(&mut store, "scratch_ptr")
        .map_err(|e| e.to_string())?;
    let scratch_base = scratch_fn.call(&mut store, ()).map_err(|e| e.to_string())?;
    let scratch_end = scratch_base
        .checked_add(REPLY_OFFSET + REPLY_CAP)
        .ok_or("wasm `scratch_ptr` overflows u32")?;
    if (scratch_end as usize) > memory.data_size(&store) {
        return Err(format!(
            "wasm scratch region ({scratch_base}..{scratch_end}) exceeds linear memory ({})",
            memory.data_size(&store)
        ));
    }
    let check_fn = instance
        .get_typed_func::<(u32, u32, u64, u32, u32), i64>(&mut store, "check")
        .map_err(|e| e.to_string())?;
    let instantiate_us = t1.elapsed().as_micros() as u64;

    Ok((store, memory, check_fn, scratch_base, instantiate_us))
}

// ---------------------------------------------------------------------------
// Shadow mode: compare live verdicts against a candidate Wasm rule module
// ---------------------------------------------------------------------------

/// One command whose primary and shadow verdicts differed.
#[derive(Debug)]
pub struct ShadowMismatch<P: Program> {
    pub now_ms: u64,
    pub primary: Verdict<Write<P>, P::Reply>,
    pub shadow: Verdict<Write<P>, P::Reply>,
}

/// Live comparison counters and recent mismatches from a shadow rule module.
pub struct ShadowReport<P: Program> {
    matches: AtomicU64,
    mismatches: AtomicU64,
    max_recorded: usize,
    recent: Mutex<Vec<ShadowMismatch<P>>>,
}

impl<P: Program> ShadowReport<P> {
    pub fn matches(&self) -> u64 {
        self.matches.load(Ordering::Relaxed)
    }

    pub fn mismatches(&self) -> u64 {
        self.mismatches.load(Ordering::Relaxed)
    }

    /// Drains and returns the recorded mismatches since the last call.
    pub fn take_mismatches(&self) -> Vec<ShadowMismatch<P>> {
        let mut guard = self.recent.lock().unwrap();
        std::mem::take(&mut *guard)
    }
}

/// Builds a [`Checker<P>`] that evaluates `primary` (or native `P::check` if
/// `None`) AND `shadow` on every command, records any verdict differences in
/// the returned [`ShadowReport`], and always returns the primary verdict so
/// shadow rules never affect live state.
pub fn shadow_checker<P>(
    mut primary: Option<Checker<P>>,
    mut shadow: WasmRuntime<P>,
    max_recorded: usize,
) -> (Checker<P>, Arc<ShadowReport<P>>)
where
    P: Program,
    Write<P>: PartialEq,
{
    let report = Arc::new(ShadowReport {
        matches: AtomicU64::new(0),
        mismatches: AtomicU64::new(0),
        max_recorded,
        recent: Mutex::new(Vec::new()),
    });
    let rep = report.clone();
    let checker: Checker<P> = Box::new(move |state, command, now_ms| {
        let primary_verdict = match &mut primary {
            Some(f) => f(state, command, now_ms),
            None => P::check(state, command, now_ms),
        };
        let shadow_verdict = shadow.check(state, command, now_ms);
        if primary_verdict == shadow_verdict {
            rep.matches.fetch_add(1, Ordering::Relaxed);
        } else {
            rep.mismatches.fetch_add(1, Ordering::Relaxed);
            if rep.max_recorded > 0 {
                let mut recent = rep.recent.lock().unwrap();
                if recent.len() < rep.max_recorded {
                    recent.push(ShadowMismatch {
                        now_ms,
                        primary: primary_verdict.clone(),
                        shadow: shadow_verdict,
                    });
                }
            }
        }
        primary_verdict
    });
    (checker, report)
}

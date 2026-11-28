//! Schema-driven dynamic `Engine` backed by `dimedb.toml` and WebAssembly rules.
//!
//! Allows a host such as Unsworn to embed dimeDB as a sealed router—without
//! compiling custom Rust row/command types—translating JSON ↔ dimeDB wire
//! bytes dynamically from `dimedb.toml` while running `check` in-process in
//! [`crate::WasmRuntime`].

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use dimedb::log::OpenError;
use dimedb::table::{Chunk, Tables};
use dimedb::wire::{Decode, Encode, Reader, put_u32, put_u64};
use dimedb::{Engine, Lookup, LookupError, Options, Outcome, Program, Stopped, Verdict};
use serde_json::{Map, Value as JsonValue, json};

pub use dimedb_schema::{
    AppConfig as AppMeta, FieldDef as FieldSchema, IndexDef as IndexSchema,
    IndexDef as ResolvedIndex, Schema as DynamicSchema, SchemaError, TableDef as TableSchema,
    TagLock, VariantDef as VariantSchema,
};

use crate::{CompiledRules, SwapStats, WasmConfig};

// ---------------------------------------------------------------------------
// Dynamic `Tables` + `Program` storing raw wire-encoded keys and values
// ---------------------------------------------------------------------------

/// A single row write to a dynamic table (tag + encoded key + optional value).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DynamicWrite {
    Put {
        table: u8,
        key: Vec<u8>,
        val: Vec<u8>,
    },
    Delete {
        table: u8,
        key: Vec<u8>,
    },
}

impl Encode for DynamicWrite {
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            DynamicWrite::Put { table, key, val } => {
                out.push(1);
                out.push(*table);
                key.encode(out);
                val.encode(out);
            }
            DynamicWrite::Delete { table, key } => {
                out.push(2);
                out.push(*table);
                key.encode(out);
            }
        }
    }
}

impl Decode for DynamicWrite {
    fn decode(input: &mut Reader<'_>) -> Option<Self> {
        match input.u8()? {
            1 => Some(DynamicWrite::Put {
                table: input.u8()?,
                key: Vec::<u8>::decode(input)?,
                val: Vec::<u8>::decode(input)?,
            }),
            2 => Some(DynamicWrite::Delete {
                table: input.u8()?,
                key: Vec::<u8>::decode(input)?,
            }),
            _ => None,
        }
    }
}

/// Dynamic table state: `table_tag -> (encoded_key -> encoded_val)`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DynamicState {
    tables: BTreeMap<u8, BTreeMap<Vec<u8>, Vec<u8>>>,
}

impl DynamicState {
    pub fn get(&self, table: u8, key: &[u8]) -> Option<&[u8]> {
        self.tables
            .get(&table)
            .and_then(|t| t.get(key))
            .map(Vec::as_slice)
    }
}

impl Encode for DynamicState {
    fn encode(&self, out: &mut Vec<u8>) {
        (self.tables.len() as u8).encode(out);
        for (&tag, rows) in &self.tables {
            tag.encode(out);
            (rows.len() as u64).encode(out);
            for (k, v) in rows {
                k.encode(out);
                v.encode(out);
            }
        }
    }
}

impl Decode for DynamicState {
    fn decode(input: &mut Reader<'_>) -> Option<Self> {
        let count = input.u8()?;
        let mut tables = BTreeMap::new();
        for _ in 0..count {
            let tag = input.u8()?;
            let rows_len = usize::try_from(input.u64()?).ok()?;
            let mut rows = BTreeMap::new();
            for _ in 0..rows_len {
                let k = Vec::<u8>::decode(input)?;
                let v = Vec::<u8>::decode(input)?;
                rows.insert(k, v);
            }
            tables.insert(tag, rows);
        }
        Some(DynamicState { tables })
    }
}

const DYNAMIC_TAGS: &[u8] = &[
    1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26,
    27, 28, 29, 30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45, 46, 47, 48, 49, 50,
    51, 52, 53, 54, 55, 56, 57, 58, 59, 60, 61, 62, 63, 64, 65, 66, 67, 68, 69, 70, 71, 72, 73, 74,
    75, 76, 77, 78, 79, 80, 81, 82, 83, 84, 85, 86, 87, 88, 89, 90, 91, 92, 93, 94, 95, 96, 97, 98,
    99, 100, 101, 102, 103, 104, 105, 106, 107, 108, 109, 110, 111, 112, 113, 114, 115, 116, 117,
    118, 119, 120, 121, 122, 123, 124, 125, 126, 127, 128, 129, 130, 131, 132, 133, 134, 135, 136,
    137, 138, 139, 140, 141, 142, 143, 144, 145, 146, 147, 148, 149, 150, 151, 152, 153, 154, 155,
    156, 157, 158, 159, 160, 161, 162, 163, 164, 165, 166, 167, 168, 169, 170, 171, 172, 173, 174,
    175, 176, 177, 178, 179, 180, 181, 182, 183, 184, 185, 186, 187, 188, 189, 190, 191, 192, 193,
    194, 195, 196, 197, 198, 199, 200, 201, 202, 203, 204, 205, 206, 207, 208, 209, 210, 211, 212,
    213, 214, 215, 216, 217, 218, 219, 220, 221, 222, 223, 224, 225, 226, 227, 228, 229, 230, 231,
    232, 233, 234, 235, 236, 237, 238, 239, 240, 241, 242, 243, 244, 245, 246, 247, 248, 249, 250,
    251, 252, 253, 254, 255,
];

impl Tables for DynamicState {
    type Write = DynamicWrite;
    const TAGS: &'static [u8] = DYNAMIC_TAGS;

    fn apply(&mut self, write: &DynamicWrite) {
        match write {
            DynamicWrite::Put { table, key, val } => {
                self.tables
                    .entry(*table)
                    .or_default()
                    .insert(key.clone(), val.clone());
            }
            DynamicWrite::Delete { table, key } => {
                if let Some(t) = self.tables.get_mut(table) {
                    t.remove(key);
                }
            }
        }
    }

    fn order(a: &DynamicWrite, b: &DynamicWrite) -> Ordering {
        fn key_of(w: &DynamicWrite) -> (u8, &[u8]) {
            match w {
                DynamicWrite::Put { table, key, .. } | DynamicWrite::Delete { table, key } => {
                    (*table, key.as_slice())
                }
            }
        }
        key_of(a).cmp(&key_of(b))
    }

    fn rows_in(&self, table: u8) -> usize {
        self.tables.get(&table).map_or(0, BTreeMap::len)
    }

    fn row_delta(&self, write: &DynamicWrite) -> i64 {
        match write {
            DynamicWrite::Put { table, key, .. } => {
                let exists = self
                    .tables
                    .get(table)
                    .is_some_and(|t| t.contains_key(key));
                i64::from(!exists)
            }
            DynamicWrite::Delete { table, key } => {
                let exists = self
                    .tables
                    .get(table)
                    .is_some_and(|t| t.contains_key(key));
                -i64::from(exists)
            }
        }
    }

    fn last_key(&self, table: u8) -> Option<Vec<u8>> {
        self.tables
            .get(&table)
            .and_then(|t| t.last_key_value().map(|(k, _)| k.clone()))
    }

    fn copy_rows(
        &self,
        table: u8,
        after: Option<&[u8]>,
        max: usize,
        out: &mut Vec<u8>,
    ) -> Option<Chunk> {
        let Some(t) = self.tables.get(&table) else {
            return Some(Chunk {
                rows: 0,
                last: None,
                end: true,
            });
        };
        let from = match after {
            Some(k) => std::ops::Bound::Excluded(k.to_vec()),
            None => std::ops::Bound::Unbounded,
        };
        let mut iter = t.range((from, std::ops::Bound::Unbounded));
        let mut rows = 0;
        let mut last = None;
        for (k, v) in iter.by_ref().take(max) {
            k.encode(out);
            v.encode(out);
            rows += 1;
            last = Some(k.clone());
        }
        let end = iter.next().is_none();
        Some(Chunk { rows, last, end })
    }

    fn load_rows(&mut self, table: u8, count: u64, input: &mut Reader<'_>) -> Option<()> {
        let t = self.tables.entry(table).or_default();
        for _ in 0..count {
            let k = Vec::<u8>::decode(input)?;
            let v = Vec::<u8>::decode(input)?;
            t.insert(k, v);
        }
        Some(())
    }

    fn key_cmp(_table: u8, a: &[u8], b: &[u8]) -> Option<Ordering> {
        Some(a.cmp(b))
    }

    fn get_encoded(&self, table: u8, key: &[u8], out: &mut Vec<u8>) -> Option<bool> {
        match self.get(table, key) {
            Some(v) => {
                out.extend_from_slice(v);
                Some(true)
            }
            None => Some(false),
        }
    }

    fn find_encoded(&self, table: u8, _index_key: &[u8], out: &mut Vec<u8>) -> Option<u32> {
        const MAX_FIND_BYTES: usize = 1024 * 1024;
        let Some(t) = self.tables.get(&table) else {
            return Some(0);
        };
        let mut count = 0u32;
        for (k, v) in t {
            let entry_len = 8usize.saturating_add(k.len()).saturating_add(v.len());
            if out.len().saturating_add(entry_len) > MAX_FIND_BYTES {
                return None;
            }
            put_u32(out, k.len() as u32);
            out.extend_from_slice(k);
            put_u32(out, v.len() as u32);
            out.extend_from_slice(v);
            count += 1;
        }
        Some(count)
    }

    fn decode_put(table: u8, key: &[u8], val: &[u8]) -> Option<DynamicWrite> {
        Some(DynamicWrite::Put {
            table,
            key: key.to_vec(),
            val: val.to_vec(),
        })
    }

    fn decode_delete(table: u8, key: &[u8]) -> Option<DynamicWrite> {
        Some(DynamicWrite::Delete {
            table,
            key: key.to_vec(),
        })
    }
}

/// Raw wire-encoded command bytes passed straight to the Wasm guest `check`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DynamicCommand(pub Vec<u8>);

impl Encode for DynamicCommand {
    fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.0);
    }
}

/// Raw wire-encoded reply bytes returned by the Wasm guest `check`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DynamicReply(pub Vec<u8>);

impl Encode for DynamicReply {
    fn encode(&self, out: &mut Vec<u8>) {
        // Length-prefixed when stored in the log/ID files, raw when passed over Wasm ABI.
        // Wait: WasmRuntime decodes P::Reply from reply_slice using `P::Reply::decode`
        // AND `store` encodes/decodes P::Reply in logs & ID files. Using raw remaining
        // bytes for Wasm and length-prefix for store would conflict; instead we use
        // length-prefixed `Vec<u8>` everywhere EXCEPT WasmRuntime decodes via `Decode`!
        // Since Wasm guest writes raw reply bytes (e.g. `[tag, u64...]`), `DynamicReply`
        // encodes as `Vec<u8>` in logs and `DynamicEngine` wraps the Wasm reply bytes.
        self.0.encode(out);
    }
}

impl Decode for DynamicReply {
    fn decode(input: &mut Reader<'_>) -> Option<Self> {
        // If called from log/ID files, it's length-prefixed.
        // Note: WasmRuntime decodes `P::Reply` from the guest's `reply_ptr..reply_len`.
        // To keep both identical, `DynamicProgram` uses `WasmReply`? Even simpler:
        // `DynamicReply` encodes with a u64 length prefix, OR we use a custom `Checker`
        // that wraps `WasmRuntime`? Let's make `DynamicEngine` wrap `WasmRuntime` cleanly
        // so the guest still writes plain raw reply bytes (identical to `guest-rules`!)!
        Vec::<u8>::decode(input).map(DynamicReply)
    }
}

pub struct DynamicProgram;

impl Program for DynamicProgram {
    type State = DynamicState;
    type Command = DynamicCommand;
    type Reply = DynamicReply;
    const VERSION: u32 = 1;

    fn check(
        _state: &DynamicState,
        _command: &DynamicCommand,
        _now_ms: u64,
    ) -> Verdict<DynamicWrite, DynamicReply> {
        // Always overridden by `WasmRuntime` via `Engine::set_checker`.
        Verdict::Reject(DynamicReply(vec![11]))
    }
}

// ---------------------------------------------------------------------------
// JSON <-> dimeDB wire encoding driven by `DynamicSchema`
// ---------------------------------------------------------------------------

pub fn encode_json_value(ty: &str, val: &JsonValue, out: &mut Vec<u8>) -> Result<(), String> {
    let ty = ty.trim();
    match ty {
        "()" => Ok(()),
        "bool" => {
            let b = val.as_bool().ok_or_else(|| format!("expected bool, got {val}"))?;
            b.encode(out);
            Ok(())
        }
        "u8" => {
            let n = as_u64(val)?;
            u8::try_from(n).map_err(|_| "u8 out of range")?.encode(out);
            Ok(())
        }
        "u16" => {
            let n = as_u64(val)?;
            u16::try_from(n).map_err(|_| "u16 out of range")?.encode(out);
            Ok(())
        }
        "u32" => {
            let n = as_u64(val)?;
            u32::try_from(n).map_err(|_| "u32 out of range")?.encode(out);
            Ok(())
        }
        "u64" => {
            put_u64(out, as_u64(val)?);
            Ok(())
        }
        "u128" => {
            let n = as_u128(val)?;
            n.encode(out);
            Ok(())
        }
        "i8" => {
            let n = as_i64(val)?;
            i8::try_from(n).map_err(|_| "i8 out of range")?.encode(out);
            Ok(())
        }
        "i16" => {
            let n = as_i64(val)?;
            i16::try_from(n).map_err(|_| "i16 out of range")?.encode(out);
            Ok(())
        }
        "i32" => {
            let n = as_i64(val)?;
            i32::try_from(n).map_err(|_| "i32 out of range")?.encode(out);
            Ok(())
        }
        "i64" => {
            as_i64(val)?.encode(out);
            Ok(())
        }
        "i128" => {
            let n = as_i128(val)?;
            n.encode(out);
            Ok(())
        }
        "String" => {
            let s = val.as_str().ok_or_else(|| format!("expected string, got {val}"))?;
            s.encode(out);
            Ok(())
        }
        _ if ty.starts_with("Option<") && ty.ends_with('>') => {
            let inner = &ty[7..ty.len() - 1];
            if val.is_null() {
                out.push(0);
                Ok(())
            } else {
                out.push(1);
                encode_json_value(inner, val, out)
            }
        }
        _ if ty.starts_with("Vec<") && ty.ends_with('>') => {
            let inner = &ty[4..ty.len() - 1];
            let arr = val.as_array().ok_or_else(|| format!("expected array, got {val}"))?;
            put_u64(out, arr.len() as u64);
            for item in arr {
                encode_json_value(inner, item, out)?;
            }
            Ok(())
        }
        other => Err(format!("unsupported wire type `{other}`")),
    }
}

pub fn decode_json_value(ty: &str, r: &mut Reader<'_>) -> Option<JsonValue> {
    let ty = ty.trim();
    match ty {
        "()" => Some(JsonValue::Null),
        "bool" => bool::decode(r).map(JsonValue::Bool),
        "u8" => u8::decode(r).map(|v| json!(v)),
        "u16" => u16::decode(r).map(|v| json!(v)),
        "u32" => u32::decode(r).map(|v| json!(v)),
        "u64" => u64::decode(r).map(|v| json!(v)),
        "u128" => u128::decode(r).map(|v| JsonValue::String(v.to_string())),
        "i8" => i8::decode(r).map(|v| json!(v)),
        "i16" => i16::decode(r).map(|v| json!(v)),
        "i32" => i32::decode(r).map(|v| json!(v)),
        "i64" => i64::decode(r).map(|v| json!(v)),
        "i128" => i128::decode(r).map(|v| JsonValue::String(v.to_string())),
        "String" => String::decode(r).map(JsonValue::String),
        _ if ty.starts_with("Option<") && ty.ends_with('>') => {
            let inner = &ty[7..ty.len() - 1];
            match r.u8()? {
                0 => Some(JsonValue::Null),
                1 => decode_json_value(inner, r),
                _ => None,
            }
        }
        _ if ty.starts_with("Vec<") && ty.ends_with('>') => {
            let inner = &ty[4..ty.len() - 1];
            let len = usize::try_from(r.u64()?).ok()?;
            if len > r.remaining() {
                return None;
            }
            let mut items = Vec::with_capacity(len);
            for _ in 0..len {
                items.push(decode_json_value(inner, r)?);
            }
            Some(JsonValue::Array(items))
        }
        _ => None,
    }
}

fn as_u64(v: &JsonValue) -> Result<u64, String> {
    v.as_u64()
        .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
        .ok_or_else(|| format!("expected u64, got {v}"))
}

fn as_u128(v: &JsonValue) -> Result<u128, String> {
    v.as_u64()
        .map(u128::from)
        .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
        .ok_or_else(|| format!("expected u128, got {v}"))
}

fn as_i64(v: &JsonValue) -> Result<i64, String> {
    v.as_i64()
        .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
        .ok_or_else(|| format!("expected i64, got {v}"))
}

fn as_i128(v: &JsonValue) -> Result<i128, String> {
    v.as_i64()
        .map(i128::from)
        .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
        .ok_or_else(|| format!("expected i128, got {v}"))
}

/// Parses a `request_id` from a JSON string (UUID with or without hyphens, or
/// decimal u128) or integer.
pub fn parse_request_id(val: &JsonValue) -> Result<u128, String> {
    if let Some(n) = val.as_u64() {
        return Ok(u128::from(n));
    }
    let s = val
        .as_str()
        .ok_or_else(|| "request_id must be a UUID string or integer".to_string())?;
    let trimmed = s.trim();
    if let Ok(n) = trimmed.parse::<u128>() {
        return Ok(n);
    }
    // Parse standard 36-char or 32-char hex UUID.
    let hex: String = trimmed.chars().filter(|&c| c != '-').collect();
    if hex.len() == 32 {
        return u128::from_str_radix(&hex, 16)
            .map_err(|_| format!("invalid UUID request_id `{s}`"));
    }
    Err(format!("invalid request_id `{s}`"))
}

// ---------------------------------------------------------------------------
// High-level `DynamicEngine` for hosts like Unsworn
// ---------------------------------------------------------------------------

/// High-level schema-driven dimeDB engine with JSON command/reply/read/lookup
/// methods and live Wasm rule hot-swap.
pub struct DynamicEngine {
    engine: Engine<DynamicProgram>,
    schema: Arc<DynamicSchema>,
    wasm_config: WasmConfig,
}

impl DynamicEngine {
    pub fn open(
        dir: &Path,
        schema: DynamicSchema,
        wasm_bytes: &[u8],
        options: Options,
        wasm_config: WasmConfig,
    ) -> Result<Self, String> {
        let engine = Engine::<DynamicProgram>::open(dir, options)
            .map_err(|e: OpenError| e.to_string())?;
        let compiled = CompiledRules::compile(wasm_bytes, wasm_config)?;
        let checker = make_raw_wasm_checker(&compiled)?;
        engine
            .set_checker(Some(checker))
            .map_err(|e: Stopped| e.to_string())?;
        Ok(DynamicEngine {
            engine,
            schema: Arc::new(schema),
            wasm_config,
        })
    }

    pub fn schema(&self) -> &DynamicSchema {
        &self.schema
    }

    /// Hot-swaps the Wasm rule module without restarting or reloading state.
    pub fn hot_swap(&self, wasm_bytes: &[u8]) -> Result<SwapStats, String> {
        let compiled = CompiledRules::compile(wasm_bytes, self.wasm_config)?;
        let compile_us = compiled.compile_us();
        let t0 = std::time::Instant::now();
        let checker = make_raw_wasm_checker(&compiled)?;
        self.engine
            .set_checker(Some(checker))
            .map_err(|e| e.to_string())?;
        let instantiate_us = t0.elapsed().as_micros() as u64;
        Ok(SwapStats {
            compile_us,
            instantiate_us,
        })
    }

    /// Executes a named command from `dimedb.toml` with a JSON arguments object
    /// and returns a JSON response `{ "status": ..., "reply": ... }`.
    pub fn call_json(
        &self,
        command_name: &str,
        request_id: u128,
        args: &JsonValue,
    ) -> Result<JsonValue, String> {
        let cmd_bytes = encode_command(&self.schema, command_name, args)?;
        let outcome = self
            .engine
            .call(request_id, DynamicCommand(cmd_bytes))
            .map_err(|e| e.to_string())?;
        Ok(outcome_to_json(&self.schema, outcome))
    }

    /// Async version of [`DynamicEngine::call_json`].
    pub async fn call_json_async(
        &self,
        command_name: &str,
        request_id: u128,
        args: &JsonValue,
    ) -> Result<JsonValue, String> {
        let cmd_bytes = encode_command(&self.schema, command_name, args)?;
        let outcome = self
            .engine
            .call_async(request_id, DynamicCommand(cmd_bytes))
            .await
            .map_err(|e| e.to_string())?;
        Ok(outcome_to_json(&self.schema, outcome))
    }

    /// Looks up what became of `request_id` (applied / not_applied / forgotten).
    pub async fn lookup_json_async(&self, request_id: u128) -> Result<JsonValue, String> {
        let found = self
            .engine
            .lookup_async(request_id)
            .await
            .map_err(|e: LookupError| e.to_string())?;
        Ok(lookup_to_json(&self.schema, found))
    }

    /// Reads one row by JSON key from `table_name` in the published state.
    pub fn get_json(&self, table_name: &str, key: &JsonValue) -> Result<Option<JsonValue>, String> {
        let table = self
            .schema
            .tables
            .iter()
            .find(|t| t.name.eq_ignore_ascii_case(table_name))
            .ok_or_else(|| format!("unknown table `{table_name}`"))?;
        let mut key_bytes = Vec::new();
        encode_json_value(&table.key, key, &mut key_bytes)?;
        let raw_val = self
            .engine
            .read(|s| s.get(table.tag, &key_bytes).map(|b| b.to_vec()));
        let Some(bytes) = raw_val else {
            return Ok(None);
        };
        Ok(Some(decode_row_json(table, &bytes)?))
    }

    /// Paginated scan over `table_name` in key order from the published state.
    /// Returns `{ "rows": [{ "key": ..., "row": { ... } }, ...], "next_cursor": <key_or_null> }`.
    pub fn list_json(
        &self,
        table_name: &str,
        after_key: Option<&JsonValue>,
        limit: usize,
    ) -> Result<JsonValue, String> {
        const DEFAULT_LIMIT: usize = 50;
        const MAX_LIMIT: usize = 1000;
        let table = self
            .schema
            .tables
            .iter()
            .find(|t| t.name.eq_ignore_ascii_case(table_name))
            .ok_or_else(|| format!("unknown table `{table_name}`"))?;
        let limit = if limit == 0 {
            DEFAULT_LIMIT
        } else {
            limit.min(MAX_LIMIT)
        };
        let after_bytes = match after_key {
            Some(v) if !v.is_null() => {
                let mut buf = Vec::new();
                encode_json_value(&table.key, v, &mut buf)?;
                Some(buf)
            }
            _ => None,
        };
        let raw_entries: Vec<(Vec<u8>, Vec<u8>)> = self.engine.read(|s| {
            let Some(t) = s.tables.get(&table.tag) else {
                return Vec::new();
            };
            let from = match &after_bytes {
                Some(k) => std::ops::Bound::Excluded(k.clone()),
                None => std::ops::Bound::Unbounded,
            };
            t.range((from, std::ops::Bound::Unbounded))
                .take(limit + 1)
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect()
        });

        let has_more = raw_entries.len() > limit;
        let mut rows = Vec::with_capacity(raw_entries.len().min(limit));
        let mut last_key = JsonValue::Null;
        for (k_bytes, v_bytes) in raw_entries.into_iter().take(limit) {
            let mut kr = Reader::new(&k_bytes);
            let key_json = decode_json_value(&table.key, &mut kr)
                .ok_or_else(|| format!("failed to decode key for `{}`", table.name))?;
            let row_json = decode_row_json(table, &v_bytes)?;
            last_key = key_json.clone();
            rows.push(json!({ "key": key_json, "row": row_json }));
        }
        let next_cursor = if has_more { last_key } else { JsonValue::Null };
        Ok(json!({
            "rows": rows,
            "next_cursor": next_cursor,
        }))
    }

    /// Finds rows in `table_name` where indexed field `field_name` equals `value`.
    /// Returns `{ "rows": [{ "key": ..., "row": { ... } }, ...] }`.
    pub fn find_json(
        &self,
        table_name: &str,
        field_name: &str,
        value: &JsonValue,
        limit: usize,
    ) -> Result<JsonValue, String> {
        const DEFAULT_LIMIT: usize = 50;
        const MAX_LIMIT: usize = 1000;
        let table = self
            .schema
            .tables
            .iter()
            .find(|t| t.name.eq_ignore_ascii_case(table_name))
            .ok_or_else(|| format!("unknown table `{table_name}`"))?;
        let idx = table
            .resolved_indexes()
            .into_iter()
            .find(|i| i.field.eq_ignore_ascii_case(field_name))
            .ok_or_else(|| {
                format!(
                    "table `{}` has no declared index on field `{field_name}`",
                    table.name
                )
            })?;
        let field_pos = table
            .fields
            .iter()
            .position(|f| f.name == idx.field)
            .ok_or_else(|| {
                format!(
                    "table `{}` index references unknown field `{}`",
                    table.name, idx.field
                )
            })?;
        let limit = if limit == 0 {
            DEFAULT_LIMIT
        } else {
            limit.min(MAX_LIMIT)
        };
        let mut target_bytes = Vec::new();
        encode_json_value(&idx.ty, value, &mut target_bytes)?;

        let field_types: Vec<&str> = table.fields.iter().map(|f| f.ty.as_str()).collect();
        let raw_matches: Vec<(Vec<u8>, Vec<u8>)> = self.engine.read(|s| {
            let Some(t) = s.tables.get(&table.tag) else {
                return Vec::new();
            };
            let mut out = Vec::new();
            for (k, v) in t {
                if row_field_matches(v, &field_types, field_pos, &target_bytes) {
                    out.push((k.clone(), v.clone()));
                    if out.len() >= limit {
                        break;
                    }
                }
            }
            out
        });

        let mut rows = Vec::with_capacity(raw_matches.len());
        for (k_bytes, v_bytes) in raw_matches {
            let mut kr = Reader::new(&k_bytes);
            let key_json = decode_json_value(&table.key, &mut kr)
                .ok_or_else(|| format!("failed to decode key for `{}`", table.name))?;
            let row_json = decode_row_json(table, &v_bytes)?;
            rows.push(json!({ "key": key_json, "row": row_json }));
        }
        Ok(json!({ "rows": rows }))
    }
}

fn decode_row_json(table: &TableSchema, bytes: &[u8]) -> Result<JsonValue, String> {
    let mut r = Reader::new(bytes);
    let mut obj = Map::new();
    for f in &table.fields {
        let v = decode_json_value(&f.ty, &mut r)
            .ok_or_else(|| format!("failed to decode field `{}.{}`", table.name, f.name))?;
        obj.insert(f.name.clone(), v);
    }
    Ok(JsonValue::Object(obj))
}

fn skip_wire_value(ty: &str, r: &mut Reader<'_>) -> Option<()> {
    let ty = ty.trim();
    match ty {
        "()" => Some(()),
        "bool" | "u8" | "i8" => r.u8().map(|_| ()),
        "u16" | "i16" => r.take(2).map(|_| ()),
        "u32" | "i32" => r.take(4).map(|_| ()),
        "u64" | "i64" => r.take(8).map(|_| ()),
        "u128" | "i128" => r.take(16).map(|_| ()),
        "String" => {
            let len = usize::try_from(r.u64()?).ok()?;
            r.take(len).map(|_| ())
        }
        _ if ty.starts_with("Option<") && ty.ends_with('>') => {
            let inner = &ty[7..ty.len() - 1];
            match r.u8()? {
                0 => Some(()),
                1 => skip_wire_value(inner, r),
                _ => None,
            }
        }
        _ if ty.starts_with("Vec<") && ty.ends_with('>') => {
            let inner = &ty[4..ty.len() - 1];
            let len = usize::try_from(r.u64()?).ok()?;
            if len > r.remaining() {
                return None;
            }
            for _ in 0..len {
                skip_wire_value(inner, r)?;
            }
            Some(())
        }
        _ => None,
    }
}

fn row_field_matches(
    row_bytes: &[u8],
    field_types: &[&str],
    target_pos: usize,
    target_bytes: &[u8],
) -> bool {
    let mut r = Reader::new(row_bytes);
    for (i, ty) in field_types.iter().enumerate() {
        if i == target_pos {
            let start = row_bytes.len() - r.remaining();
            if skip_wire_value(ty, &mut r).is_none() {
                return false;
            }
            let end = row_bytes.len() - r.remaining();
            return &row_bytes[start..end] == target_bytes;
        }
        if skip_wire_value(ty, &mut r).is_none() {
            return false;
        }
    }
    false
}

/// Wraps `WasmRuntime<DynamicProgram>` so guests write plain raw reply bytes
/// (matching `guest-rules`), while `DynamicReply` stores them length-prefixed
/// in the WAL/ID files.
fn make_raw_wasm_checker(compiled: &CompiledRules) -> Result<dimedb::Checker<DynamicProgram>, String> {
    let linker = crate::build_linker::<DynamicProgram>(&compiled.engine)?;
    let (mut store, memory, check_fn, scratch_base, _) =
        crate::instantiate_module::<DynamicProgram>(&compiled.engine, &linker, &compiled.module, compiled.config)?;
    let config = compiled.config;
    let mut reply_buf = vec![0u8; 256];

    Ok(Box::new(move |state, command, now_ms| {
        if command.0.len() > crate::REPLY_OFFSET as usize {
            return Verdict::Reject(DynamicReply(vec![11]));
        }
        let Some(cmd_ptr) = scratch_base.checked_add(crate::CMD_OFFSET) else {
            return Verdict::Reject(DynamicReply(vec![11]));
        };
        let Some(reply_ptr) = scratch_base.checked_add(crate::REPLY_OFFSET) else {
            return Verdict::Reject(DynamicReply(vec![11]));
        };
        if memory.write(&mut store, cmd_ptr as usize, &command.0).is_err() {
            return Verdict::Reject(DynamicReply(vec![11]));
        }
        if config.consume_fuel {
            let _ = store.set_fuel(config.fuel_per_check);
        }
        let (res, writes) = {
            let mut guard = crate::StateGuard::enter(&mut store, state);
            let res = check_fn.call(
                &mut *guard.store,
                (
                    cmd_ptr,
                    command.0.len() as u32,
                    now_ms,
                    reply_ptr,
                    crate::REPLY_CAP,
                ),
            );
            let writes = guard.take_writes();
            (res, writes)
        };
        let Ok(code) = res else {
            return Verdict::Reject(DynamicReply(vec![11]));
        };
        let (accepted, reply_len) = if code >= 0 {
            (true, code as usize)
        } else {
            (false, (-(code + 1)) as usize)
        };
        if reply_len > crate::REPLY_CAP as usize {
            return Verdict::Reject(DynamicReply(vec![11]));
        }
        if reply_buf.len() < reply_len {
            reply_buf.resize(reply_len, 0);
        }
        let slice = &mut reply_buf[..reply_len];
        if memory.read(&store, reply_ptr as usize, slice).is_err() {
            return Verdict::Reject(DynamicReply(vec![11]));
        }
        let reply = DynamicReply(slice.to_vec());
        if accepted {
            Verdict::Accept(writes, reply)
        } else {
            Verdict::Reject(reply)
        }
    }))
}

fn encode_command(
    schema: &DynamicSchema,
    command_name: &str,
    args: &JsonValue,
) -> Result<Vec<u8>, String> {
    let cmd = schema
        .commands
        .iter()
        .find(|c| c.name.eq_ignore_ascii_case(command_name))
        .ok_or_else(|| format!("unknown command `{command_name}`"))?;
    let mut out = Vec::with_capacity(64);
    out.push(cmd.tag);
    for f in &cmd.fields {
        let val = args
            .get(&f.name)
            .ok_or_else(|| format!("missing required field `{}` for command `{}`", f.name, cmd.name))?;
        encode_json_value(&f.ty, val, &mut out)?;
    }
    Ok(out)
}

fn decode_reply_json(schema: &DynamicSchema, raw: &[u8]) -> JsonValue {
    let mut r = Reader::new(raw);
    let Some(tag) = r.u8() else {
        return json!({ "kind": "Unknown" });
    };
    let Some(rep) = schema.replies.iter().find(|v| v.tag == tag) else {
        return json!({ "kind": format!("Tag({tag})") });
    };
    let mut obj = Map::new();
    obj.insert("kind".into(), JsonValue::String(rep.name.clone()));
    for f in &rep.fields {
        if let Some(v) = decode_json_value(&f.ty, &mut r) {
            obj.insert(f.name.clone(), v);
        }
    }
    JsonValue::Object(obj)
}

fn outcome_to_json(schema: &DynamicSchema, outcome: Outcome<DynamicReply>) -> JsonValue {
    match outcome {
        Outcome::Done(r) => json!({
            "outcome": "done",
            "reply": decode_reply_json(schema, &r.0),
        }),
        Outcome::Rejected(r) => json!({
            "outcome": "rejected",
            "reply": decode_reply_json(schema, &r.0),
        }),
        Outcome::IdConflict => json!({ "outcome": "id_conflict" }),
        Outcome::KeyExpired => json!({ "outcome": "key_expired" }),
        Outcome::KeyTooNew => json!({ "outcome": "key_too_new" }),
        Outcome::TooLarge => json!({ "outcome": "too_large" }),
        Outcome::TooManyRows => json!({ "outcome": "too_many_rows" }),
        Outcome::TooManyIds => json!({ "outcome": "too_many_ids" }),
        Outcome::DiskFull => json!({ "outcome": "disk_full" }),
        Outcome::Unknown => json!({ "outcome": "unknown" }),
    }
}

fn lookup_to_json(schema: &DynamicSchema, lookup: Lookup<DynamicReply>) -> JsonValue {
    match lookup {
        Lookup::Done(r) => json!({
            "state": "applied",
            "reply": decode_reply_json(schema, &r.0),
        }),
        Lookup::NotYet => json!({
            "state": "not_applied",
            "retryable": true,
        }),
        Lookup::Never => json!({
            "state": "not_applied",
            "retryable": false,
        }),
        Lookup::Forgotten => json!({
            "state": "unknown",
        }),
    }
}

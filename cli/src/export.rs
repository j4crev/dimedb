//! Schema-driven database export to SQLite and JSONL, plus offline JSONL
//! change-feed streaming, without requiring a compiled Rust `Program`.

use std::collections::BTreeMap;
use std::io::{self, BufWriter, Write as _};
use std::path::Path;

use dimedb::disk::ReadOnlyDir;
use dimedb::store;
use dimedb::wire::{Decode, Reader};
use rusqlite::{Connection, params_from_iter};
use serde_json::{Map, Value as JsonValue, json};

use crate::schema::{FieldDef, Schema, TableDef, VariantDef, WireType};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ExportStats {
    pub tables: usize,
    pub rows: usize,
    pub last_seq: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum DynValue {
    Unit,
    Null,
    Bool(bool),
    Signed(i64),
    BigSigned(i128),
    Unsigned(u64),
    BigUnsigned(u128),
    Str(String),
    List(Vec<DynValue>),
}

impl DynValue {
    fn to_json(&self) -> JsonValue {
        match self {
            DynValue::Unit | DynValue::Null => JsonValue::Null,
            DynValue::Bool(b) => JsonValue::Bool(*b),
            DynValue::Signed(v) => json!(v),
            DynValue::Unsigned(v) => json!(v),
            DynValue::BigSigned(v) => JsonValue::String(v.to_string()),
            DynValue::BigUnsigned(v) => JsonValue::String(v.to_string()),
            DynValue::Str(s) => JsonValue::String(s.clone()),
            DynValue::List(items) => {
                JsonValue::Array(items.iter().map(DynValue::to_json).collect())
            }
        }
    }

    fn to_sql(&self) -> rusqlite::types::Value {
        match self {
            DynValue::Unit | DynValue::Null => rusqlite::types::Value::Null,
            DynValue::Bool(b) => rusqlite::types::Value::Integer(i64::from(*b)),
            DynValue::Signed(v) => rusqlite::types::Value::Integer(*v),
            DynValue::Unsigned(v) => match i64::try_from(*v) {
                Ok(i) => rusqlite::types::Value::Integer(i),
                Err(_) => rusqlite::types::Value::Text(v.to_string()),
            },
            DynValue::BigSigned(v) => rusqlite::types::Value::Text(v.to_string()),
            DynValue::BigUnsigned(v) => rusqlite::types::Value::Text(v.to_string()),
            DynValue::Str(s) => rusqlite::types::Value::Text(s.clone()),
            DynValue::List(_) => rusqlite::types::Value::Text(self.to_json().to_string()),
        }
    }
}

fn decode_wire(ty: &WireType, r: &mut Reader<'_>) -> Option<DynValue> {
    match ty {
        WireType::Unit => Some(DynValue::Unit),
        WireType::Bool => bool::decode(r).map(DynValue::Bool),
        WireType::U8 => u8::decode(r).map(|v| DynValue::Unsigned(u64::from(v))),
        WireType::U16 => u16::decode(r).map(|v| DynValue::Unsigned(u64::from(v))),
        WireType::U32 => u32::decode(r).map(|v| DynValue::Unsigned(u64::from(v))),
        WireType::U64 => u64::decode(r).map(DynValue::Unsigned),
        WireType::U128 => u128::decode(r).map(DynValue::BigUnsigned),
        WireType::I8 => i8::decode(r).map(|v| DynValue::Signed(i64::from(v))),
        WireType::I16 => i16::decode(r).map(|v| DynValue::Signed(i64::from(v))),
        WireType::I32 => i32::decode(r).map(|v| DynValue::Signed(i64::from(v))),
        WireType::I64 => i64::decode(r).map(DynValue::Signed),
        WireType::I128 => i128::decode(r).map(DynValue::BigSigned),
        WireType::String => String::decode(r).map(DynValue::Str),
        WireType::Option(inner) => match r.u8()? {
            0 => Some(DynValue::Null),
            1 => decode_wire(inner, r),
            _ => None,
        },
        WireType::Vec(inner) => {
            let count = usize::try_from(r.u64()?).ok()?;
            if matches!(**inner, WireType::Unit) {
                if count > 1_000_000 {
                    return None;
                }
                return Some(DynValue::List(vec![DynValue::Unit; count]));
            }
            if count > r.remaining() {
                return None;
            }
            let mut items = Vec::with_capacity(count);
            for _ in 0..count {
                items.push(decode_wire(inner, r)?);
            }
            Some(DynValue::List(items))
        }
    }
}

struct CompiledTable<'a> {
    def: &'a TableDef,
    key_ty: WireType,
    field_tys: Vec<(&'a str, WireType)>,
}

struct CompiledVariant<'a> {
    def: &'a VariantDef,
    field_tys: Vec<(&'a str, WireType)>,
}

struct CompiledSchema<'a> {
    by_tag: BTreeMap<u8, CompiledTable<'a>>,
    replies_by_tag: BTreeMap<u8, CompiledVariant<'a>>,
}

impl<'a> CompiledSchema<'a> {
    fn compile(schema: &'a Schema) -> Result<Self, String> {
        let mut by_tag = BTreeMap::new();
        for t in &schema.tables {
            let key_ty = WireType::parse(&t.key)?;
            let mut field_tys = Vec::with_capacity(t.fields.len());
            for f in &t.fields {
                field_tys.push((f.name.as_str(), WireType::parse(&f.ty)?));
            }
            by_tag.insert(
                t.tag,
                CompiledTable {
                    def: t,
                    key_ty,
                    field_tys,
                },
            );
        }
        let mut replies_by_tag = BTreeMap::new();
        for v in &schema.replies {
            let mut field_tys = Vec::with_capacity(v.fields.len());
            for f in &v.fields {
                field_tys.push((f.name.as_str(), WireType::parse(&f.ty)?));
            }
            replies_by_tag.insert(v.tag, CompiledVariant { def: v, field_tys });
        }
        Ok(CompiledSchema {
            by_tag,
            replies_by_tag,
        })
    }

    fn decode_row(
        &self,
        t: &CompiledTable<'_>,
        r: &mut Reader<'_>,
    ) -> Option<(DynValue, Vec<DynValue>)> {
        let key = decode_wire(&t.key_ty, r)?;
        let mut vals = Vec::with_capacity(t.field_tys.len());
        for (_, ty) in &t.field_tys {
            vals.push(decode_wire(ty, r)?);
        }
        Some((key, vals))
    }

    fn decode_reply(&self, r: &mut Reader<'_>) -> Option<JsonValue> {
        let tag = r.u8()?;
        let v = self.replies_by_tag.get(&tag)?;
        let mut obj = Map::new();
        obj.insert("kind".into(), JsonValue::String(v.def.name.clone()));
        for (name, ty) in &v.field_tys {
            let val = decode_wire(ty, r)?;
            obj.insert((*name).to_string(), val.to_json());
        }
        Some(JsonValue::Object(obj))
    }
}

/// Reconstructed in-memory snapshot of all tables, ordered by logical key.
struct DecodedSnapshot {
    /// table tag -> (key_val -> field_vals)
    tables: BTreeMap<u8, BTreeMap<DynValue, Vec<DynValue>>>,
    last_seq: u64,
}

fn reconstruct_snapshot(
    schema: &Schema,
    db_dir: &Path,
) -> Result<DecodedSnapshot, Box<dyn std::error::Error>> {
    let compiled = CompiledSchema::compile(schema).map_err(io::Error::other)?;
    let dir = ReadOnlyDir::open(db_dir)?;
    let raw = store::read_raw_database(&dir)?;

    let mut tables: BTreeMap<u8, BTreeMap<DynValue, Vec<DynValue>>> = BTreeMap::new();
    for &tag in compiled.by_tag.keys() {
        tables.insert(tag, BTreeMap::new());
    }

    for sf in &raw.state_files {
        let mut r = Reader::new(&sf.body);
        if sf.whole {
            let count = r.u8().ok_or("truncated whole state")?;
            for _ in 0..count {
                let tag = r.u8().ok_or("truncated table tag")?;
                let t = compiled
                    .by_tag
                    .get(&tag)
                    .ok_or_else(|| format!("unknown table tag {tag} in {}", sf.name))?;
                let rows = r.u64().ok_or("truncated row count")?;
                let map = tables.entry(tag).or_default();
                for _ in 0..rows {
                    let (k, vals) = compiled
                        .decode_row(t, &mut r)
                        .ok_or_else(|| format!("failed to decode row in table `{}`", t.def.name))?;
                    map.insert(k, vals);
                }
            }
        } else {
            while !r.is_empty() {
                let tag = r.u8().ok_or("truncated slice table tag")?;
                let rows = r.u64().ok_or("truncated slice row count")?;
                let len = usize::try_from(r.u64().ok_or("truncated slice chunk len")?)?;
                let chunk_bytes = r.take(len).ok_or("truncated slice chunk body")?;
                let mut cr = Reader::new(chunk_bytes);
                let t = compiled
                    .by_tag
                    .get(&tag)
                    .ok_or_else(|| format!("unknown table tag {tag} in {}", sf.name))?;
                let map = tables.entry(tag).or_default();
                for _ in 0..rows {
                    let (k, vals) = compiled
                        .decode_row(t, &mut cr)
                        .ok_or_else(|| format!("failed to decode slice row in `{}`", t.def.name))?;
                    map.insert(k, vals);
                }
            }
        }
    }

    let mut last_seq = raw.cover_seq;
    for (_gen, _first, frames) in &raw.logs {
        for frame in frames {
            let mut r = Reader::new(&frame.payload);
            for _ in 0..frame.count {
                let seq = r.u64().ok_or("truncated entry seq")?;
                let _now_ms = r.u64().ok_or("truncated entry now_ms")?;
                let _req_id = r.u128().ok_or("truncated entry request_id")?;
                let _cmd_hash = r.u128().ok_or("truncated entry cmd_hash")?;
                if frame.framed {
                    let _changes_bytes = r.u32().ok_or("truncated entry changes_bytes")?;
                    let _reply_bytes = r.u32().ok_or("truncated entry reply_bytes")?;
                }
                let change_count = r.u32().ok_or("truncated change count")?;
                let apply = seq > raw.cover_seq;
                for _ in 0..change_count {
                    let tag = r.u8().ok_or("truncated write table tag")?;
                    let op = r.u8().ok_or("truncated write op")?;
                    let t = compiled
                        .by_tag
                        .get(&tag)
                        .ok_or_else(|| format!("unknown table tag {tag} in log"))?;
                    match op {
                        1 => {
                            let (k, vals) = compiled
                                .decode_row(t, &mut r)
                                .ok_or("failed to decode log Put row")?;
                            if apply {
                                tables.entry(tag).or_default().insert(k, vals);
                            }
                        }
                        2 => {
                            let k = decode_wire(&t.key_ty, &mut r)
                                .ok_or("failed to decode log Delete key")?;
                            if apply {
                                tables.entry(tag).or_default().remove(&k);
                            }
                        }
                        other => return Err(format!("unknown row op {other}").into()),
                    }
                }
                let _reply = compiled
                    .decode_reply(&mut r)
                    .ok_or("failed to decode log entry reply")?;
                last_seq = last_seq.max(seq);
            }
        }
    }

    Ok(DecodedSnapshot { tables, last_seq })
}

/// Exports the committed state of `db_dir` (described by `schema`) to a SQLite
/// database at `sqlite_path`.
pub fn export_to_sqlite(
    schema: &Schema,
    db_dir: &Path,
    sqlite_path: &Path,
) -> Result<ExportStats, Box<dyn std::error::Error>> {
    let snap = reconstruct_snapshot(schema, db_dir)?;
    if sqlite_path.exists() {
        std::fs::remove_file(sqlite_path)?;
    }
    {
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let _ = opts.open(sqlite_path)?;
    }
    let mut conn = Connection::open(sqlite_path)?;
    let tx = conn.transaction()?;

    let quote_ident = |s: &str| format!("\"{}\"", s.replace('"', "\"\""));
    let mut total_rows = 0usize;
    for t in &schema.tables {
        let key_ty = WireType::parse(&t.key).map_err(io::Error::other)?;
        let mut cols = vec![format!("\"_key\" {} PRIMARY KEY", key_ty.sqlite_affinity())];
        for f in &t.fields {
            let fty = WireType::parse(&f.ty).map_err(io::Error::other)?;
            cols.push(format!(
                "{} {}",
                quote_ident(&f.name),
                fty.sqlite_affinity()
            ));
        }
        let ddl = format!(
            "CREATE TABLE {} ({})",
            quote_ident(&t.name),
            cols.join(", ")
        );
        tx.execute(&ddl, [])?;

        let placeholders: Vec<&str> = std::iter::repeat_n("?", 1 + t.fields.len()).collect();
        let insert_sql = format!(
            "INSERT INTO {} VALUES ({})",
            quote_ident(&t.name),
            placeholders.join(", ")
        );
        let mut stmt = tx.prepare(&insert_sql)?;
        if let Some(rows) = snap.tables.get(&t.tag) {
            for (k, vals) in rows {
                let mut params = Vec::with_capacity(1 + vals.len());
                params.push(k.to_sql());
                for v in vals {
                    params.push(v.to_sql());
                }
                stmt.execute(params_from_iter(params))?;
                total_rows += 1;
            }
        }
    }
    tx.commit()?;
    Ok(ExportStats {
        tables: schema.tables.len(),
        rows: total_rows,
        last_seq: snap.last_seq,
    })
}

/// Exports the committed state of `db_dir` (described by `schema`) to NDJSON /
/// JSONL, one JSON object per row: `{"table": "...", "key": ..., "row": {...}}`.
pub fn export_to_jsonl(
    schema: &Schema,
    db_dir: &Path,
    out_path: &Path,
) -> Result<ExportStats, Box<dyn std::error::Error>> {
    let snap = reconstruct_snapshot(schema, db_dir)?;
    let file = {
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create(true).truncate(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        opts.open(out_path)?
    };
    let mut writer = BufWriter::new(file);
    let mut total_rows = 0usize;
    for t in &schema.tables {
        if let Some(rows) = snap.tables.get(&t.tag) {
            for (k, vals) in rows {
                let mut row_obj = Map::new();
                for (f, v) in t.fields.iter().zip(vals.iter()) {
                    row_obj.insert(f.name.clone(), v.to_json());
                }
                let line = json!({
                    "table": t.name,
                    "key": k.to_json(),
                    "row": row_obj,
                });
                serde_json::to_writer(&mut writer, &line)?;
                writer.write_all(b"\n")?;
                total_rows += 1;
            }
        }
    }
    writer.flush()?;
    Ok(ExportStats {
        tables: schema.tables.len(),
        rows: total_rows,
        last_seq: snap.last_seq,
    })
}

/// Streams committed change events with `seq >= from_seq` from `db_dir`'s logs
/// as JSONL to `writer`, returning the number of events written.
pub fn export_feed_jsonl(
    schema: &Schema,
    db_dir: &Path,
    from_seq: u64,
    mut writer: impl io::Write,
) -> Result<usize, Box<dyn std::error::Error>> {
    let compiled = CompiledSchema::compile(schema).map_err(io::Error::other)?;
    let dir = ReadOnlyDir::open(db_dir)?;
    let raw = store::read_raw_database(&dir)?;

    let mut count = 0usize;
    for (_gen, _first, frames) in &raw.logs {
        for frame in frames {
            let mut r = Reader::new(&frame.payload);
            for _ in 0..frame.count {
                let seq = r.u64().ok_or("truncated entry seq")?;
                let now_ms = r.u64().ok_or("truncated entry now_ms")?;
                let req_id = r.u128().ok_or("truncated entry request_id")?;
                let _cmd_hash = r.u128().ok_or("truncated entry cmd_hash")?;
                if frame.framed {
                    let _changes_bytes = r.u32().ok_or("truncated entry changes_bytes")?;
                    let _reply_bytes = r.u32().ok_or("truncated entry reply_bytes")?;
                }
                let change_count = r.u32().ok_or("truncated change count")?;
                let mut changes_json = Vec::with_capacity(change_count as usize);
                for _ in 0..change_count {
                    let tag = r.u8().ok_or("truncated write table tag")?;
                    let op = r.u8().ok_or("truncated write op")?;
                    let t = compiled
                        .by_tag
                        .get(&tag)
                        .ok_or_else(|| format!("unknown table tag {tag}"))?;
                    match op {
                        1 => {
                            let (k, vals) = compiled
                                .decode_row(t, &mut r)
                                .ok_or("failed to decode Put")?;
                            let mut row_obj = Map::new();
                            for (f, v) in t.def.fields.iter().zip(vals.iter()) {
                                row_obj.insert(f.name.clone(), v.to_json());
                            }
                            changes_json.push(json!({
                                "op": "put",
                                "table": t.def.name,
                                "key": k.to_json(),
                                "row": row_obj,
                            }));
                        }
                        2 => {
                            let k = decode_wire(&t.key_ty, &mut r)
                                .ok_or("failed to decode Delete key")?;
                            changes_json.push(json!({
                                "op": "delete",
                                "table": t.def.name,
                                "key": k.to_json(),
                            }));
                        }
                        other => return Err(format!("unknown row op {other}").into()),
                    }
                }
                let reply = compiled
                    .decode_reply(&mut r)
                    .ok_or("failed to decode reply")?;
                if seq >= from_seq {
                    let ev = json!({
                        "seq": seq,
                        "now_ms": now_ms,
                        "request_id": req_id.to_string(),
                        "changes": changes_json,
                        "reply": reply,
                    });
                    serde_json::to_writer(&mut writer, &ev)?;
                    writer.write_all(b"\n")?;
                    count += 1;
                }
            }
        }
    }
    writer.flush()?;
    Ok(count)
}

#[allow(dead_code)]
fn _field_ref(_: &FieldDef) {}

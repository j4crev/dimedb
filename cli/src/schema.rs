//! Declarative `dimedb.toml` schema definition and validation.

use std::collections::BTreeSet;
use std::fmt;

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Schema {
    pub app: AppConfig,
    #[serde(default)]
    pub limits: LimitsConfig,
    #[serde(default)]
    pub tables: Vec<TableDef>,
    #[serde(default)]
    pub invariants: Vec<InvariantDef>,
    #[serde(default)]
    pub commands: Vec<VariantDef>,
    #[serde(default)]
    pub replies: Vec<VariantDef>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppConfig {
    pub name: String,
    pub version: u32,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LimitsConfig {
    pub max_batch_ops: Option<usize>,
    pub max_waiters: Option<usize>,
    pub retry_window_ms: Option<u64>,
    pub lookup_window_ms: Option<u64>,
    pub key_skew_ms: Option<u64>,
    pub max_rows: Option<u64>,
    pub max_request_ids: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableDef {
    pub name: String,
    pub tag: u8,
    pub key: String,
    #[serde(default)]
    pub fields: Vec<FieldDef>,
    pub index: Option<IndexDef>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FieldDef {
    pub name: String,
    #[serde(rename = "type")]
    pub ty: String,
    pub default: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexDef {
    pub name: String,
    pub field: String,
    #[serde(rename = "type")]
    pub ty: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VariantDef {
    pub name: String,
    pub tag: u8,
    #[serde(default)]
    pub fields: Vec<FieldDef>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum InvariantDef {
    NonNegative {
        table: String,
        field: String,
    },
    Bounded {
        table: String,
        field: String,
        min: i64,
        max: i64,
    },
    Unique {
        table: String,
        field: String,
    },
    Quota {
        table: String,
        group_field: String,
        max: usize,
        active_until_field: Option<String>,
    },
    Hold {
        table: String,
        holder_field: String,
        until_field: String,
        confirmed_field: String,
    },
}

/// Supported primitive and container wire types in `dimedb.toml`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WireType {
    Unit,
    Bool,
    U8,
    U16,
    U32,
    U64,
    U128,
    I8,
    I16,
    I32,
    I64,
    I128,
    String,
    Option(Box<WireType>),
    Vec(Box<WireType>),
}

impl WireType {
    pub fn parse(s: &str) -> Result<Self, String> {
        let s = s.trim();
        match s {
            "()" => Ok(WireType::Unit),
            "bool" => Ok(WireType::Bool),
            "u8" => Ok(WireType::U8),
            "u16" => Ok(WireType::U16),
            "u32" => Ok(WireType::U32),
            "u64" => Ok(WireType::U64),
            "u128" => Ok(WireType::U128),
            "i8" => Ok(WireType::I8),
            "i16" => Ok(WireType::I16),
            "i32" => Ok(WireType::I32),
            "i64" => Ok(WireType::I64),
            "i128" => Ok(WireType::I128),
            "String" => Ok(WireType::String),
            _ => {
                if let Some(inner) = s.strip_prefix("Option<").and_then(|r| r.strip_suffix('>')) {
                    Ok(WireType::Option(Box::new(WireType::parse(inner)?)))
                } else if let Some(inner) = s.strip_prefix("Vec<").and_then(|r| r.strip_suffix('>'))
                {
                    Ok(WireType::Vec(Box::new(WireType::parse(inner)?)))
                } else {
                    Err(format!("unsupported wire type `{s}`"))
                }
            }
        }
    }

    pub fn is_integer(&self) -> bool {
        matches!(
            self,
            WireType::U8
                | WireType::U16
                | WireType::U32
                | WireType::U64
                | WireType::U128
                | WireType::I8
                | WireType::I16
                | WireType::I32
                | WireType::I64
                | WireType::I128
        )
    }

    pub fn sqlite_affinity(&self) -> &'static str {
        match self {
            WireType::Bool
            | WireType::U8
            | WireType::U16
            | WireType::U32
            | WireType::U64
            | WireType::I8
            | WireType::I16
            | WireType::I32
            | WireType::I64 => "INTEGER",
            WireType::U128 | WireType::I128 | WireType::String | WireType::Unit => "TEXT",
            WireType::Option(inner) => inner.sqlite_affinity(),
            WireType::Vec(_) => "TEXT",
        }
    }

    pub fn ts_type(&self) -> String {
        match self {
            WireType::Unit => "null".into(),
            WireType::Bool => "boolean".into(),
            WireType::U8
            | WireType::U16
            | WireType::U32
            | WireType::I8
            | WireType::I16
            | WireType::I32 => "number".into(),
            WireType::U64 | WireType::U128 | WireType::I64 | WireType::I128 => "bigint".into(),
            WireType::String => "string".into(),
            WireType::Option(inner) => format!("{} | null", inner.ts_type()),
            WireType::Vec(inner) => format!("Array<{}>", inner.ts_type()),
        }
    }
}

#[derive(Debug)]
pub struct SchemaError(pub String);

impl fmt::Display for SchemaError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for SchemaError {}

impl Schema {
    pub fn from_toml(src: &str) -> Result<Self, SchemaError> {
        let schema: Schema = toml::from_str(src).map_err(|e| SchemaError(e.to_string()))?;
        schema.validate()?;
        Ok(schema)
    }

    pub fn to_toml(&self) -> Result<String, SchemaError> {
        toml::to_string_pretty(self).map_err(|e| SchemaError(e.to_string()))
    }

    pub fn validate(&self) -> Result<(), SchemaError> {
        if self.app.name.trim().is_empty() {
            return Err(SchemaError("app.name must not be empty".into()));
        }
        if self.app.version == 0 {
            return Err(SchemaError("app.version must be >= 1".into()));
        }

        let mut table_names = BTreeSet::new();
        let mut table_tags = BTreeSet::new();
        for t in &self.tables {
            if !table_names.insert(&t.name) {
                return Err(SchemaError(format!("duplicate table name `{}`", t.name)));
            }
            if !table_tags.insert(t.tag) {
                return Err(SchemaError(format!("duplicate table tag {}", t.tag)));
            }
            WireType::parse(&t.key)
                .map_err(|e| SchemaError(format!("table `{}` key: {e}", t.name)))?;
            let mut field_names = BTreeSet::new();
            for f in &t.fields {
                if !field_names.insert(&f.name) {
                    return Err(SchemaError(format!(
                        "table `{}` has duplicate field `{}`",
                        t.name, f.name
                    )));
                }
                WireType::parse(&f.ty).map_err(|e| {
                    SchemaError(format!("table `{}` field `{}`: {e}", t.name, f.name))
                })?;
            }
            if let Some(idx) = &t.index {
                if !field_names.contains(&idx.field) {
                    return Err(SchemaError(format!(
                        "table `{}` index `{}` references unknown field `{}`",
                        t.name, idx.name, idx.field
                    )));
                }
                WireType::parse(&idx.ty).map_err(|e| {
                    SchemaError(format!("table `{}` index `{}`: {e}", t.name, idx.name))
                })?;
            }
        }

        for inv in &self.invariants {
            match inv {
                InvariantDef::NonNegative { table, field } => {
                    let t = self.find_table(table)?;
                    let f = find_field(t, field)?;
                    if !WireType::parse(&f.ty).unwrap().is_integer() {
                        return Err(SchemaError(format!(
                            "non_negative invariant on `{table}.{field}` requires an integer field"
                        )));
                    }
                }
                InvariantDef::Bounded {
                    table,
                    field,
                    min,
                    max,
                } => {
                    if min > max {
                        return Err(SchemaError(format!(
                            "bounded invariant on `{table}.{field}` has min ({min}) > max ({max})"
                        )));
                    }
                    let t = self.find_table(table)?;
                    let f = find_field(t, field)?;
                    if !WireType::parse(&f.ty).unwrap().is_integer() {
                        return Err(SchemaError(format!(
                            "bounded invariant on `{table}.{field}` requires an integer field"
                        )));
                    }
                }
                InvariantDef::Unique { table, field } => {
                    let t = self.find_table(table)?;
                    find_field(t, field)?;
                }
                InvariantDef::Quota {
                    table,
                    group_field,
                    active_until_field,
                    ..
                } => {
                    let t = self.find_table(table)?;
                    find_field(t, group_field)?;
                    if let Some(until) = active_until_field {
                        find_field(t, until)?;
                    }
                }
                InvariantDef::Hold {
                    table,
                    holder_field,
                    until_field,
                    confirmed_field,
                } => {
                    let t = self.find_table(table)?;
                    find_field(t, holder_field)?;
                    find_field(t, until_field)?;
                    find_field(t, confirmed_field)?;
                }
            }
        }

        validate_variants("command", &self.commands)?;
        validate_variants("reply", &self.replies)?;
        Ok(())
    }

    pub fn find_table(&self, name: &str) -> Result<&TableDef, SchemaError> {
        self.tables
            .iter()
            .find(|t| t.name == name)
            .ok_or_else(|| SchemaError(format!("unknown table `{name}`")))
    }

    /// Deterministic 64-bit fingerprint of the schema's wire-relevant definitions.
    pub fn fingerprint(&self) -> u64 {
        let mut h = dimedb::wire::layout_hash_init("dimedb-schema-v1");
        h = dimedb::wire::layout_hash_u64(h, u64::from(self.app.version));
        let mut tables: Vec<&TableDef> = self.tables.iter().collect();
        tables.sort_by_key(|t| t.tag);
        for t in tables {
            h = dimedb::wire::layout_hash_u64(h, u64::from(t.tag));
            h = dimedb::wire::layout_hash_bytes(h, t.name.as_bytes());
            h = dimedb::wire::layout_hash_bytes(h, t.key.as_bytes());
            for f in &t.fields {
                h = dimedb::wire::layout_hash_bytes(h, f.name.as_bytes());
                h = dimedb::wire::layout_hash_bytes(h, f.ty.as_bytes());
            }
        }
        let mut replies: Vec<&VariantDef> = self.replies.iter().collect();
        replies.sort_by_key(|v| v.tag);
        for v in replies {
            h = dimedb::wire::layout_hash_u64(h, u64::from(v.tag));
            h = dimedb::wire::layout_hash_bytes(h, v.name.as_bytes());
            for f in &v.fields {
                h = dimedb::wire::layout_hash_bytes(h, f.name.as_bytes());
                h = dimedb::wire::layout_hash_bytes(h, f.ty.as_bytes());
            }
        }
        h
    }
}

fn find_field<'a>(t: &'a TableDef, name: &str) -> Result<&'a FieldDef, SchemaError> {
    t.fields
        .iter()
        .find(|f| f.name == name)
        .ok_or_else(|| SchemaError(format!("table `{}` has no field `{name}`", t.name)))
}

fn validate_variants(kind: &str, variants: &[VariantDef]) -> Result<(), SchemaError> {
    let mut names = BTreeSet::new();
    let mut tags = BTreeSet::new();
    for v in variants {
        if !names.insert(&v.name) {
            return Err(SchemaError(format!("duplicate {kind} name `{}`", v.name)));
        }
        if !tags.insert(v.tag) {
            return Err(SchemaError(format!("duplicate {kind} tag {}", v.tag)));
        }
        let mut fields = BTreeSet::new();
        for f in &v.fields {
            if !fields.insert(&f.name) {
                return Err(SchemaError(format!(
                    "{kind} `{}` has duplicate field `{}`",
                    v.name, f.name
                )));
            }
            WireType::parse(&f.ty).map_err(|e| {
                SchemaError(format!("{kind} `{}` field `{}`: {e}", v.name, f.name))
            })?;
        }
    }
    Ok(())
}

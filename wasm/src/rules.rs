//! Declarative transactional rules and built-in presets for `dimedb.toml`.
//!
//! Enables zero-toolchain transactional state machines (no `rustc` or
//! `wasm32-unknown-unknown` required) with optional per-command fallback to
//! a compiled WebAssembly rules module.

use std::collections::BTreeMap;
use std::sync::Arc;

use dimedb::wire::Reader;
use dimedb::{Checker, Verdict};
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

use crate::dynamic::{
    DynamicCommand, DynamicProgram, DynamicReply, DynamicSchema, DynamicState, DynamicWrite,
    FieldSchema, TableSchema, VariantSchema, decode_json_value, encode_json_value,
};

// ---------------------------------------------------------------------------
// TOML schema types for declarative rules
// ---------------------------------------------------------------------------

/// Declarative rule attached to a `[[commands]]` entry in `dimedb.toml`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize, Serialize)]
pub struct CommandRule {
    /// Named bindings loaded from state before evaluating `require` / writes.
    #[serde(default)]
    pub load: BTreeMap<String, LoadSpec>,
    /// Ordered boolean guards. The first failing guard rejects with its reply.
    #[serde(default)]
    pub require: Vec<RequireSpec>,
    /// Row puts emitted when all guards pass.
    #[serde(default)]
    pub put: Vec<PutSpec>,
    /// Row deletes emitted when all guards pass.
    #[serde(default)]
    pub delete: Vec<DeleteSpec>,
    /// Reply returned on `Verdict::Accept`.
    pub reply: ReplySpec,
}

/// One state lookup bound to a variable in `[commands.rule].load`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize, Serialize)]
pub struct LoadSpec {
    /// Point lookup: table name.
    #[serde(default)]
    pub get: Option<String>,
    /// Point lookup: key expression.
    #[serde(default)]
    pub key: Option<String>,
    /// If `get` misses, immediately reject with this reply variant.
    #[serde(default)]
    pub or_reject: Option<String>,
    /// Count matching rows in a table.
    #[serde(default)]
    pub count: Option<String>,
    /// Optional field/index name to match for `count`.
    #[serde(default)]
    pub index: Option<String>,
    /// Expected value expression for `index` in `count`.
    #[serde(default)]
    pub value: Option<String>,
    /// Optional filter expression evaluated with `row.<field>` for `count`.
    #[serde(default, rename = "where")]
    pub filter: Option<String>,
}

/// One guard condition in `[commands.rule].require`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct RequireSpec {
    pub check: String,
    pub reject: String,
    #[serde(default)]
    pub with: BTreeMap<String, String>,
}

/// One row put in `[commands.rule].put`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct PutSpec {
    pub table: String,
    pub key: String,
    #[serde(default)]
    pub set: BTreeMap<String, String>,
}

/// One row delete in `[commands.rule].delete`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct DeleteSpec {
    pub table: String,
    pub key: String,
}

/// Reply specification in `[commands.rule].reply`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize, Serialize)]
pub struct ReplySpec {
    pub kind: String,
    #[serde(flatten)]
    pub fields: BTreeMap<String, String>,
}

// ---------------------------------------------------------------------------
// Built-in presets (`ledger`, `holds`)
// ---------------------------------------------------------------------------

/// Raw schema items produced by a built-in preset before tag resolution.
pub struct PresetBundle {
    pub tables: Vec<(String, String, Vec<FieldSchema>, Vec<String>)>,
    pub commands: Vec<(String, Vec<FieldSchema>, CommandRule)>,
    pub replies: Vec<(String, Vec<FieldSchema>)>,
}

fn field(name: &str, ty: &str) -> FieldSchema {
    FieldSchema {
        name: name.into(),
        ty: ty.into(),
        default: None,
    }
}

fn kv(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect()
}

/// Returns the tables, commands (with declarative rules), and replies for a
/// built-in preset name (`"ledger"` or `"holds"`).
pub fn preset_bundle(name: &str) -> Result<PresetBundle, String> {
    match name {
        "ledger" => Ok(PresetBundle {
            tables: vec![(
                "accounts".into(),
                "u64".into(),
                vec![
                    field("balance", "u64"),
                    field("credited", "u64"),
                    field("debited", "u64"),
                ],
                vec![],
            )],
            commands: vec![
                (
                    "CreateAccount".into(),
                    vec![field("account", "u64"), field("balance", "u64")],
                    CommandRule {
                        load: BTreeMap::from([(
                            "existing".into(),
                            LoadSpec {
                                get: Some("accounts".into()),
                                key: Some("cmd.account".into()),
                                ..Default::default()
                            },
                        )]),
                        require: vec![RequireSpec {
                            check: "existing == null".into(),
                            reject: "Exists".into(),
                            with: BTreeMap::new(),
                        }],
                        put: vec![PutSpec {
                            table: "accounts".into(),
                            key: "cmd.account".into(),
                            set: kv(&[
                                ("balance", "cmd.balance"),
                                ("credited", "cmd.balance"),
                                ("debited", "0"),
                            ]),
                        }],
                        delete: vec![],
                        reply: ReplySpec {
                            kind: "Ok".into(),
                            fields: BTreeMap::new(),
                        },
                    },
                ),
                (
                    "Deposit".into(),
                    vec![field("account", "u64"), field("amount", "u64")],
                    CommandRule {
                        load: BTreeMap::from([(
                            "old".into(),
                            LoadSpec {
                                get: Some("accounts".into()),
                                key: Some("cmd.account".into()),
                                or_reject: Some("NoSuchAccount".into()),
                                ..Default::default()
                            },
                        )]),
                        require: vec![RequireSpec {
                            check: "cmd.amount > 0".into(),
                            reject: "Invalid".into(),
                            with: BTreeMap::new(),
                        }],
                        put: vec![PutSpec {
                            table: "accounts".into(),
                            key: "cmd.account".into(),
                            set: kv(&[
                                ("balance", "old.balance + cmd.amount"),
                                ("credited", "old.credited + cmd.amount"),
                                ("debited", "old.debited"),
                            ]),
                        }],
                        delete: vec![],
                        reply: ReplySpec {
                            kind: "Balance".into(),
                            fields: kv(&[("balance", "old.balance + cmd.amount")]),
                        },
                    },
                ),
                (
                    "Debit".into(),
                    vec![field("account", "u64"), field("amount", "u64")],
                    CommandRule {
                        load: BTreeMap::from([(
                            "old".into(),
                            LoadSpec {
                                get: Some("accounts".into()),
                                key: Some("cmd.account".into()),
                                or_reject: Some("NoSuchAccount".into()),
                                ..Default::default()
                            },
                        )]),
                        require: vec![
                            RequireSpec {
                                check: "cmd.amount > 0".into(),
                                reject: "Invalid".into(),
                                with: BTreeMap::new(),
                            },
                            RequireSpec {
                                check: "old.balance >= cmd.amount".into(),
                                reject: "Insufficient".into(),
                                with: kv(&[("balance", "old.balance")]),
                            },
                        ],
                        put: vec![PutSpec {
                            table: "accounts".into(),
                            key: "cmd.account".into(),
                            set: kv(&[
                                ("balance", "old.balance - cmd.amount"),
                                ("credited", "old.credited"),
                                ("debited", "old.debited + cmd.amount"),
                            ]),
                        }],
                        delete: vec![],
                        reply: ReplySpec {
                            kind: "Balance".into(),
                            fields: kv(&[("balance", "old.balance - cmd.amount")]),
                        },
                    },
                ),
                (
                    "Transfer".into(),
                    vec![
                        field("from", "u64"),
                        field("to", "u64"),
                        field("amount", "u64"),
                    ],
                    CommandRule {
                        load: BTreeMap::from([
                            (
                                "from_acct".into(),
                                LoadSpec {
                                    get: Some("accounts".into()),
                                    key: Some("cmd.from".into()),
                                    or_reject: Some("NoSuchAccount".into()),
                                    ..Default::default()
                                },
                            ),
                            (
                                "to_acct".into(),
                                LoadSpec {
                                    get: Some("accounts".into()),
                                    key: Some("cmd.to".into()),
                                    or_reject: Some("NoSuchAccount".into()),
                                    ..Default::default()
                                },
                            ),
                        ]),
                        require: vec![
                            RequireSpec {
                                check: "cmd.from != cmd.to && cmd.amount > 0".into(),
                                reject: "Invalid".into(),
                                with: BTreeMap::new(),
                            },
                            RequireSpec {
                                check: "from_acct.balance >= cmd.amount".into(),
                                reject: "Insufficient".into(),
                                with: kv(&[("balance", "from_acct.balance")]),
                            },
                        ],
                        put: vec![
                            PutSpec {
                                table: "accounts".into(),
                                key: "cmd.from".into(),
                                set: kv(&[
                                    ("balance", "from_acct.balance - cmd.amount"),
                                    ("credited", "from_acct.credited"),
                                    ("debited", "from_acct.debited + cmd.amount"),
                                ]),
                            },
                            PutSpec {
                                table: "accounts".into(),
                                key: "cmd.to".into(),
                                set: kv(&[
                                    ("balance", "to_acct.balance + cmd.amount"),
                                    ("credited", "to_acct.credited + cmd.amount"),
                                    ("debited", "to_acct.debited"),
                                ]),
                            },
                        ],
                        delete: vec![],
                        reply: ReplySpec {
                            kind: "Ok".into(),
                            fields: BTreeMap::new(),
                        },
                    },
                ),
            ],
            replies: vec![
                ("Ok".into(), vec![]),
                ("Balance".into(), vec![field("balance", "u64")]),
                ("Exists".into(), vec![]),
                ("NoSuchAccount".into(), vec![]),
                ("Insufficient".into(), vec![field("balance", "u64")]),
                ("Invalid".into(), vec![]),
            ],
        }),
        "holds" => Ok(PresetBundle {
            tables: vec![(
                "holds".into(),
                "u64".into(),
                vec![
                    field("owner", "u64"),
                    field("amount", "u64"),
                    field("until_ms", "u64"),
                    field("status", "String"),
                ],
                vec!["owner".into()],
            )],
            commands: vec![
                (
                    "Reserve".into(),
                    vec![
                        field("id", "u64"),
                        field("owner", "u64"),
                        field("amount", "u64"),
                        field("hold_ms", "u64"),
                    ],
                    CommandRule {
                        load: BTreeMap::from([(
                            "existing".into(),
                            LoadSpec {
                                get: Some("holds".into()),
                                key: Some("cmd.id".into()),
                                ..Default::default()
                            },
                        )]),
                        require: vec![
                            RequireSpec {
                                check: "cmd.hold_ms > 0".into(),
                                reject: "Invalid".into(),
                                with: BTreeMap::new(),
                            },
                            RequireSpec {
                                check: "existing == null || (existing.status == \"held\" && existing.until_ms <= now_ms)".into(),
                                reject: "Taken".into(),
                                with: BTreeMap::new(),
                            },
                        ],
                        put: vec![PutSpec {
                            table: "holds".into(),
                            key: "cmd.id".into(),
                            set: kv(&[
                                ("owner", "cmd.owner"),
                                ("amount", "cmd.amount"),
                                ("until_ms", "now_ms + cmd.hold_ms"),
                                ("status", "\"held\""),
                            ]),
                        }],
                        delete: vec![],
                        reply: ReplySpec {
                            kind: "Held".into(),
                            fields: kv(&[("until_ms", "now_ms + cmd.hold_ms")]),
                        },
                    },
                ),
                (
                    "Confirm".into(),
                    vec![field("id", "u64"), field("owner", "u64")],
                    CommandRule {
                        load: BTreeMap::from([(
                            "existing".into(),
                            LoadSpec {
                                get: Some("holds".into()),
                                key: Some("cmd.id".into()),
                                or_reject: Some("NotHolder".into()),
                                ..Default::default()
                            },
                        )]),
                        require: vec![RequireSpec {
                            check: "existing.status == \"held\" && existing.owner == cmd.owner && existing.until_ms > now_ms".into(),
                            reject: "NotHolder".into(),
                            with: BTreeMap::new(),
                        }],
                        put: vec![PutSpec {
                            table: "holds".into(),
                            key: "cmd.id".into(),
                            set: kv(&[
                                ("owner", "existing.owner"),
                                ("amount", "existing.amount"),
                                ("until_ms", "existing.until_ms"),
                                ("status", "\"confirmed\""),
                            ]),
                        }],
                        delete: vec![],
                        reply: ReplySpec {
                            kind: "Ok".into(),
                            fields: BTreeMap::new(),
                        },
                    },
                ),
                (
                    "Cancel".into(),
                    vec![field("id", "u64"), field("owner", "u64")],
                    CommandRule {
                        load: BTreeMap::from([(
                            "existing".into(),
                            LoadSpec {
                                get: Some("holds".into()),
                                key: Some("cmd.id".into()),
                                or_reject: Some("NotHolder".into()),
                                ..Default::default()
                            },
                        )]),
                        require: vec![RequireSpec {
                            check: "existing.status == \"held\" && existing.owner == cmd.owner && existing.until_ms > now_ms".into(),
                            reject: "NotHolder".into(),
                            with: BTreeMap::new(),
                        }],
                        put: vec![],
                        delete: vec![DeleteSpec {
                            table: "holds".into(),
                            key: "cmd.id".into(),
                        }],
                        reply: ReplySpec {
                            kind: "Ok".into(),
                            fields: BTreeMap::new(),
                        },
                    },
                ),
            ],
            replies: vec![
                ("Ok".into(), vec![]),
                ("Held".into(), vec![field("until_ms", "u64")]),
                ("Taken".into(), vec![]),
                ("NotHolder".into(), vec![]),
                ("Invalid".into(), vec![]),
            ],
        }),
        other => Err(format!(
            "unknown dimedb preset `{other}` (supported: `ledger`, `holds`)"
        )),
    }
}

// ---------------------------------------------------------------------------
// Expression parser & evaluator (checked arithmetic, no loops)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
enum Token {
    Int(i128),
    Str(String),
    Bool(bool),
    Null,
    Ident(String),
    Dot,
    LParen,
    RParen,
    Plus,
    Minus,
    Star,
    Slash,
    Percent,
    Bang,
    EqEq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
    AndAnd,
    OrOr,
}

fn tokenize(src: &str) -> Result<Vec<Token>, String> {
    let mut out = Vec::new();
    let bytes = src.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        match b {
            b'(' => {
                out.push(Token::LParen);
                i += 1;
            }
            b')' => {
                out.push(Token::RParen);
                i += 1;
            }
            b'.' => {
                out.push(Token::Dot);
                i += 1;
            }
            b'+' => {
                out.push(Token::Plus);
                i += 1;
            }
            b'-' => {
                out.push(Token::Minus);
                i += 1;
            }
            b'*' => {
                out.push(Token::Star);
                i += 1;
            }
            b'/' => {
                out.push(Token::Slash);
                i += 1;
            }
            b'%' => {
                out.push(Token::Percent);
                i += 1;
            }
            b'=' if bytes.get(i + 1) == Some(&b'=') => {
                out.push(Token::EqEq);
                i += 2;
            }
            b'!' if bytes.get(i + 1) == Some(&b'=') => {
                out.push(Token::NotEq);
                i += 2;
            }
            b'!' => {
                out.push(Token::Bang);
                i += 1;
            }
            b'<' if bytes.get(i + 1) == Some(&b'=') => {
                out.push(Token::LtEq);
                i += 2;
            }
            b'<' => {
                out.push(Token::Lt);
                i += 1;
            }
            b'>' if bytes.get(i + 1) == Some(&b'=') => {
                out.push(Token::GtEq);
                i += 2;
            }
            b'>' => {
                out.push(Token::Gt);
                i += 1;
            }
            b'&' if bytes.get(i + 1) == Some(&b'&') => {
                out.push(Token::AndAnd);
                i += 2;
            }
            b'|' if bytes.get(i + 1) == Some(&b'|') => {
                out.push(Token::OrOr);
                i += 2;
            }
            b'"' => {
                i += 1;
                let mut s = String::new();
                let mut closed = false;
                while i < bytes.len() {
                    if bytes[i] == b'\\' && i + 1 < bytes.len() {
                        i += 1;
                        match bytes[i] {
                            b'n' => s.push('\n'),
                            b'r' => s.push('\r'),
                            b't' => s.push('\t'),
                            b'"' => s.push('"'),
                            b'\\' => s.push('\\'),
                            other => s.push(other as char),
                        }
                        i += 1;
                    } else if bytes[i] == b'"' {
                        i += 1;
                        closed = true;
                        break;
                    } else {
                        let ch = src[i..].chars().next().unwrap();
                        s.push(ch);
                        i += ch.len_utf8();
                    }
                }
                if !closed {
                    return Err(format!("unterminated string literal in `{src}`"));
                }
                out.push(Token::Str(s));
            }
            b'0'..=b'9' => {
                let start = i;
                while i < bytes.len() && (bytes[i].is_ascii_digit() || bytes[i] == b'_') {
                    i += 1;
                }
                let raw: String = src[start..i].chars().filter(|&c| c != '_').collect();
                let n = raw
                    .parse::<i128>()
                    .map_err(|_| format!("invalid integer `{raw}` in `{src}`"))?;
                out.push(Token::Int(n));
            }
            b'a'..=b'z' | b'A'..=b'Z' | b'_' => {
                let start = i;
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                let word = &src[start..i];
                match word {
                    "true" => out.push(Token::Bool(true)),
                    "false" => out.push(Token::Bool(false)),
                    "null" => out.push(Token::Null),
                    _ => out.push(Token::Ident(word.to_string())),
                }
            }
            other => {
                return Err(format!(
                    "unexpected character `{}` in expression `{src}`",
                    other as char
                ));
            }
        }
    }
    Ok(out)
}

#[derive(Debug, Clone)]
enum Expr {
    Int(i128),
    Str(String),
    Bool(bool),
    Null,
    Path(Vec<String>),
    Not(Box<Expr>),
    Neg(Box<Expr>),
    Bin(BinOp, Box<Expr>, Box<Expr>),
}

#[derive(Debug, Clone, Copy)]
enum BinOp {
    Or,
    And,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    Add,
    Sub,
    Mul,
    Div,
    Rem,
}

struct Parser {
    tokens: Vec<Token>,
    pos: usize,
}

impl Parser {
    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.pos)
    }

    fn next(&mut self) -> Option<Token> {
        let t = self.tokens.get(self.pos).cloned()?;
        self.pos += 1;
        Some(t)
    }

    fn parse_or(&mut self) -> Result<Expr, String> {
        let mut lhs = self.parse_and()?;
        while matches!(self.peek(), Some(Token::OrOr)) {
            self.next();
            let rhs = self.parse_and()?;
            lhs = Expr::Bin(BinOp::Or, Box::new(lhs), Box::new(rhs));
        }
        Ok(lhs)
    }

    fn parse_and(&mut self) -> Result<Expr, String> {
        let mut lhs = self.parse_eq()?;
        while matches!(self.peek(), Some(Token::AndAnd)) {
            self.next();
            let rhs = self.parse_eq()?;
            lhs = Expr::Bin(BinOp::And, Box::new(lhs), Box::new(rhs));
        }
        Ok(lhs)
    }

    fn parse_eq(&mut self) -> Result<Expr, String> {
        let mut lhs = self.parse_cmp()?;
        loop {
            let op = match self.peek() {
                Some(Token::EqEq) => BinOp::Eq,
                Some(Token::NotEq) => BinOp::Ne,
                _ => break,
            };
            self.next();
            let rhs = self.parse_cmp()?;
            lhs = Expr::Bin(op, Box::new(lhs), Box::new(rhs));
        }
        Ok(lhs)
    }

    fn parse_cmp(&mut self) -> Result<Expr, String> {
        let mut lhs = self.parse_add()?;
        loop {
            let op = match self.peek() {
                Some(Token::Lt) => BinOp::Lt,
                Some(Token::LtEq) => BinOp::Le,
                Some(Token::Gt) => BinOp::Gt,
                Some(Token::GtEq) => BinOp::Ge,
                _ => break,
            };
            self.next();
            let rhs = self.parse_add()?;
            lhs = Expr::Bin(op, Box::new(lhs), Box::new(rhs));
        }
        Ok(lhs)
    }

    fn parse_add(&mut self) -> Result<Expr, String> {
        let mut lhs = self.parse_mul()?;
        loop {
            let op = match self.peek() {
                Some(Token::Plus) => BinOp::Add,
                Some(Token::Minus) => BinOp::Sub,
                _ => break,
            };
            self.next();
            let rhs = self.parse_mul()?;
            lhs = Expr::Bin(op, Box::new(lhs), Box::new(rhs));
        }
        Ok(lhs)
    }

    fn parse_mul(&mut self) -> Result<Expr, String> {
        let mut lhs = self.parse_unary()?;
        loop {
            let op = match self.peek() {
                Some(Token::Star) => BinOp::Mul,
                Some(Token::Slash) => BinOp::Div,
                Some(Token::Percent) => BinOp::Rem,
                _ => break,
            };
            self.next();
            let rhs = self.parse_unary()?;
            lhs = Expr::Bin(op, Box::new(lhs), Box::new(rhs));
        }
        Ok(lhs)
    }

    fn parse_unary(&mut self) -> Result<Expr, String> {
        match self.peek() {
            Some(Token::Bang) => {
                self.next();
                Ok(Expr::Not(Box::new(self.parse_unary()?)))
            }
            Some(Token::Minus) => {
                self.next();
                Ok(Expr::Neg(Box::new(self.parse_unary()?)))
            }
            _ => self.parse_primary(),
        }
    }

    fn parse_primary(&mut self) -> Result<Expr, String> {
        match self.next() {
            Some(Token::Int(n)) => Ok(Expr::Int(n)),
            Some(Token::Str(s)) => Ok(Expr::Str(s)),
            Some(Token::Bool(b)) => Ok(Expr::Bool(b)),
            Some(Token::Null) => Ok(Expr::Null),
            Some(Token::Ident(first)) => {
                let mut segs = vec![first];
                while matches!(self.peek(), Some(Token::Dot)) {
                    self.next();
                    match self.next() {
                        Some(Token::Ident(f)) => segs.push(f),
                        _ => return Err("expected field name after `.`".into()),
                    }
                }
                Ok(Expr::Path(segs))
            }
            Some(Token::LParen) => {
                let e = self.parse_or()?;
                match self.next() {
                    Some(Token::RParen) => Ok(e),
                    _ => Err("expected `)`".into()),
                }
            }
            other => Err(format!("unexpected token `{other:?}` in expression")),
        }
    }
}

fn parse_expr(src: &str) -> Result<Expr, String> {
    let tokens = tokenize(src)?;
    if tokens.is_empty() {
        return Err("empty rule expression".into());
    }
    let mut p = Parser { tokens, pos: 0 };
    let expr = p.parse_or()?;
    if p.pos != p.tokens.len() {
        return Err(format!("trailing tokens in expression `{src}`"));
    }
    Ok(expr)
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum EvalVal {
    Int(i128),
    Str(String),
    Bool(bool),
    Null,
    Row(BTreeMap<String, EvalVal>),
}

impl EvalVal {
    fn from_json(v: &JsonValue) -> Option<Self> {
        match v {
            JsonValue::Null => Some(EvalVal::Null),
            JsonValue::Bool(b) => Some(EvalVal::Bool(*b)),
            JsonValue::Number(n) => {
                if let Some(i) = n.as_i64() {
                    Some(EvalVal::Int(i as i128))
                } else {
                    n.as_u64().map(|u| EvalVal::Int(u as i128))
                }
            }
            JsonValue::String(s) => Some(EvalVal::Str(s.clone())),
            JsonValue::Object(map) => {
                let mut out = BTreeMap::new();
                for (k, val) in map {
                    out.insert(k.clone(), Self::from_json(val)?);
                }
                Some(EvalVal::Row(out))
            }
            JsonValue::Array(_) => None,
        }
    }

    fn to_json(&self, target_ty: &str) -> Result<JsonValue, String> {
        match (self, target_ty.trim()) {
            (EvalVal::Null, _) => Ok(JsonValue::Null),
            (EvalVal::Bool(b), _) => Ok(JsonValue::Bool(*b)),
            (EvalVal::Str(s), _) => Ok(JsonValue::String(s.clone())),
            (EvalVal::Int(n), "u128" | "i128") => Ok(JsonValue::String(n.to_string())),
            (EvalVal::Int(n), _) => {
                if *n >= 0 && *n <= u64::MAX as i128 {
                    Ok(JsonValue::from(*n as u64))
                } else if *n >= i64::MIN as i128 && *n <= i64::MAX as i128 {
                    Ok(JsonValue::from(*n as i64))
                } else {
                    Err(format!("integer {n} out of range for `{target_ty}`"))
                }
            }
            (EvalVal::Row(_), _) => Err("cannot encode row object as scalar field".into()),
        }
    }
}

fn eval_expr(expr: &Expr, env: &BTreeMap<String, EvalVal>) -> Result<EvalVal, ()> {
    match expr {
        Expr::Int(n) => Ok(EvalVal::Int(*n)),
        Expr::Str(s) => Ok(EvalVal::Str(s.clone())),
        Expr::Bool(b) => Ok(EvalVal::Bool(*b)),
        Expr::Null => Ok(EvalVal::Null),
        Expr::Path(segs) => {
            let mut cur = env.get(&segs[0]).ok_or(())?;
            for seg in &segs[1..] {
                match cur {
                    EvalVal::Row(map) => cur = map.get(seg).ok_or(())?,
                    _ => return Err(()),
                }
            }
            Ok(cur.clone())
        }
        Expr::Not(inner) => match eval_expr(inner, env)? {
            EvalVal::Bool(b) => Ok(EvalVal::Bool(!b)),
            _ => Err(()),
        },
        Expr::Neg(inner) => match eval_expr(inner, env)? {
            EvalVal::Int(n) => n.checked_neg().map(EvalVal::Int).ok_or(()),
            _ => Err(()),
        },
        Expr::Bin(BinOp::And, l, r) => match eval_expr(l, env)? {
            EvalVal::Bool(false) => Ok(EvalVal::Bool(false)),
            EvalVal::Bool(true) => match eval_expr(r, env)? {
                EvalVal::Bool(b) => Ok(EvalVal::Bool(b)),
                _ => Err(()),
            },
            _ => Err(()),
        },
        Expr::Bin(BinOp::Or, l, r) => match eval_expr(l, env)? {
            EvalVal::Bool(true) => Ok(EvalVal::Bool(true)),
            EvalVal::Bool(false) => match eval_expr(r, env)? {
                EvalVal::Bool(b) => Ok(EvalVal::Bool(b)),
                _ => Err(()),
            },
            _ => Err(()),
        },
        Expr::Bin(op, l, r) => {
            let lv = eval_expr(l, env)?;
            let rv = eval_expr(r, env)?;
            match op {
                BinOp::Eq => Ok(EvalVal::Bool(lv == rv)),
                BinOp::Ne => Ok(EvalVal::Bool(lv != rv)),
                BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge => match (lv, rv) {
                    (EvalVal::Int(a), EvalVal::Int(b)) => Ok(EvalVal::Bool(match op {
                        BinOp::Lt => a < b,
                        BinOp::Le => a <= b,
                        BinOp::Gt => a > b,
                        BinOp::Ge => a >= b,
                        _ => unreachable!(),
                    })),
                    (EvalVal::Str(a), EvalVal::Str(b)) => Ok(EvalVal::Bool(match op {
                        BinOp::Lt => a < b,
                        BinOp::Le => a <= b,
                        BinOp::Gt => a > b,
                        BinOp::Ge => a >= b,
                        _ => unreachable!(),
                    })),
                    _ => Err(()),
                },
                BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div | BinOp::Rem => match (lv, rv) {
                    (EvalVal::Int(a), EvalVal::Int(b)) => {
                        let res = match op {
                            BinOp::Add => a.checked_add(b),
                            BinOp::Sub => a.checked_sub(b),
                            BinOp::Mul => a.checked_mul(b),
                            BinOp::Div => a.checked_div(b),
                            BinOp::Rem => a.checked_rem(b),
                            _ => unreachable!(),
                        };
                        res.map(EvalVal::Int).ok_or(())
                    }
                    _ => Err(()),
                },
                BinOp::And | BinOp::Or => unreachable!(),
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Compiled declarative rules + tiered checker (declarative -> optional Wasm)
// ---------------------------------------------------------------------------

enum CompiledLoad {
    Get {
        var: String,
        table: TableSchema,
        key: Expr,
        or_reject: Option<CompiledReply>,
    },
    Count {
        var: String,
        table: TableSchema,
        index_field: Option<(String, String, Expr)>,
        filter: Option<Expr>,
    },
}

struct CompiledRequire {
    check: Expr,
    reject: CompiledReply,
}

struct CompiledPut {
    table: TableSchema,
    key: Expr,
    fields: Vec<(String, String, Expr)>,
}

struct CompiledDelete {
    table: TableSchema,
    key: Expr,
}

struct CompiledReply {
    tag: u8,
    fields: Vec<(String, String, Expr)>,
}

struct CompiledCommandRule {
    cmd: VariantSchema,
    loads: Vec<CompiledLoad>,
    requires: Vec<CompiledRequire>,
    puts: Vec<CompiledPut>,
    deletes: Vec<CompiledDelete>,
    reply: CompiledReply,
}

pub(crate) struct CompiledRuleSet {
    by_tag: BTreeMap<u8, CompiledCommandRule>,
    invalid_reply_tag: u8,
}

fn find_table<'a>(schema: &'a DynamicSchema, name: &str) -> Result<&'a TableSchema, String> {
    schema
        .tables
        .iter()
        .find(|t| t.name == name)
        .ok_or_else(|| format!("rule references unknown table `{name}`"))
}

fn compile_reply(
    schema: &DynamicSchema,
    kind: &str,
    fields: &BTreeMap<String, String>,
) -> Result<CompiledReply, String> {
    let variant = schema
        .replies
        .iter()
        .find(|r| r.name == kind)
        .ok_or_else(|| format!("rule references unknown reply `{kind}`"))?;
    let mut compiled_fields = Vec::with_capacity(variant.fields.len());
    for f in &variant.fields {
        let expr_str = fields.get(&f.name).ok_or_else(|| {
            format!(
                "reply `{kind}` in rule is missing required field `{}`",
                f.name
            )
        })?;
        compiled_fields.push((f.name.clone(), f.ty.clone(), parse_expr(expr_str)?));
    }
    for k in fields.keys() {
        if !variant.fields.iter().any(|f| f.name == *k) {
            return Err(format!("reply `{kind}` in rule has unknown field `{k}`"));
        }
    }
    Ok(CompiledReply {
        tag: variant.tag,
        fields: compiled_fields,
    })
}

/// Validates and compiles all declarative `[commands.rule]` blocks in `schema`.
pub(crate) fn compile_rules(schema: &DynamicSchema) -> Result<CompiledRuleSet, String> {
    let invalid_reply_tag = schema
        .replies
        .iter()
        .find(|r| r.name.eq_ignore_ascii_case("Invalid") && r.fields.is_empty())
        .map(|r| r.tag)
        .unwrap_or(11);

    let mut by_tag = BTreeMap::new();
    for cmd in &schema.commands {
        let Some(rule) = &cmd.rule else { continue };

        let mut loads = Vec::with_capacity(rule.load.len());
        for (var, spec) in &rule.load {
            match (&spec.get, &spec.count) {
                (Some(table_name), None) => {
                    let table = find_table(schema, table_name)?.clone();
                    let key_str = spec.key.as_deref().ok_or_else(|| {
                        format!(
                            "command `{}` load `{var}` with `get` requires `key`",
                            cmd.name
                        )
                    })?;
                    let key = parse_expr(key_str)?;
                    let or_reject = match &spec.or_reject {
                        Some(r) => Some(compile_reply(schema, r, &BTreeMap::new())?),
                        None => None,
                    };
                    loads.push(CompiledLoad::Get {
                        var: var.clone(),
                        table,
                        key,
                        or_reject,
                    });
                }
                (None, Some(table_name)) => {
                    let table = find_table(schema, table_name)?.clone();
                    let index_field = match (&spec.index, &spec.value) {
                        (Some(idx_name), Some(val_str)) => {
                            let f = table
                                .fields
                                .iter()
                                .find(|f| f.name == *idx_name)
                                .ok_or_else(|| {
                                    format!(
                                        "command `{}` load `{var}` references unknown field `{idx_name}` on table `{table_name}`",
                                        cmd.name
                                    )
                                })?;
                            Some((idx_name.clone(), f.ty.clone(), parse_expr(val_str)?))
                        }
                        (None, None) => None,
                        _ => {
                            return Err(format!(
                                "command `{}` load `{var}` must set both `index` and `value` or neither",
                                cmd.name
                            ));
                        }
                    };
                    let filter = match &spec.filter {
                        Some(f) => Some(parse_expr(f)?),
                        None => None,
                    };
                    loads.push(CompiledLoad::Count {
                        var: var.clone(),
                        table,
                        index_field,
                        filter,
                    });
                }
                _ => {
                    return Err(format!(
                        "command `{}` load `{var}` must specify exactly one of `get` or `count`",
                        cmd.name
                    ));
                }
            }
        }

        let mut requires = Vec::with_capacity(rule.require.len());
        for req in &rule.require {
            requires.push(CompiledRequire {
                check: parse_expr(&req.check)?,
                reject: compile_reply(schema, &req.reject, &req.with)?,
            });
        }

        let mut puts = Vec::with_capacity(rule.put.len());
        for put in &rule.put {
            let table = find_table(schema, &put.table)?.clone();
            let key = parse_expr(&put.key)?;
            let mut fields = Vec::with_capacity(table.fields.len());
            for f in &table.fields {
                let expr_str = put.set.get(&f.name).ok_or_else(|| {
                    format!(
                        "command `{}` put on `{}` is missing field `{}`",
                        cmd.name, table.name, f.name
                    )
                })?;
                fields.push((f.name.clone(), f.ty.clone(), parse_expr(expr_str)?));
            }
            for k in put.set.keys() {
                if !table.fields.iter().any(|f| f.name == *k) {
                    return Err(format!(
                        "command `{}` put on `{}` sets unknown field `{k}`",
                        cmd.name, table.name
                    ));
                }
            }
            puts.push(CompiledPut { table, key, fields });
        }

        let mut deletes = Vec::with_capacity(rule.delete.len());
        for del in &rule.delete {
            let table = find_table(schema, &del.table)?.clone();
            let key = parse_expr(&del.key)?;
            deletes.push(CompiledDelete { table, key });
        }

        let reply = compile_reply(schema, &rule.reply.kind, &rule.reply.fields)?;
        by_tag.insert(
            cmd.tag,
            CompiledCommandRule {
                cmd: cmd.clone(),
                loads,
                requires,
                puts,
                deletes,
                reply,
            },
        );
    }

    Ok(CompiledRuleSet {
        by_tag,
        invalid_reply_tag,
    })
}

fn decode_row_eval(table: &TableSchema, bytes: &[u8]) -> Option<BTreeMap<String, EvalVal>> {
    let mut r = Reader::new(bytes);
    let mut map = BTreeMap::new();
    for f in &table.fields {
        let jv = decode_json_value(&f.ty, &mut r)?;
        map.insert(f.name.clone(), EvalVal::from_json(&jv)?);
    }
    Some(map)
}

fn encode_reply_bytes(
    reply: &CompiledReply,
    env: &BTreeMap<String, EvalVal>,
) -> Result<DynamicReply, ()> {
    let mut out = vec![reply.tag];
    for (_, ty, expr) in &reply.fields {
        let val = eval_expr(expr, env)?;
        let jv = val.to_json(ty).map_err(|_| ())?;
        encode_json_value(ty, &jv, &mut out).map_err(|_| ())?;
    }
    Ok(DynamicReply(out))
}

impl CompiledRuleSet {
    fn eval_command(
        &self,
        rule: &CompiledCommandRule,
        state: &DynamicState,
        cmd_bytes: &[u8],
        now_ms: u64,
    ) -> Verdict<DynamicWrite, DynamicReply> {
        let invalid = || Verdict::Reject(DynamicReply(vec![self.invalid_reply_tag]));

        // Decode command fields into `cmd.<field>`.
        let mut r = Reader::new(&cmd_bytes[1..]);
        let mut cmd_map = BTreeMap::new();
        for f in &rule.cmd.fields {
            let Some(jv) = decode_json_value(&f.ty, &mut r) else {
                return invalid();
            };
            let Some(ev) = EvalVal::from_json(&jv) else {
                return invalid();
            };
            cmd_map.insert(f.name.clone(), ev);
        }

        let mut env = BTreeMap::new();
        env.insert("cmd".into(), EvalVal::Row(cmd_map));
        env.insert("now_ms".into(), EvalVal::Int(now_ms as i128));

        // 1. Evaluate `load` bindings.
        for load in &rule.loads {
            match load {
                CompiledLoad::Get {
                    var,
                    table,
                    key,
                    or_reject,
                } => {
                    let Ok(kv) = eval_expr(key, &env) else {
                        return invalid();
                    };
                    let Ok(kj) = kv.to_json(&table.key) else {
                        return invalid();
                    };
                    let mut kb = Vec::new();
                    if encode_json_value(&table.key, &kj, &mut kb).is_err() {
                        return invalid();
                    }
                    match state.get(table.tag, &kb) {
                        Some(vbytes) => {
                            let Some(row_map) = decode_row_eval(table, vbytes) else {
                                return invalid();
                            };
                            env.insert(var.clone(), EvalVal::Row(row_map));
                        }
                        None => {
                            if let Some(rej) = or_reject {
                                return match encode_reply_bytes(rej, &env) {
                                    Ok(rep) => Verdict::Reject(rep),
                                    Err(()) => invalid(),
                                };
                            }
                            env.insert(var.clone(), EvalVal::Null);
                        }
                    }
                }
                CompiledLoad::Count {
                    var,
                    table,
                    index_field,
                    filter,
                } => {
                    let expected = match index_field {
                        Some((fname, _, expr)) => {
                            let Ok(v) = eval_expr(expr, &env) else {
                                return invalid();
                            };
                            Some((fname.as_str(), v))
                        }
                        None => None,
                    };
                    let mut count: i128 = 0;
                    for (_, vbytes) in state.iter_table(table.tag) {
                        let Some(row_map) = decode_row_eval(table, vbytes) else {
                            continue;
                        };
                        if let Some((fname, ref want)) = expected
                            && row_map.get(fname) != Some(want)
                        {
                            continue;
                        }
                        if let Some(fexpr) = filter {
                            let mut row_env = env.clone();
                            row_env.insert("row".into(), EvalVal::Row(row_map));
                            match eval_expr(fexpr, &row_env) {
                                Ok(EvalVal::Bool(true)) => {}
                                _ => continue,
                            }
                        }
                        count += 1;
                    }
                    env.insert(var.clone(), EvalVal::Int(count));
                }
            }
        }

        // 2. Evaluate `require` guards.
        for req in &rule.requires {
            match eval_expr(&req.check, &env) {
                Ok(EvalVal::Bool(true)) => {}
                Ok(EvalVal::Bool(false)) => {
                    return match encode_reply_bytes(&req.reject, &env) {
                        Ok(rep) => Verdict::Reject(rep),
                        Err(()) => invalid(),
                    };
                }
                _ => return invalid(),
            }
        }

        // 3. Build writes (`put` and `delete`).
        let mut writes = Vec::with_capacity(rule.puts.len() + rule.deletes.len());
        for put in &rule.puts {
            let Ok(kv) = eval_expr(&put.key, &env) else {
                return invalid();
            };
            let Ok(kj) = kv.to_json(&put.table.key) else {
                return invalid();
            };
            let mut kb = Vec::new();
            if encode_json_value(&put.table.key, &kj, &mut kb).is_err() {
                return invalid();
            }
            let mut vb = Vec::new();
            for (_, ty, expr) in &put.fields {
                let Ok(v) = eval_expr(expr, &env) else {
                    return invalid();
                };
                let Ok(jv) = v.to_json(ty) else {
                    return invalid();
                };
                if encode_json_value(ty, &jv, &mut vb).is_err() {
                    return invalid();
                }
            }
            writes.push(DynamicWrite::Put {
                table: put.table.tag,
                key: kb,
                val: vb,
            });
        }
        for del in &rule.deletes {
            let Ok(kv) = eval_expr(&del.key, &env) else {
                return invalid();
            };
            let Ok(kj) = kv.to_json(&del.table.key) else {
                return invalid();
            };
            let mut kb = Vec::new();
            if encode_json_value(&del.table.key, &kj, &mut kb).is_err() {
                return invalid();
            }
            writes.push(DynamicWrite::Delete {
                table: del.table.tag,
                key: kb,
            });
        }

        // 4. Encode `Accept` reply.
        match encode_reply_bytes(&rule.reply, &env) {
            Ok(rep) => Verdict::Accept(writes, rep),
            Err(()) => invalid(),
        }
    }
}

/// Builds a tiered `Checker` that executes declarative `[commands.rule]` rules
/// natively in Rust and falls back to `wasm_checker` for any command without a
/// declarative rule.
pub(crate) fn make_tiered_checker(
    schema: Arc<DynamicSchema>,
    mut wasm_checker: Option<Checker<DynamicProgram>>,
) -> Result<Checker<DynamicProgram>, String> {
    let ruleset = compile_rules(&schema)?;
    Ok(Box::new(move |state, command: &DynamicCommand, now_ms| {
        if let Some(&tag) = command.0.first()
            && let Some(rule) = ruleset.by_tag.get(&tag)
        {
            return ruleset.eval_command(rule, state, &command.0, now_ms);
        }
        if let Some(wasm) = &mut wasm_checker {
            return wasm(state, command, now_ms);
        }
        Verdict::Reject(DynamicReply(vec![ruleset.invalid_reply_tag]))
    }))
}

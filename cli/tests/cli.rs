//! Tests for `dimedb-cli`: schema config, diff/plan, Rust & TS codegen,
//! and schema-driven SQLite + JSONL export and change feed.

use std::fs;
use std::path::{Path, PathBuf};

use dimedb::{Decode, Encode, Engine, Options, Outcome, Program, Row, Table, Tables, Verdict};
use dimedb_cli::codegen;
use dimedb_cli::diff::{self, Severity};
use dimedb_cli::export;
use dimedb_cli::schema::Schema;
use rusqlite::Connection;

const SCHEMA_V1: &str = r#"
[app]
name = "Ledger"
version = 1

[limits]
max_batch_ops = 512
retry_window_ms = 60000

[[tables]]
name = "accounts"
tag = 1
key = "u64"
fields = [
  { name = "owner", type = "String" },
  { name = "balance", type = "u64", default = "0" },
]

[[invariants]]
kind = "non_negative"
table = "accounts"
field = "balance"

[[commands]]
name = "Create"
tag = 1
fields = [
  { name = "id", type = "u64" },
  { name = "owner", type = "String" },
  { name = "balance", type = "u64" },
]

[[commands]]
name = "Delete"
tag = 2
fields = [
  { name = "id", type = "u64" },
]

[[replies]]
name = "Ok"
tag = 1

[[replies]]
name = "Balance"
tag = 2
fields = [
  { name = "amount", type = "u64" },
]
"#;

const SCHEMA_V1_ADDITIVE: &str = r#"
[app]
name = "Ledger"
version = 1

[limits]
max_batch_ops = 512
retry_window_ms = 60000

[[tables]]
name = "accounts"
tag = 1
key = "u64"
index = { name = "ByOwner", field = "owner", type = "String" }
fields = [
  { name = "owner", type = "String" },
  { name = "balance", type = "u64", default = "0" },
]

[[tables]]
name = "audit"
tag = 2
key = "u64"
fields = [
  { name = "msg", type = "String" },
]

[[invariants]]
kind = "non_negative"
table = "accounts"
field = "balance"

[[commands]]
name = "Create"
tag = 1
fields = [
  { name = "id", type = "u64" },
  { name = "owner", type = "String" },
  { name = "balance", type = "u64" },
]

[[commands]]
name = "Delete"
tag = 2
fields = [
  { name = "id", type = "u64" },
]

[[replies]]
name = "Ok"
tag = 1

[[replies]]
name = "Balance"
tag = 2
fields = [
  { name = "amount", type = "u64" },
]
"#;

const SCHEMA_BREAKING: &str = r#"
[app]
name = "Ledger"
version = 1

[limits]
max_batch_ops = 512

[[tables]]
name = "accounts"
tag = 1
key = "u64"
fields = [
  { name = "balance", type = "u64" },
  { name = "owner", type = "String" },
]

[[commands]]
name = "Create"
tag = 1
fields = [
  { name = "id", type = "u64" },
  { name = "owner", type = "String" },
  { name = "balance", type = "u64" },
]

[[replies]]
name = "Ok"
tag = 1
"#;

fn tmp_dir(name: &str) -> PathBuf {
    let d = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("dimedb-cli-{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&d);
    d
}

#[test]
fn schema_diff_classifies_additive_and_breaking_changes() {
    let v1 = Schema::from_toml(SCHEMA_V1).unwrap();
    let v1_add = Schema::from_toml(SCHEMA_V1_ADDITIVE).unwrap();
    let v1_brk = Schema::from_toml(SCHEMA_BREAKING).unwrap();

    let d_same = diff::diff(&v1, &v1);
    assert!(d_same.is_empty());

    let d_add = diff::diff(&v1, &v1_add);
    assert!(
        !d_add.has_breaking(),
        "additive diff was breaking: {d_add:?}"
    );
    assert!(
        d_add
            .changes
            .iter()
            .any(|c| c.target == "table.audit" && c.severity == Severity::Additive)
    );
    assert!(
        d_add
            .changes
            .iter()
            .any(|c| c.target == "table.accounts.index" && c.severity == Severity::Additive)
    );
    let plan_add = d_add.render_plan();
    assert!(plan_add.contains("SAFE (additive changes only)"));

    // Adding a trailing field (even with `default = ...`) changes wire layout and MUST be BREAKING (`C6.4`).
    let mut v1_trailing_field = v1.clone();
    v1_trailing_field.tables[0]
        .fields
        .push(dimedb_cli::schema::FieldDef {
            name: "note".into(),
            ty: "String".into(),
            default: Some("\"\"".into()),
        });
    let d_field = diff::diff(&v1, &v1_trailing_field);
    assert!(d_field.has_breaking());
    assert!(
        d_field
            .changes
            .iter()
            .any(|c| c.target == "table.accounts.note" && c.severity == Severity::Breaking)
    );

    let d_brk = diff::diff(&v1, &v1_brk);
    assert!(d_brk.has_breaking());
    assert!(
        d_brk
            .changes
            .iter()
            .any(|c| c.target == "limits.retry_window_ms" && c.severity == Severity::Breaking)
    );
    let plan_brk = d_brk.render_plan();
    assert!(plan_brk.contains("BREAKING"));
}

#[test]
fn codegen_emits_rust_and_typescript() {
    let schema = Schema::from_toml(SCHEMA_V1_ADDITIVE).unwrap();
    let rs = codegen::generate_rust(&schema, SCHEMA_V1_ADDITIVE);
    assert!(rs.contains("pub struct Account"));
    assert!(rs.contains("pub struct ByOwner"));
    assert!(rs.contains("impl IndexBy<Account> for ByOwner"));
    assert!(rs.contains("pub struct State"));
    assert!(rs.contains("pub fn check_invariants"));
    assert!(rs.contains("check_non_negative(\"accounts\", \"balance\""));
    assert!(rs.contains("pub const SCHEMA_TOML: &str"));

    let ts = codegen::generate_typescript(&schema);
    assert!(ts.contains("export interface Account"));
    assert!(ts.contains("balance: bigint;"));
    assert!(ts.contains("export type Command ="));
    assert!(ts.contains("export type Reply ="));
}

// Matching Rust Program for SCHEMA_V1 to test real binary DB export to SQLite & JSONL.
#[derive(Debug, Clone, PartialEq, Eq, Encode, Decode)]
struct AccountRow {
    owner: String,
    balance: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Tables)]
#[dimedb(writes = LedgerWrite)]
struct LedgerState {
    #[dimedb(table = 1)]
    accounts: Table<u64, AccountRow>,
}

#[derive(Debug, Clone, PartialEq, Eq, Encode, Decode)]
enum LedgerCmd {
    #[dimedb(tag = 1)]
    Create {
        id: u64,
        owner: String,
        balance: u64,
    },
    #[dimedb(tag = 2)]
    Delete { id: u64 },
}

#[derive(Debug, Clone, PartialEq, Eq, Encode, Decode)]
enum LedgerReply {
    #[dimedb(tag = 1)]
    Ok,
    #[dimedb(tag = 2)]
    Balance { amount: u64 },
}

struct LedgerProg;
impl Program for LedgerProg {
    type State = LedgerState;
    type Command = LedgerCmd;
    type Reply = LedgerReply;
    const VERSION: u32 = 1;
    const SCHEMA: Option<&'static str> = Some(SCHEMA_V1);

    fn check(_: &LedgerState, cmd: &LedgerCmd, _: u64) -> Verdict<LedgerWrite, LedgerReply> {
        match cmd {
            LedgerCmd::Create { id, owner, balance } => Verdict::Accept(
                vec![LedgerWrite::Accounts(Row::Put(
                    *id,
                    AccountRow {
                        owner: owner.clone(),
                        balance: *balance,
                    },
                ))],
                LedgerReply::Balance { amount: *balance },
            ),
            LedgerCmd::Delete { id } => Verdict::Accept(
                vec![LedgerWrite::Accounts(Row::Delete(*id))],
                LedgerReply::Ok,
            ),
        }
    }
}

#[test]
fn export_to_sqlite_jsonl_and_feed_from_real_db() {
    let dir = tmp_dir("export");
    let db_dir = dir.join("db");
    let sqlite_path = dir.join("out.sqlite");
    let jsonl_path = dir.join("out.jsonl");

    {
        let db = Engine::<LedgerProg>::open(
            &db_dir,
            Options {
                log_size: 1 << 16,
                ..Options::default()
            },
        )
        .unwrap();
        assert_eq!(
            db.call(
                1,
                LedgerCmd::Create {
                    id: 1,
                    owner: "Alice".into(),
                    balance: 250,
                }
            ),
            Ok(Outcome::Done(LedgerReply::Balance { amount: 250 }))
        );
        assert_eq!(
            db.call(
                2,
                LedgerCmd::Create {
                    id: 2,
                    owner: "Bob".into(),
                    balance: 700,
                }
            ),
            Ok(Outcome::Done(LedgerReply::Balance { amount: 700 }))
        );
        // Update Alice, delete Bob.
        assert_eq!(
            db.call(
                3,
                LedgerCmd::Create {
                    id: 1,
                    owner: "Alice".into(),
                    balance: 400,
                }
            ),
            Ok(Outcome::Done(LedgerReply::Balance { amount: 400 }))
        );
        assert_eq!(
            db.call(4, LedgerCmd::Delete { id: 2 }),
            Ok(Outcome::Done(LedgerReply::Ok))
        );
        // Keep logs intact (drop without close) so both log replay and feed are exercised.
    }

    let schema = Schema::from_toml(SCHEMA_V1).unwrap();

    // 1. Export to SQLite and query it via SQL.
    let stats = export::export_to_sqlite(&schema, &db_dir, &sqlite_path).unwrap();
    assert_eq!(stats.tables, 1);
    assert_eq!(stats.rows, 1);
    assert_eq!(stats.last_seq, 4);

    let conn = Connection::open(&sqlite_path).unwrap();
    let (id, owner, balance): (i64, String, i64) = conn
        .query_row("SELECT _key, owner, balance FROM accounts", [], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?))
        })
        .unwrap();
    assert_eq!((id, owner, balance), (1, "Alice".into(), 400));

    // 2. Export to JSONL.
    let jstats = export::export_to_jsonl(&schema, &db_dir, &jsonl_path).unwrap();
    assert_eq!(jstats.rows, 1);
    let jsonl = fs::read_to_string(&jsonl_path).unwrap();
    let lines: Vec<&str> = jsonl.lines().collect();
    assert_eq!(lines.len(), 1);
    let parsed: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
    assert_eq!(parsed["table"], "accounts");
    assert_eq!(parsed["key"], 1);
    assert_eq!(parsed["row"]["owner"], "Alice");
    assert_eq!(parsed["row"]["balance"], 400);

    // 3. Export offline change feed as JSONL.
    let mut feed_buf = Vec::new();
    let ev_count = export::export_feed_jsonl(&schema, &db_dir, 1, &mut feed_buf).unwrap();
    assert_eq!(ev_count, 4);
    let feed_str = String::from_utf8(feed_buf).unwrap();
    let last_ev: serde_json::Value =
        serde_json::from_str(feed_str.lines().last().unwrap()).unwrap();
    assert_eq!(last_ev["seq"], 4);
    assert_eq!(last_ev["changes"][0]["op"], "delete");
    assert_eq!(last_ev["changes"][0]["key"], 2);
}

#[test]
fn tagless_schema_creates_lock_and_generates_compilable_wasm_rust_sdk() {
    let dir = tmp_dir("wasm-rust-sdk");
    fs::create_dir_all(&dir).unwrap();
    let schema_path = dir.join("dimedb.toml");
    let lock_path = dir.join("dimedb.lock");

    let tagless_toml = r#"
[app]
name = "Wallet"
version = 1

[[tables]]
name = "accounts"
key = "String"
fields = [
  { name = "owner_id", type = "String" },
  { name = "balance", type = "u64" },
]
indexes = ["owner_id"]

[[commands]]
name = "create_account"
fields = [
  { name = "id", type = "String" },
  { name = "owner_id", type = "String" },
  { name = "balance", type = "u64" },
]

[[commands]]
name = "debit"
fields = [
  { name = "id", type = "String" },
  { name = "amount", type = "u64" },
]

[[replies]]
name = "Ok"

[[replies]]
name = "Balance"
fields = [{ name = "balance", type = "u64" }]

[[replies]]
name = "Insufficient"
fields = [{ name = "balance", type = "u64" }]

[[replies]]
name = "NotFound"
"#;

    fs::write(&schema_path, tagless_toml).unwrap();
    let (schema, _) = Schema::from_file(&schema_path, true).unwrap();
    assert!(lock_path.exists(), "dimedb.lock should be auto-created");
    assert_eq!(schema.tables[0].tag, 1);
    assert_eq!(schema.commands[0].tag, 1);
    assert_eq!(schema.commands[1].tag, 2);

    let generated = codegen::generate_wasm_rust(&schema);
    assert!(generated.contains("pub struct Account"));
    assert!(generated.contains("pub fn find_by_owner_id"));
    assert!(generated.contains("Self::CreateAccount"));
    assert!(generated.contains("Self::Debit"));
    assert!(generated.contains("macro_rules! export_rules"));

    // Compile a real wasm32-unknown-unknown guest module using the generated SDK.
    let gen_path = dir.join("generated.rs");
    let lib_path = dir.join("lib.rs");
    let wasm_path = dir.join("rules.wasm");
    fs::write(&gen_path, &generated).unwrap();
    fs::write(
        &lib_path,
        r#"
mod generated;
use generated::{Account, Command, Db, Reply, Verdict};

export_rules!(check);

fn check(db: &mut Db, cmd: Command, _now_ms: u64) -> Verdict<Reply> {
    match cmd {
        Command::CreateAccount { id, owner_id, balance } => {
            db.accounts.put(&id, &Account { owner_id, balance });
            Verdict::Accept(Reply::Ok)
        }
        Command::Debit { id, amount } => {
            let Some(mut acct) = db.accounts.get(&id) else {
                return Verdict::Reject(Reply::NotFound);
            };
            if acct.balance < amount {
                return Verdict::Reject(Reply::Insufficient { balance: acct.balance });
            }
            acct.balance -= amount;
            db.accounts.put(&id, &acct);
            Verdict::Accept(Reply::Balance { balance: acct.balance })
        }
    }
}
"#,
    )
    .unwrap();

    let status = std::process::Command::new("rustc")
        .args([
            "--edition=2024",
            "--crate-type=cdylib",
            "--target=wasm32-unknown-unknown",
            "-C",
            "opt-level=z",
            "-o",
        ])
        .arg(&wasm_path)
        .arg(&lib_path)
        .status()
        .expect("invoke rustc for wasm32-unknown-unknown");
    assert!(
        status.success(),
        "generated wasm-rust SDK must compile cleanly to wasm32"
    );
    assert!(fs::metadata(&wasm_path).unwrap().len() > 0);
}

#[test]
fn preset_expansion_unindexed_quota_codegen_and_live_export_work() {
    // 1. CLI Schema expands `preset = "ledger"` (`C6.4`).
    let preset_toml = r#"
[app]
name = "PresetWallet"
version = 1
preset = "ledger"
"#;
    let preset_schema = Schema::from_toml(preset_toml).unwrap();
    assert_eq!(preset_schema.tables.len(), 1);
    assert_eq!(preset_schema.tables[0].name, "accounts");
    assert_eq!(preset_schema.commands.len(), 4);
    assert_eq!(preset_schema.replies.len(), 6);

    // 2. `codegen::generate_rust` wires `indexes = [...]` AND emits real `check_quota`
    //    for unindexed `Quota` invariants (`C6.4`).
    let quota_toml = r#"
[app]
name = "Seats"
version = 1

[[tables]]
name = "holds"
tag = 1
key = "u64"
fields = [
  { name = "owner", type = "u64" },
  { name = "tier", type = "String" },
  { name = "until_ms", type = "u64" },
]
indexes = ["owner"]

[[invariants]]
kind = "quota"
table = "holds"
group_field = "owner"
max = 4
active_until_field = "until_ms"

[[invariants]]
kind = "quota"
table = "holds"
group_field = "tier"
max = 10
"#;
    let qs = Schema::from_toml(quota_toml).unwrap();
    let rs = codegen::generate_rust(&qs, quota_toml);
    assert!(rs.contains("pub holds: Table<u64, Hold, ByOwner>,"));
    assert!(rs.contains("dimedb::invariants::check_quota_indexed(\"holds\""));
    assert!(rs.contains("dimedb::invariants::check_quota(\"holds\""));

    // 3. Read-only CLI export & schema read succeed WHILE `Engine` holds `LOCK`,
    //    and sort exported rows by numeric u64 key (`2` before `10` before `256`) (`M8`).
    let dir = tmp_dir("live-export");
    let db_dir = dir.join("db");
    let jsonl_path = dir.join("live.jsonl");
    let live_db = Engine::<LedgerProg>::open(
        &db_dir,
        Options {
            log_size: 1 << 16,
            ..Options::default()
        },
    )
    .unwrap();
    for (req, id) in [(1u128, 256u64), (2, 10), (3, 2)] {
        assert_eq!(
            live_db.call(
                req,
                LedgerCmd::Create {
                    id,
                    owner: format!("u-{id}"),
                    balance: id * 10,
                }
            ),
            Ok(Outcome::Done(LedgerReply::Balance { amount: id * 10 }))
        );
    }

    // `live_db` is STILL open (holding `LOCK`)! ReadOnlyDir + export must succeed!
    let ro = dimedb::disk::ReadOnlyDir::open(&db_dir).unwrap();
    assert!(dimedb::store::read_schema(&ro).unwrap().is_some());

    let schema = Schema::from_toml(SCHEMA_V1).unwrap();
    let stats = export::export_to_jsonl(&schema, &db_dir, &jsonl_path).unwrap();
    assert_eq!(stats.rows, 3);
    let lines: Vec<serde_json::Value> = fs::read_to_string(&jsonl_path)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines[0]["key"], 2);
    assert_eq!(lines[1]["key"], 10);
    assert_eq!(lines[2]["key"], 256);

    drop(live_db);
}

#[test]
fn dynamic_engine_database_exports_via_cli_and_supports_diff_db_c6() {
    use dimedb_wasm::WasmConfig;
    use dimedb_wasm::dynamic::{DynamicEngine, DynamicSchema};
    use serde_json::json;

    let toml_src = r#"
[app]
name = "DynamicWallet"
version = 1
preset = "ledger"
"#;
    let dir = tmp_dir("dynamic-cli-roundtrip");
    let db_dir = dir.join("db");
    let sqlite_path = dir.join("dyn.sqlite");
    let jsonl_path = dir.join("dyn.jsonl");

    let dyn_schema = DynamicSchema::from_toml(toml_src).unwrap();
    let eng = DynamicEngine::open_with_rules(
        &db_dir,
        dyn_schema,
        None,
        Options {
            log_size: 1 << 16,
            ..Options::default()
        },
        WasmConfig::default(),
    )
    .unwrap();

    eng.call_json(
        "CreateAccount",
        1,
        &json!({ "account": 256, "balance": 100 }),
    )
    .unwrap();
    eng.call_json("CreateAccount", 2, &json!({ "account": 10, "balance": 40 }))
        .unwrap();
    eng.call_json(
        "Transfer",
        3,
        &json!({ "from": 256, "to": 10, "amount": 25 }),
    )
    .unwrap();

    // Inspect stored schema (`diff --db` / `plan --db` path) while `DynamicEngine` is live!
    let ro = dimedb::disk::ReadOnlyDir::open(&db_dir).unwrap();
    let stored = dimedb::store::read_schema(&ro).unwrap().unwrap();
    let stored_cli_schema = Schema::from_toml(stored.schema_toml.as_ref().unwrap()).unwrap();
    let cli_schema = Schema::from_toml(toml_src).unwrap();
    assert!(diff::diff(&stored_cli_schema, &cli_schema).is_empty());

    // Export both before AND after `DynamicEngine::close()` (testing both WAL frames and `whole-*` state!).
    let stats_live = export::export_to_jsonl(&cli_schema, &db_dir, &jsonl_path).unwrap();
    assert_eq!(stats_live.rows, 2);
    let mut feed_buf = Vec::new();
    let evs = export::export_feed_jsonl(&cli_schema, &db_dir, 1, &mut feed_buf).unwrap();
    assert_eq!(evs, 3);

    eng.close().unwrap();

    let stats_closed = export::export_to_sqlite(&cli_schema, &db_dir, &sqlite_path).unwrap();
    assert_eq!(stats_closed.rows, 2);
    let conn = Connection::open(&sqlite_path).unwrap();
    let bal_10: i64 = conn
        .query_row("SELECT balance FROM accounts WHERE _key = 10", [], |r| {
            r.get(0)
        })
        .unwrap();
    let bal_256: i64 = conn
        .query_row("SELECT balance FROM accounts WHERE _key = 256", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(bal_10, 65);
    assert_eq!(bal_256, 75);
}

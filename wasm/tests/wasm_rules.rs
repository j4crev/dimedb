//! Integration tests for `dimedb-wasm`:
//! - Full 9-command parity with native `App::check` (including `host_find` on
//!   secondary indexes and `host_emit_delete`)
//! - Multiple independent `Engine`s with distinct Wasm modules
//! - Pre-compiled live hot-swap and rollback to native `Program::check`
//! - Fuel-limit sandboxing (out-of-fuel traps cleanly to `Verdict::Reject`)
//! - Shadow-mode live verdict comparison without affecting primary state

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command as Process;
use std::sync::OnceLock;

use dimedb::app::{App, Command, Reply, State};
use dimedb::{Engine, Options, Outcome, Program, Tables, Verdict};
use dimedb_wasm::{CompiledRules, WasmConfig, WasmRuntime, shadow_checker};

fn build_guest_wasm(min_balance_100: bool) -> Vec<u8> {
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let guest_dir = manifest_dir.join("guest-rules");
    let target_dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(if min_balance_100 {
        "guest-v2-target"
    } else {
        "guest-v1-target"
    });
    let mut cmd = Process::new("cargo");
    cmd.current_dir(&guest_dir)
        .arg("build")
        .arg("--release")
        .arg("--target")
        .arg("wasm32-unknown-unknown")
        .arg("--target-dir")
        .arg(&target_dir);
    if min_balance_100 {
        cmd.arg("--features").arg("min-balance-100");
    }
    let status = cmd.status().expect("spawn cargo for guest wasm");
    assert!(status.success(), "building guest wasm failed");
    fs::read(target_dir.join("wasm32-unknown-unknown/release/dimedb_wasm_guest.wasm"))
        .expect("read built guest wasm")
}

fn rules_v1() -> &'static [u8] {
    static V1: OnceLock<Vec<u8>> = OnceLock::new();
    V1.get_or_init(|| build_guest_wasm(false))
}

fn rules_v2() -> &'static [u8] {
    static V2: OnceLock<Vec<u8>> = OnceLock::new();
    V2.get_or_init(|| build_guest_wasm(true))
}

fn tmp_dir(name: &str) -> PathBuf {
    let d = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "wasm-test-{name}-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&d);
    d
}

fn small_opts() -> Options {
    Options {
        log_size: 1 << 16,
        ..Options::default()
    }
}

#[test]
fn full_app_command_parity_including_seats_indexes_and_deletes() {
    let mut native_state = State::default();
    let mut wasm_state = State::default();
    let mut rt = WasmRuntime::<App>::new(rules_v1(), WasmConfig::default(), Reply::Invalid).unwrap();

    let script: Vec<(u64, Command)> = vec![
        // Seats + ByBuyer index + expiry + Confirm + Cancel (delete)
        (1000, Command::CreateSeats { count: 0 }),
        (1000, Command::CreateSeats { count: 10 }),
        (1000, Command::Reserve { seat: 10, buyer: 1, hold_ms: 500 }),
        (1000, Command::Reserve { seat: 0, buyer: 1, hold_ms: 0 }),
        (1000, Command::Reserve { seat: 0, buyer: 1, hold_ms: 500 }),
        (1000, Command::Reserve { seat: 0, buyer: 2, hold_ms: 500 }), // taken
        (1000, Command::Reserve { seat: 1, buyer: 1, hold_ms: 500 }),
        (1000, Command::Reserve { seat: 2, buyer: 1, hold_ms: 500 }),
        (1000, Command::Reserve { seat: 3, buyer: 1, hold_ms: 500 }),
        (1000, Command::Reserve { seat: 4, buyer: 1, hold_ms: 500 }), // TooManySeats (4)
        (1100, Command::Confirm { seat: 0, buyer: 2 }),               // NotHolder
        (1100, Command::Confirm { seat: 0, buyer: 1 }),               // Sold
        (1100, Command::Cancel { seat: 1, buyer: 1 }),                // Delete row
        (1100, Command::Cancel { seat: 0, buyer: 1 }),                // Already sold -> NotHolder
        (1200, Command::Reserve { seat: 4, buyer: 1, hold_ms: 500 }), // Now 3 live -> Ok
        // After t=1600, holds at t=1000 (until 1500) expired!
        (1600, Command::Reserve { seat: 2, buyer: 2, hold_ms: 500 }), // Expired hold taken over
        // Accounts, Debit, Credit, Fee, Transfer
        (1600, Command::CreateAccount { account: 1, balance: 1000 }),
        (1600, Command::CreateAccount { account: 1, balance: 50 }), // Exists
        (1600, Command::CreateAccount { account: 2, balance: 200 }),
        (1600, Command::Debit { account: 1, amount: 250 }),
        (1600, Command::Debit { account: 1, amount: 9000 }), // Insufficient
        (1600, Command::Credit { account: 2, amount: 50 }),
        (1600, Command::Fee { account: 1, per_million: 10_000 }), // 1% fee
        (1600, Command::Fee { account: 1, per_million: 0 }),      // Invalid
        (1600, Command::Transfer { from: 1, to: 2, amount: 100 }),
        (1600, Command::Transfer { from: 1, to: 1, amount: 10 }), // Invalid
        (1600, Command::Transfer { from: 1, to: 99, amount: 10 }), // NoSuchAccount
    ];

    for (i, (now_ms, cmd)) in script.into_iter().enumerate() {
        let native_v = App::check(&native_state, &cmd, now_ms);
        let wasm_v = rt.check(&wasm_state, &cmd, now_ms);
        assert_eq!(
            wasm_v, native_v,
            "mismatch at step {i} ({cmd:?} @ {now_ms})"
        );
        if let Verdict::Accept(writes, _) = &native_v {
            for w in writes {
                native_state.apply(w);
            }
        }
        if let Verdict::Accept(writes, _) = &wasm_v {
            for w in writes {
                wasm_state.apply(w);
            }
        }
        assert_eq!(wasm_state, native_state, "state diverged at step {i}");
    }
}

#[test]
fn multiple_independent_engines_hotswap_and_rollback() {
    let dir_a = tmp_dir("multi-a");
    let dir_b = tmp_dir("multi-b");

    let db_a = Engine::<App>::open(&dir_a, small_opts()).unwrap();
    let db_b = Engine::<App>::open(&dir_b, small_opts()).unwrap();

    // db_a runs v1 (no min balance), db_b runs v2 (min balance 100) simultaneously.
    let c1 = CompiledRules::compile(rules_v1(), WasmConfig::default()).unwrap();
    let c2 = CompiledRules::compile(rules_v2(), WasmConfig::default()).unwrap();

    db_a.set_checker(Some(
        WasmRuntime::<App>::from_compiled(&c1, Reply::Invalid)
            .unwrap()
            .into_checker(),
    ))
    .unwrap();
    db_b.set_checker(Some(
        WasmRuntime::<App>::from_compiled(&c2, Reply::Invalid)
            .unwrap()
            .into_checker(),
    ))
    .unwrap();

    assert_eq!(
        db_a.call(1, Command::CreateAccount { account: 1, balance: 150 }),
        Ok(Outcome::Done(Reply::Ok))
    );
    assert_eq!(
        db_b.call(1, Command::CreateAccount { account: 1, balance: 150 }),
        Ok(Outcome::Done(Reply::Ok))
    );

    // Same debit: accepted by v1 on db_a, rejected by v2 on db_b.
    assert_eq!(
        db_a.call(2, Command::Debit { account: 1, amount: 80 }),
        Ok(Outcome::Done(Reply::Balance(70)))
    );
    assert_eq!(
        db_b.call(2, Command::Debit { account: 1, amount: 80 }),
        Ok(Outcome::Rejected(Reply::Insufficient { balance: 150 }))
    );

    // Hot-swap db_a to v2 without restarting!
    db_a.set_checker(Some(
        WasmRuntime::<App>::from_compiled(&c2, Reply::Invalid)
            .unwrap()
            .into_checker(),
    ))
    .unwrap();
    assert_eq!(
        db_a.call(3, Command::Debit { account: 1, amount: 10 }),
        Ok(Outcome::Rejected(Reply::Insufficient { balance: 70 }))
    );

    // Roll back db_a to native `App::check` via `set_checker(None)`.
    db_a.set_checker(None).unwrap();
    assert_eq!(
        db_a.call(4, Command::Debit { account: 1, amount: 10 }),
        Ok(Outcome::Done(Reply::Balance(60)))
    );
    assert_eq!(db_a.read(|s| s.accounts[&1].balance), 60);
}

#[test]
fn fuel_exhaustion_rejects_cleanly_without_hanging() {
    // 1 unit of fuel is far too little to execute `check` -> traps into `Reply::Invalid`.
    let mut rt = WasmRuntime::<App>::new(
        rules_v1(),
        WasmConfig {
            consume_fuel: true,
            fuel_per_check: 1,
            ..WasmConfig::default()
        },
        Reply::Invalid,
    )
    .unwrap();
    let state = State::default();
    let verdict = rt.check(
        &state,
        &Command::CreateAccount {
            account: 1,
            balance: 100,
        },
        1000,
    );
    assert_eq!(verdict, Verdict::Reject(Reply::Invalid));
}

#[test]
fn shadow_mode_compares_verdicts_without_affecting_primary() {
    let dir = tmp_dir("shadow");
    let db = Engine::<App>::open(&dir, small_opts()).unwrap();

    // Shadow v2 (min-balance-100) against native `App::check` (primary = None).
    let shadow_rt =
        WasmRuntime::<App>::new(rules_v2(), WasmConfig::default(), Reply::Invalid).unwrap();
    let (checker, report) = shadow_checker::<App>(None, shadow_rt, 16);
    db.set_checker(Some(checker)).unwrap();

    // CreateAccount: both native and v2 accept identically.
    assert_eq!(
        db.call(1, Command::CreateAccount { account: 1, balance: 150 }),
        Ok(Outcome::Done(Reply::Ok))
    );
    // Debit 40 (150 -> 110 >= 100): both accept identically.
    assert_eq!(
        db.call(2, Command::Debit { account: 1, amount: 40 }),
        Ok(Outcome::Done(Reply::Balance(110)))
    );
    // Debit 30 (110 -> 80 < 100): native accepts, v2 shadow rejects!
    assert_eq!(
        db.call(3, Command::Debit { account: 1, amount: 30 }),
        Ok(Outcome::Done(Reply::Balance(80)))
    );

    assert_eq!(db.read(|s| s.accounts[&1].balance), 80);
    assert_eq!(report.matches(), 2);
    assert_eq!(report.mismatches(), 1);
    let diffs = report.take_mismatches();
    assert_eq!(diffs.len(), 1);
    assert!(matches!(diffs[0].primary, Verdict::Accept(_, Reply::Balance(80))));
    assert_eq!(
        diffs[0].shadow,
        Verdict::Reject(Reply::Insufficient { balance: 110 })
    );
}

#[test]
fn dynamic_engine_executes_json_commands_reads_lookups_and_hotswaps() {
    use dimedb_wasm::dynamic::{DynamicEngine, DynamicSchema, parse_request_id};
    use serde_json::json;

    const APP_SCHEMA: &str = r#"
[app]
name = "Demo"
version = 1

[[tables]]
name = "accounts"
tag = 3
key = "u64"
fields = [
  { name = "balance", type = "u64" },
  { name = "credited", type = "u64" },
  { name = "debited", type = "u64" },
]

[[commands]]
name = "CreateAccount"
tag = 2
fields = [
  { name = "account", type = "u64" },
  { name = "balance", type = "u64" },
]

[[commands]]
name = "Debit"
tag = 6
fields = [
  { name = "account", type = "u64" },
  { name = "amount", type = "u64" },
]

[[replies]]
name = "Ok"
tag = 1

[[replies]]
name = "Balance"
tag = 3
fields = [{ name = "balance", type = "u64" }]

[[replies]]
name = "Insufficient"
tag = 9
fields = [{ name = "balance", type = "u64" }]
"#;

    let schema = DynamicSchema::from_toml(APP_SCHEMA).unwrap();
    let dir = tmp_dir("dynamic");
    let eng = DynamicEngine::open(&dir, schema, rules_v1(), small_opts(), WasmConfig::default())
        .unwrap();

    let id1 = parse_request_id(&json!("01937000-0000-7000-8000-000000000001")).unwrap();
    let id2 = parse_request_id(&json!("01937000-0000-7000-8000-000000000002")).unwrap();

    let r1 = eng
        .call_json("CreateAccount", id1, &json!({ "account": 7, "balance": 150 }))
        .unwrap();
    assert_eq!(r1, json!({ "outcome": "done", "reply": { "kind": "Ok" } }));

    let r2 = eng
        .call_json("Debit", id2, &json!({ "account": 7, "amount": 30 }))
        .unwrap();
    assert_eq!(
        r2,
        json!({ "outcome": "done", "reply": { "kind": "Balance", "balance": 120 } })
    );

    // Retry same request_id -> idempotent cached reply!
    let r2_retry = eng
        .call_json("Debit", id2, &json!({ "account": 7, "amount": 30 }))
        .unwrap();
    assert_eq!(r2_retry, r2);

    // Read row as JSON
    let row = eng.get_json("accounts", &json!(7)).unwrap().unwrap();
    assert_eq!(row, json!({ "balance": 120, "credited": 150, "debited": 30 }));

    // Hot-swap to v2 (min-balance-100)
    eng.hot_swap(rules_v2()).unwrap();
    let r3 = eng
        .call_json("Debit", 3, &json!({ "account": 7, "amount": 30 }))
        .unwrap();
    assert_eq!(
        r3,
        json!({ "outcome": "rejected", "reply": { "kind": "Insufficient", "balance": 120 } })
    );
}

#[test]
fn dynamic_schema_rejects_out_of_range_and_duplicate_table_tags() {
    use dimedb_wasm::dynamic::DynamicSchema;

    let tag_zero = r#"
[app]
name = "Bad"
version = 1
[[tables]]
name = "t"
tag = 0
key = "u64"
"#;
    assert!(DynamicSchema::from_toml(tag_zero).is_err());

    let tag_255 = r#"
[app]
name = "Good"
version = 1
[[tables]]
name = "t"
tag = 255
key = "u64"
"#;
    assert_eq!(DynamicSchema::from_toml(tag_255).unwrap().tables[0].tag, 255);

    let dup_tag = r#"
[app]
name = "Bad"
version = 1
[[tables]]
name = "a"
tag = 1
key = "u64"
[[tables]]
name = "b"
tag = 1
key = "u64"
"#;
    assert!(DynamicSchema::from_toml(dup_tag).is_err());
}

#[test]
fn wasm_memory_and_write_limits_are_enforced() {
    // A tiny memory limit (1 byte) must fail instantiation of any module with linear memory.
    let err = WasmRuntime::<App>::new(
        rules_v1(),
        WasmConfig {
            max_memory_bytes: 1,
            ..WasmConfig::default()
        },
        Reply::Invalid,
    );
    assert!(err.is_err(), "expected instantiation to fail under 1-byte memory limit");

    // Zero allowed writes: `host_emit_put` rejects with -3 so CreateAccount cannot emit writes.
    let mut rt = WasmRuntime::<App>::new(
        rules_v1(),
        WasmConfig {
            max_writes_per_check: 0,
            ..WasmConfig::default()
        },
        Reply::Invalid,
    )
    .unwrap();
    let state = State::default();
    let verdict = rt.check(
        &state,
        &Command::CreateAccount {
            account: 1,
            balance: 100,
        },
        1000,
    );
    // Guest emits 0 writes (host_emit_put returns -3); ensure no writes were recorded.
    if let Verdict::Accept(writes, _) = verdict {
        assert!(writes.is_empty(), "host_emit_put must not record writes past max_writes_per_check");
    }
}

#[test]
fn optional_tags_and_dimedb_lock_keep_tags_stable_across_reordering() {
    use dimedb_wasm::dynamic::DynamicSchema;

    let v1 = r#"
[app]
name = "Shop"
version = 1

[[tables]]
name = "users"
key = "String"
fields = [{ name = "email", type = "String" }]
indexes = ["email"]

[[tables]]
name = "orders"
key = "u64"
fields = [{ name = "total", type = "u64" }]

[[commands]]
name = "create_user"
fields = [{ name = "id", type = "String" }, { name = "email", type = "String" }]

[[commands]]
name = "place_order"
fields = [{ name = "id", type = "u64" }]

[[replies]]
name = "Ok"

[[replies]]
name = "NotFound"
"#;

    let (s1, lock1, dirty1) = DynamicSchema::from_toml_with_lock(v1, None).unwrap();
    assert!(dirty1);
    assert_eq!(s1.tables[0].tag, 1);
    assert_eq!(s1.tables[1].tag, 2);
    assert_eq!(s1.commands[0].tag, 1);
    assert_eq!(s1.commands[1].tag, 2);
    assert_eq!(s1.replies[0].tag, 1);
    assert_eq!(s1.replies[1].tag, 2);

    let lock1_toml = lock1.to_toml();

    // Reorder tables, remove `place_order`, add `cancel_order`:
    // Existing names keep their locked tags; new name gets tag 3 (never reuses 2).
    let v2 = r#"
[app]
name = "Shop"
version = 1

[[tables]]
name = "orders"
key = "u64"
fields = [{ name = "total", type = "u64" }]

[[tables]]
name = "users"
key = "String"
fields = [{ name = "email", type = "String" }]
indexes = ["email"]

[[commands]]
name = "cancel_order"
fields = [{ name = "id", type = "u64" }]

[[commands]]
name = "create_user"
fields = [{ name = "id", type = "String" }, { name = "email", type = "String" }]

[[replies]]
name = "NotFound"

[[replies]]
name = "Ok"
"#;

    let (s2, lock2, dirty2) = DynamicSchema::from_toml_with_lock(v2, Some(&lock1_toml)).unwrap();
    assert!(dirty2, "adding cancel_order should mark lock dirty");
    assert_eq!(s2.tables[0].name, "orders");
    assert_eq!(s2.tables[0].tag, 2);
    assert_eq!(s2.tables[1].name, "users");
    assert_eq!(s2.tables[1].tag, 1);
    assert_eq!(s2.commands[0].name, "cancel_order");
    assert_eq!(s2.commands[0].tag, 3);
    assert_eq!(s2.commands[1].name, "create_user");
    assert_eq!(s2.commands[1].tag, 1);
    assert_eq!(s2.replies[0].name, "NotFound");
    assert_eq!(s2.replies[0].tag, 2);
    assert_eq!(s2.replies[1].name, "Ok");
    assert_eq!(s2.replies[1].tag, 1);

    // Re-parsing v2 with lock2 should NOT be dirty.
    let (_, _, dirty3) = DynamicSchema::from_toml_with_lock(v2, Some(&lock2.to_toml())).unwrap();
    assert!(!dirty3);

    // Conflicting explicit tag must error.
    let conflict = r#"
[app]
name = "Shop"
version = 1
[[tables]]
name = "users"
tag = 99
key = "String"
"#;
    assert!(DynamicSchema::from_toml_with_lock(conflict, Some(&lock1_toml)).is_err());
}

#[test]
fn dynamic_engine_list_and_secondary_index_find() {
    use dimedb_wasm::dynamic::{DynamicEngine, DynamicSchema};
    use serde_json::json;

    let schema_toml = r#"
[app]
name = "Wallet"
version = 1

[[tables]]
name = "accounts"
tag = 3
key = "u64"
fields = [
  { name = "balance", type = "u64" },
  { name = "credited", type = "u64" },
  { name = "debited", type = "u64" },
]
indexes = ["balance"]

[[commands]]
name = "CreateAccount"
tag = 2
fields = [
  { name = "account", type = "u64" },
  { name = "balance", type = "u64" },
]

[[replies]]
name = "Ok"
tag = 1
"#;

    let dir = tmp_dir("dynamic-list-find");
    let schema = DynamicSchema::from_toml(schema_toml).unwrap();
    let eng = DynamicEngine::open(&dir, schema, rules_v1(), Options::default(), WasmConfig::default())
        .unwrap();

    for (id, bal) in [(10u64, 500u64), (20, 250), (30, 500), (40, 100)] {
        let res = eng
            .call_json("CreateAccount", u128::from(id), &json!({ "account": id, "balance": bal }))
            .unwrap();
        assert_eq!(res["outcome"], "done");
    }

    // Paginated list (limit = 2)
    let page1 = eng.list_json("accounts", None, 2).unwrap();
    let rows1 = page1["rows"].as_array().unwrap();
    assert_eq!(rows1.len(), 2);
    assert_eq!(rows1[0]["key"], 10);
    assert_eq!(rows1[1]["key"], 20);
    assert_eq!(page1["next_cursor"], 20);

    let page2 = eng
        .list_json("accounts", Some(&page1["next_cursor"]), 2)
        .unwrap();
    let rows2 = page2["rows"].as_array().unwrap();
    assert_eq!(rows2.len(), 2);
    assert_eq!(rows2[0]["key"], 30);
    assert_eq!(rows2[1]["key"], 40);
    assert!(page2["next_cursor"].is_null());

    // Secondary index find on `balance = 500`
    let found = eng.find_json("accounts", "balance", &json!(500), 10).unwrap();
    let found_rows = found["rows"].as_array().unwrap();
    assert_eq!(found_rows.len(), 2);
    assert_eq!(found_rows[0]["key"], 10);
    assert_eq!(found_rows[1]["key"], 30);

    // Unindexed field must be rejected
    assert!(eng.find_json("accounts", "debited", &json!(0), 10).is_err());

    let _ = std::fs::remove_dir_all(&dir);
}

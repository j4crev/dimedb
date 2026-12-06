use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use dimedb::Options;
use dimedb_wasm::WasmConfig;
use dimedb_wasm::dynamic::{DynamicEngine, DynamicSchema};
use serde_json::json;

static NEXT_DIR: AtomicU64 = AtomicU64::new(1);

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "dimedb-wasm-branch-test-{prefix}-{}-{id}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("create temp dir");
        TempDir(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

const LEDGER_HOLDS_TOML: &str = r#"
[app]
name = "WalletHolds"
version = 1
presets = ["ledger", "holds"]
"#;

#[test]
fn dynamic_engine_branches_isolate_state_indexes_and_emit_changes() {
    let dir = TempDir::new("dyn");
    let schema = DynamicSchema::from_toml(LEDGER_HOLDS_TOML).expect("parse schema");
    let engine = DynamicEngine::open_with_rules(
        &dir.0,
        schema,
        None,
        Options::default(),
        WasmConfig::default(),
    )
    .expect("start dynamic engine");

    // Seed prod.
    engine
        .call_json(
            "CreateAccount",
            1,
            &json!({ "account": 1001, "balance": 500 }),
        )
        .unwrap();
    engine
        .call_json(
            "CreateAccount",
            2,
            &json!({ "account": 1002, "balance": 200 }),
        )
        .unwrap();
    engine
        .call_json(
            "Reserve",
            3,
            &json!({ "id": 10, "owner": 1001, "amount": 50, "hold_ms": 600_000 }),
        )
        .unwrap();

    let snap = engine.snapshot();
    let mut b1 = engine
        .fork_branch_from_snapshot(&snap, Default::default())
        .unwrap();
    let mut b2 = engine
        .fork_branch_from_snapshot(&snap, Default::default())
        .unwrap();

    // Mutate prod post-fork.
    engine
        .call_json("Deposit", 4, &json!({ "account": 1001, "amount": 1_000 }))
        .unwrap();

    // Branch 1 places a second hold for owner 1001 and transfers money.
    let (out, changes) = b1
        .call_json_with_changes(
            "Reserve",
            100,
            &json!({ "id": 11, "owner": 1001, "amount": 75, "hold_ms": 600_000 }),
            None,
        )
        .unwrap();
    assert_eq!(out["outcome"], "done");
    assert_eq!(changes.len(), 1);
    assert_eq!(changes[0].table, "holds");

    let (tx_out, tx_changes) = b1
        .call_json_with_changes(
            "Transfer",
            101,
            &json!({ "from": 1001, "to": 1002, "amount": 125 }),
            None,
        )
        .unwrap();
    assert_eq!(tx_out["outcome"], "done");
    assert_eq!(tx_changes.len(), 2);

    // Branch 1 sees both holds via secondary index `find_json`.
    let holds_b1 = b1.find_json("holds", "owner", &json!(1001), 10).unwrap();
    assert_eq!(holds_b1["rows"].as_array().unwrap().len(), 2);

    // Branch 1 balance reflects Transfer (500 - 125 = 375), NOT prod's +1000 deposit.
    let acct_b1 = b1.get_json("accounts", &json!(1001)).unwrap().unwrap();
    assert_eq!(acct_b1["balance"], 375);

    // Branch 2 cancels the pre-fork hold (id 10) and sees 0 holds.
    let (out2, del_changes) = b2
        .call_json_with_changes("Cancel", 200, &json!({ "id": 10, "owner": 1001 }), None)
        .unwrap();
    assert_eq!(out2["outcome"], "done");
    assert_eq!(del_changes.len(), 1);
    assert!(del_changes[0].row.is_none());

    let holds_b2 = b2.find_json("holds", "owner", &json!(1001), 10).unwrap();
    assert_eq!(holds_b2["rows"].as_array().unwrap().len(), 0);

    // Diff on b2 shows hold 10 deleted.
    let diff2 = b2.diff_json().unwrap();
    assert_eq!(
        diff2["tables"]["holds"]["deletes"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(b2.overlay_rows(), 1);
    assert!(b2.overlay_bytes() > 0);

    // Nested branch from b1.
    let mut b1_child = b1.fork().unwrap();
    b1_child
        .call_json("Deposit", 102, &json!({ "account": 1001, "amount": 25 }))
        .unwrap();
    assert_eq!(
        b1_child
            .get_json("accounts", &json!(1001))
            .unwrap()
            .unwrap()["balance"],
        400
    );
    assert_eq!(
        b1.get_json("accounts", &json!(1001)).unwrap().unwrap()["balance"],
        375
    );

    // Prod still has 1 hold and balance = 500 + 1000 = 1500.
    let prod_acct = engine.get_json("accounts", &json!(1001)).unwrap().unwrap();
    assert_eq!(prod_acct["balance"], 1500);
    let prod_holds = engine
        .find_json("holds", "owner", &json!(1001), 10)
        .unwrap();
    assert_eq!(prod_holds["rows"].as_array().unwrap().len(), 1);

    engine.close().unwrap();
}

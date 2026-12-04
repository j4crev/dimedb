use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use dimedb::Options;
use dimedb_wasm::WasmConfig;
use dimedb_wasm::dynamic::{DynamicEngine, DynamicSchema};
use serde_json::json;

struct TmpDir(PathBuf);
impl TmpDir {
    fn new(prefix: &str) -> Self {
        static N: AtomicU64 = AtomicU64::new(0);
        let id = N.fetch_add(1, Ordering::Relaxed);
        let p =
            std::env::temp_dir().join(format!("dimedb-decl-{prefix}-{}-{id}", std::process::id()));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        TmpDir(p)
    }
    fn path(&self) -> &std::path::Path {
        &self.0
    }
}
impl Drop for TmpDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn ledger_preset_works_without_wasm() {
    let dir = TmpDir::new("ledger");
    let schema = DynamicSchema::from_toml(
        r#"
[app]
name = "Wallet"
version = 1
preset = "ledger"
"#,
    )
    .unwrap();
    assert!(schema.has_all_declarative_rules());

    let eng = DynamicEngine::open_with_rules(
        dir.path(),
        schema,
        None,
        Options::default(),
        WasmConfig::default(),
    )
    .unwrap();

    // Create two accounts.
    let r = eng
        .call_json("CreateAccount", 1, &json!({ "account": 1, "balance": 100 }))
        .unwrap();
    assert_eq!(r, json!({ "outcome": "done", "reply": { "kind": "Ok" } }));

    let r = eng
        .call_json("CreateAccount", 2, &json!({ "account": 2, "balance": 50 }))
        .unwrap();
    assert_eq!(r, json!({ "outcome": "done", "reply": { "kind": "Ok" } }));

    // Duplicate account rejected with Exists.
    let r = eng
        .call_json("CreateAccount", 3, &json!({ "account": 1, "balance": 10 }))
        .unwrap();
    assert_eq!(
        r,
        json!({ "outcome": "rejected", "reply": { "kind": "Exists" } })
    );

    // Debit 30 (100 -> 70), then retry same request_id (idempotent).
    let r = eng
        .call_json("Debit", 4, &json!({ "account": 1, "amount": 30 }))
        .unwrap();
    assert_eq!(
        r,
        json!({ "outcome": "done", "reply": { "kind": "Balance", "balance": 70 } })
    );
    let retry = eng
        .call_json("Debit", 4, &json!({ "account": 1, "amount": 30 }))
        .unwrap();
    assert_eq!(retry, r);

    // Over-debit rejected with Insufficient { balance: 70 }.
    let r = eng
        .call_json("Debit", 5, &json!({ "account": 1, "amount": 99 }))
        .unwrap();
    assert_eq!(
        r,
        json!({ "outcome": "rejected", "reply": { "kind": "Insufficient", "balance": 70 } })
    );

    // Transfer 20 from 1 -> 2 (70 -> 50, 50 -> 70).
    let r = eng
        .call_json("Transfer", 6, &json!({ "from": 1, "to": 2, "amount": 20 }))
        .unwrap();
    assert_eq!(r, json!({ "outcome": "done", "reply": { "kind": "Ok" } }));

    assert_eq!(
        eng.get_json("accounts", &json!(1)).unwrap(),
        Some(json!({ "balance": 50, "credited": 100, "debited": 50 }))
    );
    assert_eq!(
        eng.get_json("accounts", &json!(2)).unwrap(),
        Some(json!({ "balance": 70, "credited": 70, "debited": 0 }))
    );
}

#[test]
fn holds_preset_and_custom_quota_rule_work_without_wasm() {
    let dir = TmpDir::new("holds");
    let schema = DynamicSchema::from_toml(
        r#"
[app]
name = "Tickets"
version = 1
preset = "holds"

[[commands]]
name = "ReserveWithQuota"
fields = [
  { name = "id", type = "u64" },
  { name = "owner", type = "u64" },
  { name = "amount", type = "u64" },
  { name = "hold_ms", type = "u64" },
]

[commands.rule]
load = {
  existing = { get = "holds", key = "cmd.id" },
  active   = { count = "holds", index = "owner", value = "cmd.owner", where = "row.status == \"held\" && row.until_ms > now_ms" },
}
require = [
  { check = "cmd.hold_ms > 0", reject = "Invalid" },
  { check = "existing == null || (existing.status == \"held\" && existing.until_ms <= now_ms)", reject = "Taken" },
  { check = "active < 2", reject = "QuotaExceeded" },
]
put = [
  { table = "holds", key = "cmd.id", set = {
    owner    = "cmd.owner",
    amount   = "cmd.amount",
    until_ms = "now_ms + cmd.hold_ms",
    status   = "\"held\"",
  }},
]
reply = { kind = "Held", until_ms = "now_ms + cmd.hold_ms" }

[[replies]]
name = "QuotaExceeded"
"#,
    )
    .unwrap();

    let eng = DynamicEngine::open_with_rules(
        dir.path(),
        schema,
        None,
        Options::default(),
        WasmConfig::default(),
    )
    .unwrap();

    // Reserve two holds for owner 42 -> OK.
    for id in [1u64, 2] {
        let r = eng
            .call_json(
                "ReserveWithQuota",
                id as u128,
                &json!({ "id": id, "owner": 42, "amount": 10, "hold_ms": 60_000 }),
            )
            .unwrap();
        assert_eq!(r["outcome"], "done");
        assert_eq!(r["reply"]["kind"], "Held");
    }

    // Third active hold for owner 42 -> rejected with QuotaExceeded!
    let r = eng
        .call_json(
            "ReserveWithQuota",
            3,
            &json!({ "id": 3, "owner": 42, "amount": 10, "hold_ms": 60_000 }),
        )
        .unwrap();
    assert_eq!(
        r,
        json!({ "outcome": "rejected", "reply": { "kind": "QuotaExceeded" } })
    );

    // Cancel hold 1 -> now owner 42 has only 1 active hold -> hold 3 succeeds.
    let r = eng
        .call_json("Cancel", 4, &json!({ "id": 1, "owner": 42 }))
        .unwrap();
    assert_eq!(r, json!({ "outcome": "done", "reply": { "kind": "Ok" } }));

    let r = eng
        .call_json(
            "ReserveWithQuota",
            5,
            &json!({ "id": 3, "owner": 42, "amount": 10, "hold_ms": 60_000 }),
        )
        .unwrap();
    assert_eq!(r["outcome"], "done");
}

#[test]
fn security_regressions_u128_max_duplicate_writes_and_bounds() {
    let dir = TmpDir::new("sec-rules");
    let schema = DynamicSchema::from_toml(
        r#"
[app]
name = "SecApp"
version = 1

[[tables]]
name = "tokens"
key = "u128"
fields = [
  { name = "amount", type = "u128" },
]

[[commands]]
name = "Mint"
fields = [
  { name = "id", type = "u128" },
  { name = "amount", type = "u128" },
]
[commands.rule]
put = [
  { table = "tokens", key = "cmd.id", set = { amount = "cmd.amount" } },
]
reply = { kind = "Minted", amount = "cmd.amount" }

[[commands]]
name = "UnsafeMove"
fields = [
  { name = "from", type = "u128" },
  { name = "to", type = "u128" },
  { name = "delta", type = "u128" },
]
[commands.rule]
load = {
  src = { get = "tokens", key = "cmd.from", or_reject = "Invalid" },
  dst = { get = "tokens", key = "cmd.to", or_reject = "Invalid" },
}
require = [
  { check = "src.amount >= cmd.delta", reject = "Invalid" },
]
put = [
  { table = "tokens", key = "cmd.from", set = { amount = "src.amount - cmd.delta" } },
  { table = "tokens", key = "cmd.to", set = { amount = "dst.amount + cmd.delta" } },
]
reply = { kind = "Ok" }

[[replies]]
name = "Ok"

[[replies]]
name = "Minted"
fields = [{ name = "amount", type = "u128" }]

[[replies]]
name = "Invalid"
"#,
    )
    .unwrap();

    let eng = DynamicEngine::open_with_rules(
        dir.path(),
        schema,
        None,
        Options::default(),
        WasmConfig::default(),
    )
    .unwrap();

    // 1. Full `u128` range (`> i128::MAX`, up to `u128::MAX`) works in keys, fields, and arithmetic.
    let big_id = u128::MAX.to_string();
    let big_amt = (u128::MAX - 100).to_string();
    let r = eng
        .call_json("Mint", 1, &json!({ "id": big_id, "amount": big_amt }))
        .unwrap();
    assert_eq!(
        r,
        json!({ "outcome": "done", "reply": { "kind": "Minted", "amount": big_amt } })
    );
    assert_eq!(
        eng.get_json("tokens", &json!(big_id)).unwrap(),
        Some(json!({ "amount": big_amt }))
    );

    // 2. Duplicate `(table, key)` write in a single command (`from == to` when author omitted
    //    `cmd.from != cmd.to`) is rejected rather than silently clobbering the debit!
    let r = eng
        .call_json(
            "UnsafeMove",
            2,
            &json!({ "from": big_id, "to": big_id, "delta": "50" }),
        )
        .unwrap();
    assert_eq!(r["outcome"], "rejected");
    assert_eq!(
        eng.get_json("tokens", &json!(big_id)).unwrap(),
        Some(json!({ "amount": big_amt }))
    );

    // Distinct keys succeed and preserve conservation across u128 > i128::MAX.
    eng.call_json("Mint", 3, &json!({ "id": "1", "amount": "10" }))
        .unwrap();
    let r = eng
        .call_json(
            "UnsafeMove",
            4,
            &json!({ "from": big_id, "to": "1", "delta": "50" }),
        )
        .unwrap();
    assert_eq!(r, json!({ "outcome": "done", "reply": { "kind": "Ok" } }));
    assert_eq!(
        eng.get_json("tokens", &json!(big_id)).unwrap(),
        Some(json!({ "amount": (u128::MAX - 150).to_string() }))
    );
    assert_eq!(
        eng.get_json("tokens", &json!("1")).unwrap(),
        Some(json!({ "amount": "60" }))
    );

    // 3. Deeply nested wire types and expressions are rejected cleanly without stack overflow.
    let deep_ty = format!("{}u64{}", "Option<".repeat(64), ">".repeat(64));
    assert!(
        DynamicSchema::from_toml(&format!(
            "[app]\nname = \"Deep\"\nversion = 1\n[[tables]]\nname = \"t\"\nkey = \"u64\"\nfields = [{{ name = \"x\", type = \"{deep_ty}\" }}]\n"
        ))
        .is_err()
    );
    let deep_expr = format!("{}true{}", "(".repeat(100), ")".repeat(100));
    assert!(
        DynamicSchema::from_toml(&format!(
            "[app]\nname = \"DeepE\"\nversion = 1\n[[commands]]\nname = \"C\"\n[commands.rule]\nrequire = [{{ check = \"{deep_expr}\", reject = \"Invalid\" }}]\nreply = {{ kind = \"Invalid\" }}\n[[replies]]\nname = \"Invalid\"\n"
        ))
        .is_err()
    );
}

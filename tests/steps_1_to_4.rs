//! Integration tests for Steps 1–4:
//! 1. Automatic layout fingerprinting and schema metadata verification
//! 2. Built-in invariants enforced via `Program::check_invariants`
//! 3. Live and offline change feed (`Engine::subscribe`, `subscribe_from`, `feed::read_feed`)
//! 4. Log shipping (channel + TCP) to a warm `Standby` and promotion to writable `Engine`

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use dimedb::app::{App, Command, Reply};
use dimedb::disk::FileDir;
use dimedb::feed;
use dimedb::invariants::{
    Hold, InvariantError, cancel_hold, check_bounds, check_hold_transition, check_non_negative,
    check_quota_indexed, check_unique, check_unique_indexed, confirm_hold, credit_balance,
    debit_balance, reserve_hold, transfer_balances,
};
use dimedb::log::OpenError;
use dimedb::store;
use dimedb::{
    Decode, Encode, Engine, IndexBy, Options, Outcome, Program, Row, Standby, Table, Tables,
    Verdict,
};

fn tmp_dir(name: &str) -> PathBuf {
    let d = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "steps14-{name}-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&d);
    d
}

fn small_opts() -> Options {
    Options {
        log_size: 1 << 16, // 64 KiB for fast rotations in tests
        ..Options::default()
    }
}

// ---------------------------------------------------------------------------
// Step 1: Automatic layout fingerprinting
// ---------------------------------------------------------------------------

mod schema_v1 {
    use super::*;

    #[derive(Debug, Clone, PartialEq, Eq, Encode, Decode)]
    pub struct Item {
        pub price: u64,
    }

    #[derive(Debug, Clone, Default, PartialEq, Eq, Tables)]
    #[dimedb(writes = Write)]
    pub struct State {
        #[dimedb(table = 1)]
        pub items: Table<u64, Item>,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Encode, Decode)]
    pub enum Cmd {
        #[dimedb(tag = 1)]
        Put(u64, u64),
    }

    #[derive(Debug, Clone, PartialEq, Eq, Encode, Decode)]
    pub enum Rep {
        #[dimedb(tag = 1)]
        Ok,
        #[dimedb(tag = 2)]
        Err(u32),
    }

    pub struct Prog;
    impl Program for Prog {
        type State = State;
        type Command = Cmd;
        type Reply = Rep;
        const VERSION: u32 = 1;

        fn check(_: &State, cmd: &Cmd, _: u64) -> Verdict<Write, Rep> {
            match *cmd {
                Cmd::Put(k, price) => Verdict::Accept(
                    vec![Write::Items(Row::Put(k, Item { price }))],
                    Rep::Ok,
                ),
            }
        }
    }
}

/// Same VERSION=1, but silently added a field to `Item` -> MUST fail with OpenError::Schema.
mod schema_v1_mutated {
    use super::*;

    #[derive(Debug, Clone, PartialEq, Eq, Encode, Decode)]
    pub struct Item {
        pub price: u64,
        pub currency: u8,
    }

    #[derive(Debug, Clone, Default, PartialEq, Eq, Tables)]
    #[dimedb(writes = Write)]
    pub struct State {
        #[dimedb(table = 1)]
        pub items: Table<u64, Item>,
    }

    pub struct Prog;
    impl Program for Prog {
        type State = State;
        type Command = schema_v1::Cmd;
        type Reply = schema_v1::Rep;
        const VERSION: u32 = 1;

        fn check(_: &State, _: &Self::Command, _: u64) -> Verdict<Write, Self::Reply> {
            Verdict::Reject(schema_v1::Rep::Err(1))
        }
    }
}

/// Same VERSION=1, but added a NEW table (tag = 2) -> additive, MUST succeed.
mod schema_v1_add_table {
    use super::*;

    #[derive(Debug, Clone, Default, PartialEq, Eq, Tables)]
    #[dimedb(writes = Write)]
    pub struct State {
        #[dimedb(table = 1)]
        pub items: Table<u64, schema_v1::Item>,
        #[dimedb(table = 2)]
        pub notes: Table<u64, String>,
    }

    pub struct Prog;
    impl Program for Prog {
        type State = State;
        type Command = schema_v1::Cmd;
        type Reply = schema_v1::Rep;
        const VERSION: u32 = 1;

        fn check(_: &State, cmd: &Self::Command, _: u64) -> Verdict<Write, Self::Reply> {
            match *cmd {
                schema_v1::Cmd::Put(k, price) => Verdict::Accept(
                    vec![
                        Write::Items(Row::Put(k, schema_v1::Item { price })),
                        Write::Notes(Row::Put(k, format!("item-{k}"))),
                    ],
                    schema_v1::Rep::Ok,
                ),
            }
        }
    }
}

/// Same VERSION=1, but reordered enum variants with identical tags -> MUST succeed.
mod schema_v1_reordered_enum {
    use super::*;

    #[derive(Debug, Clone, PartialEq, Eq, Encode, Decode)]
    pub enum Rep {
        #[dimedb(tag = 2)]
        Err(u32),
        #[dimedb(tag = 1)]
        Ok,
    }

    pub struct Prog;
    impl Program for Prog {
        type State = schema_v1::State;
        type Command = schema_v1::Cmd;
        type Reply = Rep;
        const VERSION: u32 = 1;

        fn check(_: &Self::State, _: &Self::Command, _: u64) -> Verdict<schema_v1::Write, Rep> {
            Verdict::Reject(Rep::Err(0))
        }
    }
}

#[test]
fn layout_fingerprint_catches_silent_format_change_and_allows_additive_table() {
    let dir = tmp_dir("schema-fp");
    {
        let db = Engine::<schema_v1::Prog>::open(&dir, small_opts()).unwrap();
        assert_eq!(
            db.call(1, schema_v1::Cmd::Put(42, 999)),
            Ok(Outcome::Done(schema_v1::Rep::Ok))
        );
    }

    // Mutating Item without raising VERSION must be refused with OpenError::Schema.
    let err = Engine::<schema_v1_mutated::Prog>::open(&dir, small_opts())
        .err()
        .expect("mutated layout at same version must fail");
    assert!(
        matches!(err, OpenError::Schema(_)),
        "expected OpenError::Schema, got {err:?}"
    );

    // Reordering enum variants with same tags must succeed.
    {
        let db = Engine::<schema_v1_reordered_enum::Prog>::open(&dir, small_opts()).unwrap();
        assert_eq!(db.read(|s| s.items[&42].price), 999);
    }

    // Adding a new table at the same VERSION must succeed and preserve existing data.
    {
        let db = Engine::<schema_v1_add_table::Prog>::open(&dir, small_opts()).unwrap();
        assert_eq!(db.read(|s| s.items[&42].price), 999);
        assert!(db.read(|s| s.notes.is_empty()));
        assert_eq!(
            db.call(2, schema_v1::Cmd::Put(7, 500)),
            Ok(Outcome::Done(schema_v1::Rep::Ok))
        );
        assert_eq!(db.read(|s| s.notes[&7].clone()), "item-7");
    }

    // Now table 2 is stored on disk; opening with schema_v1 (which lacks table 2) must fail.
    let err = Engine::<schema_v1::Prog>::open(&dir, small_opts())
        .err()
        .expect("removing table without version bump must fail");
    assert!(
        matches!(err, OpenError::Schema(_)),
        "expected OpenError::Schema, got {err:?}"
    );
}

// ---------------------------------------------------------------------------
// Step 2: Built-in invariants
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Encode, Decode)]
struct UserRow {
    email: String,
    balance: i64,
    group: u64,
}

struct ByEmail;
impl IndexBy<UserRow> for ByEmail {
    type Key = String;
    fn key(row: &UserRow) -> Option<String> {
        Some(row.email.clone())
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Tables)]
#[dimedb(writes = InvWrite)]
struct InvState {
    #[dimedb(table = 1)]
    users: Table<u64, UserRow, ByEmail>,
    #[dimedb(table = 2)]
    holds: Table<u64, Hold<u64>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Encode, Decode)]
enum InvCmd {
    #[dimedb(tag = 1)]
    PutUser { id: u64, email: String, balance: i64, group: u64 },
    #[dimedb(tag = 2)]
    PutHold { id: u64, hold: Hold<u64> },
}

#[derive(Debug, Clone, PartialEq, Eq, Encode, Decode)]
enum InvReply {
    #[dimedb(tag = 1)]
    Ok,
    #[dimedb(tag = 2)]
    InvariantViolated(String),
}

struct InvProg;
impl Program for InvProg {
    type State = InvState;
    type Command = InvCmd;
    type Reply = InvReply;
    const VERSION: u32 = 1;

    // Deliberately permissive `check`: relies on `check_invariants` to reject bad writes!
    fn check(_state: &InvState, cmd: &InvCmd, _now_ms: u64) -> Verdict<InvWrite, InvReply> {
        match cmd {
            InvCmd::PutUser {
                id,
                email,
                balance,
                group,
            } => Verdict::Accept(
                vec![InvWrite::Users(Row::Put(
                    *id,
                    UserRow {
                        email: email.clone(),
                        balance: *balance,
                        group: *group,
                    },
                ))],
                InvReply::Ok,
            ),
            InvCmd::PutHold { id, hold } => {
                Verdict::Accept(vec![InvWrite::Holds(Row::Put(*id, hold.clone()))], InvReply::Ok)
            }
        }
    }

    fn check_invariants(
        state: &InvState,
        writes: &[InvWrite],
        now_ms: u64,
    ) -> Option<InvReply> {
        let user_rows: Vec<&Row<u64, UserRow>> = writes
            .iter()
            .filter_map(|w| match w {
                InvWrite::Users(r) => Some(r),
                _ => None,
            })
            .collect();
        for r in &user_rows {
            if let Row::Put(_, u) = r {
                if let Err(e) = check_non_negative("users", "balance", i128::from(u.balance)) {
                    return Some(InvReply::InvariantViolated(e.to_string()));
                }
                if let Err(e) = check_bounds("users", "balance", i128::from(u.balance), 0, 1000) {
                    return Some(InvReply::InvariantViolated(e.to_string()));
                }
            }
        }
        if let Err(e) = check_unique_indexed("users", "email", &state.users, &user_rows) {
            return Some(InvReply::InvariantViolated(e.to_string()));
        }
        for w in writes {
            if let InvWrite::Holds(r) = w {
                let old = state.holds.get(r.key());
                let new = match r {
                    Row::Put(_, h) => Some(h),
                    Row::Delete(_) => None,
                };
                if let Err(e) = check_hold_transition("holds", old, new, now_ms) {
                    return Some(InvReply::InvariantViolated(e.to_string()));
                }
            }
        }
        None
    }
}

#[test]
fn built_in_invariants_helpers_and_engine_enforcement() {
    // Direct unit checks on helpers
    assert_eq!(debit_balance("a", "b", 100, 40), Ok(60));
    assert!(matches!(
        debit_balance("a", "b", 10, 20),
        Err(InvariantError::NegativeBalance { .. })
    ));
    assert_eq!(credit_balance("a", "b", 50, 50, 100), Ok(100));
    assert!(matches!(
        credit_balance("a", "b", 50, 51, 100),
        Err(InvariantError::OutOfBounds { .. })
    ));
    assert_eq!(transfer_balances("a", "b", 80, 20, 30, 100), Ok((50, 50)));

    // Reserve-then-confirm lifecycle
    let h1 = reserve_hold("seats", None, 7u64, 5_000, 1_000).unwrap();
    assert!(reserve_hold("seats", Some(&h1), 8u64, 5_000, 2_000).is_err());
    let h2 = reserve_hold("seats", Some(&h1), 8u64, 5_000, 6_000).unwrap();
    assert!(confirm_hold("seats", Some(&h2), &7u64, 7_000).is_err());
    let sold = confirm_hold("seats", Some(&h2), &8u64, 7_000).unwrap();
    assert!(matches!(sold, Hold::Confirmed { holder: 8 }));
    assert!(cancel_hold("seats", Some(&sold), &8u64, 7_000).is_err());

    // Quota & unindexed unique check
    #[derive(Debug, Clone, PartialEq, Eq, Encode, Decode)]
    struct Ticket {
        buyer: u64,
        until_ms: u64,
    }
    struct ByBuyer;
    impl IndexBy<Ticket> for ByBuyer {
        type Key = u64;
        fn key(row: &Ticket) -> Option<u64> {
            Some(row.buyer)
        }
    }
    let mut t: Table<u64, Ticket, ByBuyer> = Table::new();
    t.put(1, Ticket { buyer: 10, until_ms: 500 });
    t.put(2, Ticket { buyer: 10, until_ms: 500 });
    let w3 = Row::Put(3, Ticket { buyer: 10, until_ms: 500 });
    assert!(check_quota_indexed("tickets", &t, &[&w3], 2, |r| r.until_ms > 100).is_err());
    // At now=600, existing tickets expired so quota passes!
    assert!(check_quota_indexed("tickets", &t, &[&w3], 2, |r| r.until_ms > 600).is_ok());

    let mut plain: Table<u64, String> = Table::new();
    plain.put(1, "a@b.com".into());
    let dup = Row::Put(2, "a@b.com".into());
    assert!(check_unique("u", "email", &plain, &[&dup], |s| Some(s.clone())).is_err());

    // Engine enforcement via Program::check_invariants
    let dir = tmp_dir("invariants");
    let db = Engine::<InvProg>::open(&dir, small_opts()).unwrap();
    assert_eq!(
        db.call(
            1,
            InvCmd::PutUser {
                id: 1,
                email: "alice@example.com".into(),
                balance: 100,
                group: 1,
            }
        ),
        Ok(Outcome::Done(InvReply::Ok))
    );
    // Negative balance rejected automatically
    assert!(matches!(
        db.call(
            2,
            InvCmd::PutUser {
                id: 2,
                email: "bob@example.com".into(),
                balance: -5,
                group: 1,
            }
        ),
        Ok(Outcome::Rejected(InvReply::InvariantViolated(_)))
    ));
    // Over-bound balance rejected automatically
    assert!(matches!(
        db.call(
            3,
            InvCmd::PutUser {
                id: 2,
                email: "bob@example.com".into(),
                balance: 5000,
                group: 1,
            }
        ),
        Ok(Outcome::Rejected(InvReply::InvariantViolated(_)))
    ));
    // Duplicate unique email rejected automatically
    assert!(matches!(
        db.call(
            4,
            InvCmd::PutUser {
                id: 2,
                email: "alice@example.com".into(),
                balance: 50,
                group: 1,
            }
        ),
        Ok(Outcome::Rejected(InvReply::InvariantViolated(_)))
    ));
    // Confirmed hold cannot be stolen or overwritten
    let far_future = u64::MAX / 2;
    assert_eq!(
        db.call(
            5,
            InvCmd::PutHold {
                id: 10,
                hold: Hold::Held {
                    holder: 1,
                    until_ms: far_future,
                },
            }
        ),
        Ok(Outcome::Done(InvReply::Ok))
    );
    assert!(matches!(
        db.call(
            6,
            InvCmd::PutHold {
                id: 10,
                hold: Hold::Held {
                    holder: 2,
                    until_ms: far_future,
                },
            }
        ),
        Ok(Outcome::Rejected(InvReply::InvariantViolated(_)))
    ));
    assert_eq!(
        db.call(
            7,
            InvCmd::PutHold {
                id: 10,
                hold: Hold::Confirmed { holder: 1 },
            }
        ),
        Ok(Outcome::Done(InvReply::Ok))
    );
    assert!(matches!(
        db.call(
            8,
            InvCmd::PutHold {
                id: 10,
                hold: Hold::Held {
                    holder: 1,
                    until_ms: far_future,
                },
            }
        ),
        Ok(Outcome::Rejected(InvReply::InvariantViolated(_)))
    ));
}

// ---------------------------------------------------------------------------
// Step 3: Change feed (live + backfill + offline)
// ---------------------------------------------------------------------------

#[test]
fn change_feed_streams_live_backfills_and_reads_offline() {
    let dir = tmp_dir("feed");
    let db = Engine::<App>::open(&dir, small_opts()).unwrap();

    let mut live = db.subscribe();

    assert_eq!(
        db.call(1, Command::CreateAccount { account: 1, balance: 100 }),
        Ok(Outcome::Done(Reply::Ok))
    );
    // Rejected command must NOT appear in change feed.
    assert_eq!(
        db.call(2, Command::Debit { account: 1, amount: 500 }),
        Ok(Outcome::Rejected(Reply::Insufficient { balance: 100 }))
    );
    assert_eq!(
        db.call(3, Command::Debit { account: 1, amount: 30 }),
        Ok(Outcome::Done(Reply::Balance(70)))
    );

    let ev1 = live.recv_timeout(Duration::from_secs(2)).unwrap();
    let ev2 = live.recv_timeout(Duration::from_secs(2)).unwrap();
    assert_eq!(ev1.seq, 1);
    assert_eq!(ev1.request_id, 1);
    assert_eq!(ev1.reply, Reply::Ok);
    assert_eq!(ev2.seq, 2);
    assert_eq!(ev2.request_id, 3);
    assert_eq!(ev2.reply, Reply::Balance(70));

    // subscribe_from(1) backfills seq 1..=2 and then streams seq 3 live with no duplicates.
    let mut replay_and_live = db.subscribe_from(1).unwrap();
    assert_eq!(
        db.call(4, Command::Credit { account: 1, amount: 10 }),
        Ok(Outcome::Done(Reply::Balance(80)))
    );
    let mut seqs = Vec::new();
    for _ in 0..3 {
        let ev = replay_and_live.recv_timeout(Duration::from_secs(2)).unwrap();
        seqs.push(ev.seq);
    }
    assert_eq!(seqs, vec![1, 2, 3]);

    drop(db);

    // Offline feed read directly from the directory.
    let fdir = FileDir::open(&dir).unwrap();
    let offline = feed::read_feed::<App, _>(&fdir, 1).unwrap();
    assert_eq!(offline.len(), 3);
    assert_eq!(offline[2].seq, 3);
    assert_eq!(offline[2].reply, Reply::Balance(80));
}

// ---------------------------------------------------------------------------
// Step 4: Log shipping & warm standby with promotion
// ---------------------------------------------------------------------------

static CHECK_CALLS: AtomicUsize = AtomicUsize::new(0);

struct CountingApp;
impl Program for CountingApp {
    type State = dimedb::app::State;
    type Command = Command;
    type Reply = Reply;
    const VERSION: u32 = App::VERSION;

    fn check(
        state: &Self::State,
        command: &Self::Command,
        now_ms: u64,
    ) -> Verdict<dimedb::app::Write, Reply> {
        CHECK_CALLS.fetch_add(1, Ordering::Relaxed);
        App::check(state, command, now_ms)
    }
}

#[test]
fn standby_replicates_over_channel_without_running_rules_and_promotes() {
    let primary_dir = tmp_dir("repl-chan-primary");
    let standby_dir = tmp_dir("repl-chan-standby");

    let primary = Engine::<CountingApp>::open(&primary_dir, small_opts()).unwrap();
    let rx = primary.attach_shipper();

    let mut standby = Standby::<CountingApp>::open(&standby_dir, small_opts()).unwrap();
    standby.follow_channel(rx);

    let checks_before = CHECK_CALLS.load(Ordering::Relaxed);
    assert_eq!(
        primary.call(101, Command::CreateAccount { account: 1, balance: 500 }),
        Ok(Outcome::Done(Reply::Ok))
    );
    assert_eq!(
        primary.call(102, Command::Debit { account: 1, amount: 120 }),
        Ok(Outcome::Done(Reply::Balance(380)))
    );
    let checks_after_primary = CHECK_CALLS.load(Ordering::Relaxed);
    assert_eq!(checks_after_primary - checks_before, 2);

    assert!(standby.wait_for_seq(2, Duration::from_secs(2)));
    assert_eq!(standby.read(|s| s.accounts[&1].balance), 380);
    // Standby never called `Program::check`.
    assert_eq!(CHECK_CALLS.load(Ordering::Relaxed), checks_after_primary);

    // Promote standby to a live writable Engine.
    drop(primary);
    let promoted = standby.promote(small_opts()).unwrap();
    assert_eq!(promoted.read(|s| s.accounts[&1].balance), 380);

    // Retrying pre-failover request_id 102 on the promoted primary returns the
    // exact cached reply and does NOT debit twice!
    assert_eq!(
        promoted.call(102, Command::Debit { account: 1, amount: 120 }),
        Ok(Outcome::Done(Reply::Balance(380)))
    );
    assert_eq!(promoted.read(|s| s.accounts[&1].balance), 380);

    // New writes work on the promoted primary.
    assert_eq!(
        promoted.call(103, Command::Debit { account: 1, amount: 80 }),
        Ok(Outcome::Done(Reply::Balance(300)))
    );
    assert_eq!(promoted.read(|s| s.accounts[&1].balance), 300);
}

#[test]
fn standby_bootstraps_from_backup_and_replicates_over_tcp_for_cutover() {
    let primary_dir = tmp_dir("repl-tcp-primary");
    let standby_dir = tmp_dir("repl-tcp-standby");

    let primary = Engine::<App>::open(&primary_dir, small_opts()).unwrap();
    assert_eq!(
        primary.call(1, Command::CreateAccount { account: 1, balance: 10_000 }),
        Ok(Outcome::Done(Reply::Ok))
    );
    for i in 2..=25u128 {
        assert!(matches!(
            primary.call(i, Command::Debit { account: 1, amount: 10 }),
            Ok(Outcome::Done(Reply::Balance(_)))
        ));
    }

    // Bootstrap standby from an online backup, then follow primary over TCP.
    let server = primary.listen_replication("127.0.0.1:0").unwrap();
    primary.backup(&standby_dir).unwrap();

    let mut standby = Standby::<App>::open(&standby_dir, small_opts()).unwrap();
    standby.follow_tcp(server.local_addr()).unwrap();

    // Write more batches on primary while standby follows over TCP.
    for i in 26..=60u128 {
        assert!(matches!(
            primary.call(i, Command::Debit { account: 1, amount: 10 }),
            Ok(Outcome::Done(Reply::Balance(_)))
        ));
    }
    let final_seq = primary.published_seq();
    assert_eq!(final_seq, 60);

    assert!(
        standby.wait_for_seq(final_seq, Duration::from_secs(5)),
        "standby reached {} < {}",
        standby.applied_seq(),
        final_seq
    );
    let expected_bal = 10_000 - 59 * 10;
    assert_eq!(standby.read(|s| s.accounts[&1].balance), expected_bal);

    // Graceful cutover: stop replication server & close primary, promote standby.
    server.stop();
    primary.close().unwrap();

    let new_primary = standby.promote(small_opts()).unwrap();
    assert_eq!(new_primary.read(|s| s.accounts[&1].balance), expected_bal);
    // Pre-cutover request ID is preserved.
    assert_eq!(
        new_primary.call(60, Command::Debit { account: 1, amount: 10 }),
        Ok(Outcome::Done(Reply::Balance(expected_bal)))
    );
    // Schema file was preserved across backup + replication + promotion.
    drop(new_primary);
    let stored = store::read_schema(&FileDir::open(&standby_dir).unwrap()).unwrap();
    assert!(stored.is_some());
}

#[test]
fn tcp_replication_requires_token_off_loopback_and_enforces_auth() {
    use dimedb::ReplicationConfig;

    let primary_dir = tmp_dir("repl-auth-primary");
    let standby_dir = tmp_dir("repl-auth-standby");

    let primary = Engine::<App>::open(&primary_dir, small_opts()).unwrap();
    primary
        .call(1, Command::CreateAccount { account: 1, balance: 500 })
        .unwrap();

    // Non-loopback without auth_token is rejected.
    let err = primary.listen_replication("0.0.0.0:0");
    assert!(
        matches!(err, Err(ref e) if e.kind() == std::io::ErrorKind::PermissionDenied),
        "expected PermissionDenied for unauthenticated non-loopback replication"
    );

    // Token-authenticated server on loopback.
    let cfg = ReplicationConfig {
        auth_token: Some("super-secret-repl-token".into()),
        max_connections: 2,
        ..ReplicationConfig::default()
    };
    let server = primary.listen_replication_with("127.0.0.1:0", cfg).unwrap();

    // Standby with wrong token must not receive any batches.
    let mut bad_standby = Standby::<App>::open(&standby_dir, small_opts()).unwrap();
    bad_standby
        .follow_tcp_with_token(server.local_addr(), Some("wrong-token"))
        .unwrap();
    assert!(!bad_standby.wait_for_seq(1, Duration::from_millis(300)));

    // Standby with correct token receives backfill + live batches.
    bad_standby
        .follow_tcp_with_token(server.local_addr(), Some("super-secret-repl-token"))
        .unwrap();
    assert!(bad_standby.wait_for_seq(1, Duration::from_secs(2)));
    assert_eq!(bad_standby.read(|s| s.accounts[&1].balance), 500);

    server.stop();
}

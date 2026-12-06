use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use dimedb::app::{App, Command, Reply};
use dimedb::{BranchOptions, Engine, Limits, Lookup, Options, Outcome};

static NEXT_DIR: AtomicU64 = AtomicU64::new(1);

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "dimedb-branch-test-{prefix}-{}-{id}",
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

#[test]
fn engine_branches_are_isolated_support_secondary_indexes_and_dedupe() {
    let dir = TempDir::new("iso");
    let engine = Engine::<App>::open(&dir.0, Options::default()).expect("start engine");

    // Seed production state.
    assert_eq!(
        engine
            .call(
                1,
                Command::CreateAccount {
                    account: 1,
                    balance: 1_000
                }
            )
            .unwrap(),
        Outcome::Done(Reply::Ok)
    );
    assert_eq!(
        engine
            .call(
                2,
                Command::CreateAccount {
                    account: 2,
                    balance: 500
                }
            )
            .unwrap(),
        Outcome::Done(Reply::Ok)
    );
    assert_eq!(
        engine.call(3, Command::CreateSeats { count: 10 }).unwrap(),
        Outcome::Done(Reply::Ok)
    );
    assert!(matches!(
        engine
            .call(
                4,
                Command::Reserve {
                    seat: 1,
                    buyer: 100,
                    hold_ms: 60_000,
                }
            )
            .unwrap(),
        Outcome::Done(Reply::Held { .. })
    ));

    // Bulk-fork 100 branches from one shared snapshot.
    let snap = engine.snapshot();
    let base_seq = snap.seq;
    let mut branches: Vec<_> = (0..100)
        .map(|_| engine.fork_branch_from_snapshot(&snap, BranchOptions::default()))
        .collect();

    // Mutate prod AFTER forking — branches must NOT see these changes.
    assert_eq!(
        engine
            .call(
                5,
                Command::Credit {
                    account: 1,
                    amount: 5_000
                }
            )
            .unwrap(),
        Outcome::Done(Reply::Balance(6_000))
    );

    for (idx, br) in branches.iter_mut().enumerate() {
        assert_eq!(br.base_seq(), base_seq);
        assert_eq!(br.state().accounts[&1].balance, 1_000);

        // Transfer inside branch.
        let req_id = 10_000 + idx as u128;
        let cmd = Command::Transfer {
            from: 1,
            to: 2,
            amount: 10 + idx as u64,
        };
        assert_eq!(br.call(req_id, &cmd), Outcome::Done(Reply::Ok));

        // Retry with same request_id returns cached Done(Ok) without re-applying.
        assert_eq!(br.call(req_id, &cmd), Outcome::Done(Reply::Ok));
        assert_eq!(br.state().accounts[&1].balance, 1_000 - (10 + idx as u64));
        assert_eq!(br.state().accounts[&2].balance, 500 + (10 + idx as u64));

        // Conflicting command on same request_id returns IdConflict.
        assert_eq!(
            br.call(
                req_id,
                &Command::Credit {
                    account: 1,
                    amount: 1
                }
            ),
            Outcome::IdConflict
        );

        // Secondary index mutation (`seats` indexed by `buyer`).
        assert!(matches!(
            br.call(
                20_000 + idx as u128,
                &Command::Reserve {
                    seat: 2,
                    buyer: 100,
                    hold_ms: 60_000,
                }
            ),
            Outcome::Done(Reply::Held { .. })
        ));
        let buyer_seats: Vec<u64> = br.state().seats.find(&100).map(|(&k, _)| k).collect();
        assert_eq!(buyer_seats, vec![1, 2]);

        // Diff captures exactly the 2 mutated accounts + 1 reserved seat.
        let diff = br.diff();
        assert_eq!(diff.len(), 3);
    }

    // Production state was completely untouched by all 100 branches.
    engine.read(|s| {
        assert_eq!(s.accounts[&1].balance, 6_000);
        assert_eq!(s.accounts[&2].balance, 500);
        let buyer_seats: Vec<u64> = s.seats.find(&100).map(|(&k, _)| k).collect();
        assert_eq!(buyer_seats, vec![1]);
    });

    // Nested branch-of-a-branch.
    let mut child = branches[0].fork();
    assert_eq!(child.state().accounts[&1].balance, 990);
    assert_eq!(
        child.call(
            99_001,
            &Command::Debit {
                account: 1,
                amount: 90
            }
        ),
        Outcome::Done(Reply::Balance(900))
    );
    assert_eq!(child.state().accounts[&1].balance, 900);
    assert_eq!(branches[0].state().accounts[&1].balance, 990);

    // Pre-fork lookup works (request_id 1 was before fork; request_id 5 was after fork).
    assert_eq!(branches[0].lookup(1).unwrap(), Lookup::Done(Reply::Ok));
    assert_eq!(branches[0].lookup(5).unwrap(), Lookup::NotYet);

    // `check_base_ids: true` deduplicates pre-fork request_id in `call` too.
    let mut strict = engine.fork_branch_with_options(BranchOptions {
        check_base_ids: true,
    });
    assert_eq!(
        strict.call(
            1,
            &Command::CreateAccount {
                account: 1,
                balance: 1_000
            }
        ),
        Outcome::Done(Reply::Ok)
    );
    assert_eq!(
        strict.call(
            1,
            &Command::Credit {
                account: 1,
                amount: 1
            }
        ),
        Outcome::IdConflict
    );

    engine.close().unwrap();
}

#[test]
fn branch_enforces_max_rows_limit() {
    let dir = TempDir::new("maxrows");
    let mut opts = Options::default();
    opts.limits = Limits {
        max_rows: Some(2),
        ..Limits::default()
    };
    let engine = Engine::<App>::open(&dir.0, opts).expect("start engine");
    assert_eq!(
        engine
            .call(
                1,
                Command::CreateAccount {
                    account: 1,
                    balance: 10
                }
            )
            .unwrap(),
        Outcome::Done(Reply::Ok)
    );
    let mut br = engine.fork_branch();
    assert_eq!(
        br.call(
            2,
            &Command::CreateAccount {
                account: 2,
                balance: 20
            }
        ),
        Outcome::Done(Reply::Ok)
    );
    assert_eq!(
        br.call(
            3,
            &Command::CreateAccount {
                account: 3,
                balance: 30
            }
        ),
        Outcome::TooManyRows
    );
    assert_eq!(br.total_rows(), 2);
    engine.close().unwrap();
}

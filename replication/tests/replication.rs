//! Integration tests for `dimedb-replication`:
//! - In-process channel log shipping to a warm `Standby` without running `Program::check`
//! - Online backup bootstrap + TCP log shipping + graceful cutover / promotion
//! - Non-loopback auth enforcement and constant-time pre-shared token checks

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use dimedb::app::{App, Command, Reply};
use dimedb::disk::FileDir;
use dimedb::store;
use dimedb::{Engine, Options, Outcome, Program, Verdict};
use dimedb_replication::{ReplicationConfig, ReplicationServer, Standby};

fn tmp_dir(name: &str) -> PathBuf {
    let d =
        Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("repl-{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&d);
    d
}

fn small_opts() -> Options {
    Options {
        log_size: 1 << 16, // 64 KiB for fast rotations in tests
        ..Options::default()
    }
}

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
        primary.call(
            101,
            Command::CreateAccount {
                account: 1,
                balance: 500
            }
        ),
        Ok(Outcome::Done(Reply::Ok))
    );
    assert_eq!(
        primary.call(
            102,
            Command::Debit {
                account: 1,
                amount: 120
            }
        ),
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
        promoted.call(
            102,
            Command::Debit {
                account: 1,
                amount: 120
            }
        ),
        Ok(Outcome::Done(Reply::Balance(380)))
    );
    assert_eq!(promoted.read(|s| s.accounts[&1].balance), 380);

    // New writes work on the promoted primary.
    assert_eq!(
        promoted.call(
            103,
            Command::Debit {
                account: 1,
                amount: 80
            }
        ),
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
        primary.call(
            1,
            Command::CreateAccount {
                account: 1,
                balance: 10_000
            }
        ),
        Ok(Outcome::Done(Reply::Ok))
    );
    for i in 2..=25u128 {
        assert!(matches!(
            primary.call(
                i,
                Command::Debit {
                    account: 1,
                    amount: 10
                }
            ),
            Ok(Outcome::Done(Reply::Balance(_)))
        ));
    }

    // Bootstrap standby from an online backup, then follow primary over TCP.
    let server = ReplicationServer::bind(&primary, "127.0.0.1:0").unwrap();
    primary.backup(&standby_dir).unwrap();

    let mut standby = Standby::<App>::open(&standby_dir, small_opts()).unwrap();
    standby.follow_tcp(server.local_addr()).unwrap();

    // Write more batches on primary while standby follows over TCP.
    for i in 26..=60u128 {
        assert!(matches!(
            primary.call(
                i,
                Command::Debit {
                    account: 1,
                    amount: 10
                }
            ),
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
        new_primary.call(
            60,
            Command::Debit {
                account: 1,
                amount: 10
            }
        ),
        Ok(Outcome::Done(Reply::Balance(expected_bal)))
    );
    // Schema file was preserved across backup + replication + promotion.
    drop(new_primary);
    let stored = store::read_schema(&FileDir::open(&standby_dir).unwrap()).unwrap();
    assert!(stored.is_some());
}

#[test]
fn tcp_replication_requires_token_off_loopback_and_enforces_auth() {
    let primary_dir = tmp_dir("repl-auth-primary");
    let standby_dir = tmp_dir("repl-auth-standby");

    let primary = Engine::<App>::open(&primary_dir, small_opts()).unwrap();
    primary
        .call(
            1,
            Command::CreateAccount {
                account: 1,
                balance: 500,
            },
        )
        .unwrap();

    // Non-loopback without auth_token is rejected.
    let err = ReplicationServer::bind(&primary, "0.0.0.0:0");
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
    let server = ReplicationServer::bind_with(&primary, "127.0.0.1:0", cfg).unwrap();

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
    assert!(bad_standby.is_following());
    assert_eq!(bad_standby.last_error(), None);

    server.stop();
}

#[test]
fn standby_housekeeper_slices_and_prunes_old_logs_h3() {
    let primary_dir = tmp_dir("repl-house-primary");
    let standby_dir = tmp_dir("repl-house-standby");

    let mut opts = Options {
        log_size: 16 * 1024,
        ..Options::default()
    };
    opts.snapshots.pass_logs = 2;

    let primary = Engine::<App>::open(&primary_dir, opts).unwrap();
    let rx = primary.attach_shipper();
    let mut standby = Standby::<App>::open(&standby_dir, opts).unwrap();
    standby.follow_channel(rx);

    primary
        .call(
            1,
            Command::CreateAccount {
                account: 1,
                balance: 1_000_000,
            },
        )
        .unwrap();
    // Write enough batches to rotate 16 KiB logs many times (>10 logs).
    for i in 2..=250u128 {
        primary
            .call(
                i,
                Command::Debit {
                    account: 1,
                    amount: 1,
                },
            )
            .unwrap();
    }
    assert!(standby.wait_for_seq(250, Duration::from_secs(5)));

    // Wait briefly for standby's background housekeeper to finish slicing & pruning.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let entries: Vec<String> = fs::read_dir(&standby_dir)
            .unwrap()
            .filter_map(|e| e.ok().map(|e| e.file_name().to_string_lossy().into_owned()))
            .collect();
        let has_manifest = entries.iter().any(|n| n == "manifest");
        let log_zero_gone = !entries.iter().any(|n| n == "log-0000000000000000");
        if has_manifest && log_zero_gone {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "standby housekeeper did not prune log-0; files: {entries:?}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }

    drop(primary);
    let promoted = standby.promote(opts).unwrap();
    assert_eq!(promoted.read(|s| s.accounts[&1].balance), 1_000_000 - 249);
    // Retrying a pre-promotion request ID still returns the cached reply via `ids-*` files.
    assert_eq!(
        promoted.call(
            250,
            Command::Debit {
                account: 1,
                amount: 1
            }
        ),
        Ok(Outcome::Done(Reply::Balance(1_000_000 - 249)))
    );
}

#[test]
fn standby_reconnects_automatically_across_server_restarts_and_reports_health_h3() {
    let primary_dir = tmp_dir("repl-reconn-primary");
    let standby_dir = tmp_dir("repl-reconn-standby");

    let opts = Options {
        log_size: 1 << 20, // 1 MiB so WAL retains entries while server restarts
        ..Options::default()
    };
    let primary = Engine::<App>::open(&primary_dir, opts).unwrap();
    let server = ReplicationServer::bind(&primary, "127.0.0.1:0").unwrap();
    let addr = server.local_addr();

    let mut standby = Standby::<App>::open(&standby_dir, opts).unwrap();
    standby.follow_tcp(addr).unwrap();
    assert!(standby.is_following());

    primary
        .call(
            1,
            Command::CreateAccount {
                account: 1,
                balance: 1_000,
            },
        )
        .unwrap();
    for i in 2..=10u128 {
        primary
            .call(
                i,
                Command::Debit {
                    account: 1,
                    amount: 5,
                },
            )
            .unwrap();
    }
    assert!(standby.wait_for_seq(10, Duration::from_secs(3)));
    assert_eq!(standby.last_error(), None);

    // Drop the replication server while standby stays open and primary keeps accepting writes.
    server.stop();
    let err_deadline = std::time::Instant::now() + Duration::from_secs(3);
    while standby.last_error().is_none() && std::time::Instant::now() < err_deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(standby.is_following(), "standby should keep reconnecting");
    assert!(standby.last_error().is_some());

    for i in 11..=25u128 {
        primary
            .call(
                i,
                Command::Debit {
                    account: 1,
                    amount: 5,
                },
            )
            .unwrap();
    }

    // Restart ReplicationServer on the same address (retry briefly in case of TIME_WAIT).
    let mut restarted = None;
    for _ in 0..20 {
        if let Ok(srv) = ReplicationServer::bind(&primary, &addr.to_string()) {
            restarted = Some(srv);
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let server2 = restarted.expect("rebind replication server on same port");

    // Standby automatically reconnects, backfills 11..=25, clears `last_error`, and follows live 26.
    assert!(
        standby.wait_for_seq(25, Duration::from_secs(5)),
        "seq={} following={} err={:?}",
        standby.applied_seq(),
        standby.is_following(),
        standby.last_error()
    );
    primary
        .call(
            26,
            Command::Debit {
                account: 1,
                amount: 5,
            },
        )
        .unwrap();
    assert!(standby.wait_for_seq(26, Duration::from_secs(3)));
    assert_eq!(standby.last_error(), None);
    assert_eq!(standby.read(|s| s.accounts[&1].balance), 1_000 - 25 * 5);

    server2.stop();
}

#[test]
fn backfill_pruned_gap_propagates_error_instead_of_streaming_gapped_live_batches_h3_m1() {
    let primary_dir = tmp_dir("repl-gap-primary");
    let standby_dir = tmp_dir("repl-gap-standby");

    let mut opts = Options {
        log_size: 16 * 1024,
        ..Options::default()
    };
    opts.snapshots.pass_logs = 2;

    let primary = Engine::<App>::open(&primary_dir, opts).unwrap();
    primary
        .call(
            1,
            Command::CreateAccount {
                account: 1,
                balance: 1_000_000,
            },
        )
        .unwrap();
    for i in 2..=250u128 {
        primary
            .call(
                i,
                Command::Debit {
                    account: 1,
                    amount: 1,
                },
            )
            .unwrap();
    }
    // Wait until primary has pruned log-0 so `seq = 1` is no longer in any `log-*` file.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while primary_dir.join("log-0000000000000000").exists() {
        assert!(
            std::time::Instant::now() < deadline,
            "primary never pruned log-0"
        );
        std::thread::sleep(Duration::from_millis(20));
    }

    // `LogShipper::backfill(0)` must fail explicitly rather than reading snapshot files or returning Ok([]).
    let shipper = primary.log_shipper();
    assert!(shipper.backfill(0).is_err());
    // Meanwhile a caught-up backfill (from `published_seq - 2`) succeeds via log-only scan!
    let recent = primary.published_seq() - 2;
    let tail_batches = shipper.backfill(recent).unwrap();
    assert!(!tail_batches.is_empty());

    // Connecting an unbootstrapped Standby at seq=0 must NOT silently jump to live seq 251.
    let server = ReplicationServer::bind(&primary, "127.0.0.1:0").unwrap();
    let mut lagging = Standby::<App>::open(&standby_dir, opts).unwrap();
    lagging.follow_tcp(server.local_addr()).unwrap();
    primary
        .call(
            251,
            Command::Debit {
                account: 1,
                amount: 1,
            },
        )
        .unwrap();
    assert!(!lagging.wait_for_seq(1, Duration::from_millis(300)));
    assert_eq!(lagging.applied_seq(), 0);
    assert!(lagging.last_error().is_some());

    server.stop();
}

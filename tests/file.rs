//! The engine and its files on a real disk, plus the cases worth pinning down.

mod common;

use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Write as _};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::process::{Command as Process, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use common::{FakeDir, Rng};
use dimedb::app::{Account, App, Command, Reply, Seat, State, Write};
use dimedb::core::{self, Faults, Limits, Opened};
use dimedb::disk::{Dir, FileDir, FileDisk};
use dimedb::log::{self, BLOCK, OpenError};
use dimedb::store::{self, Times};
use dimedb::wire::{Reader, put_u8, put_u64};
use dimedb::{
    BackupError, Decode, Encode, Engine, Lookup, Options, Outcome, Program, Row, SnapshotPolicy,
    Stopped, Table, Tables, Verdict, completions,
};

fn dir(name: &str) -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    dir
}

fn small() -> Options {
    Options {
        log_size: 1 << 20,
        ..Options::default()
    }
}

fn open(dir: &Path) -> Engine<App> {
    Engine::open(dir, small()).expect("open")
}

const CREATE: Command = Command::CreateAccount {
    account: 1,
    balance: 1_000_000,
};
const DEBIT: Command = Command::Debit {
    account: 1,
    amount: 1,
};

fn balance(db: &Engine<App>) -> u64 {
    db.read(|s| s.accounts[&1].balance)
}

#[test]
fn survives_a_restart_and_answers_retries_once() {
    let dir = dir("restart");
    let db = open(&dir);
    assert_eq!(db.call(1, CREATE), Ok(Outcome::Done(Reply::Ok)));
    let first = db.call(2, DEBIT).unwrap();
    assert_eq!(first, Outcome::Done(Reply::Balance(999_999)));
    db.call(3, DEBIT).unwrap();
    assert_eq!(db.call(2, DEBIT), Ok(first.clone()));
    drop(db);
    let db = open(&dir);
    assert_eq!(db.call(2, DEBIT), Ok(first));
    assert_eq!(balance(&db), 999_998);
    assert_eq!(db.call(2, CREATE), Ok(Outcome::IdConflict));
}

#[test]
fn transfer_updates_both_accounts_once_across_restart() {
    let dir = dir("transfer");
    let db = open(&dir);
    assert_eq!(db.call(1, CREATE), Ok(Outcome::Done(Reply::Ok)));
    for (id, initial) in [(2, 20), (3, u64::MAX), (4, u64::MAX)] {
        assert_eq!(
            db.call(
                u128::from(id),
                Command::CreateAccount {
                    account: id,
                    balance: initial
                }
            ),
            Ok(Outcome::Done(Reply::Ok))
        );
    }
    // Make room in the balance of account 4, but not in its credited counter.
    assert_eq!(
        db.call(
            5,
            Command::Debit {
                account: 4,
                amount: 20
            }
        ),
        Ok(Outcome::Done(Reply::Balance(u64::MAX - 20)))
    );
    let transfer = |to, amount| Command::Transfer {
        from: 1,
        to,
        amount,
    };
    let payment = transfer(2, 7);
    assert_eq!(db.call(6, payment), Ok(Outcome::Done(Reply::Ok)));
    let verify = |db: &Engine<App>| {
        db.read(|s| {
            for (id, balance, credited, debited) in [
                (1, 999_993, 1_000_000, 7),
                (2, 27, 27, 0),
                (3, u64::MAX, u64::MAX, 0),
                (4, u64::MAX - 20, u64::MAX, 20),
            ] {
                let a = s.accounts[&id];
                assert_eq!(
                    (a.balance, a.credited, a.debited),
                    (balance, credited, debited)
                );
            }
        });
    };
    for (i, (command, reply)) in [
        (transfer(1, 1), Reply::Invalid),
        (transfer(2, 0), Reply::Invalid),
        (transfer(5, 1), Reply::NoSuchAccount),
        (
            Command::Transfer {
                from: 5,
                to: 2,
                amount: 1,
            },
            Reply::NoSuchAccount,
        ),
        (
            transfer(2, 1_000_000),
            Reply::Insufficient { balance: 999_993 },
        ),
        (transfer(3, 1), Reply::Invalid),
        (transfer(4, 1), Reply::Invalid),
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(
            db.call(10 + i as u128, command),
            Ok(Outcome::Rejected(reply))
        );
        verify(&db);
    }
    drop(db);
    let db = open(&dir);
    verify(&db);
    assert_eq!(db.call(6, payment), Ok(Outcome::Done(Reply::Ok)));
    verify(&db);
}

/// A process being started holds a copy of every open file for a moment, which
/// must not keep the lock after the database is closed.
#[test]
fn reopens_at_once_while_processes_are_starting() {
    let dir = dir("spawn");
    let options = Options {
        log_size: 16 * 1024,
        ..Options::default()
    };
    let stop = AtomicBool::new(false);
    std::thread::scope(|scope| {
        for _ in 0..2 {
            scope.spawn(|| {
                while !stop.load(Ordering::Relaxed) {
                    Process::new("true").status().unwrap();
                }
            });
        }
        let failed = (0..300)
            .filter(|_| Engine::<App>::open(&dir, options).is_err())
            .count();
        stop.store(true, Ordering::Relaxed);
        assert_eq!(failed, 0, "of 300 opens");
    });
}

#[test]
fn shutdown_stores_everything_accepted() {
    let dir = dir("shutdown");
    let db = open(&dir);
    db.call(1, CREATE).unwrap();
    let (to, from) = completions();
    for i in 0..5000 {
        db.submit(10 + i, DEBIT, i as u64, to.clone()).unwrap();
    }
    drop(db);
    drop(to);
    let replies: Vec<_> = from.iter().collect();
    assert_eq!(replies.len(), 5000);
    assert!(replies.iter().all(|(_, o)| matches!(o, Outcome::Done(_))));
    assert_eq!(balance(&open(&dir)), 995_000);
}

#[test]
fn a_directory_opens_only_once() {
    let dir = dir("lock");
    let db = open(&dir);
    match Engine::<App>::open(&dir, small()) {
        Err(OpenError::Io(e)) => assert_eq!(e.kind(), std::io::ErrorKind::WouldBlock),
        Err(e) => panic!("unexpected error: {e}"),
        Ok(_) => panic!("opened twice"),
    }
    drop(db);
    open(&dir);
}

const FIRST_LOG: &str = "log-0000000000000000";

/// The names of a database's files, without the lock.
fn files(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .unwrap()
        .map(|f| f.unwrap().file_name().into_string().unwrap())
        .filter(|n| n != "LOCK")
        .collect();
    names.sort();
    names
}

fn count(names: &[String], prefix: &str) -> usize {
    names.iter().filter(|n| n.starts_with(prefix)).count()
}

/// The newest generation of the files named `prefix`.
fn newest(names: &[String], prefix: &str) -> Option<u64> {
    names
        .iter()
        .filter_map(|n| u64::from_str_radix(n.strip_prefix(prefix)?, 16).ok())
        .max()
}

/// Waits until the housekeeper has dealt with the newest log and the files stop
/// changing.
fn settled(dir: &Path) -> Vec<String> {
    let mut before = Vec::new();
    for attempt in 0.. {
        let names = files(dir);
        let saved = newest(&names, "slice-").max(newest(&names, "whole-"));
        if names == before
            && saved.is_some()
            && saved == newest(&names, "log-")
            && count(&names, "manifest") == 1
            && count(&names, "spare") == 1
            && !names.iter().any(|n| n.ends_with(".tmp"))
        {
            return names;
        }
        assert!(attempt < 500, "never settled: {names:?}");
        before = names;
        std::thread::sleep(Duration::from_millis(20));
    }
    unreachable!()
}

#[test]
fn logs_fill_up_and_are_replaced() {
    let dir = dir("rotate");
    let options = Options {
        log_size: 64 * 1024,
        ..Options::default()
    };
    let db: Engine<App> = Engine::open(&dir, options).unwrap();
    db.call(1, CREATE).unwrap();
    let first = db.call(2, DEBIT).unwrap();
    // Each alone in a block of its own, so some 15 to a log.
    for id in 3..1000 {
        assert!(matches!(db.call(id, DEBIT), Ok(Outcome::Done(_))));
    }
    assert!(db.stats().rotations > 40, "{:?}", db.stats());
    let names = settled(&dir);
    let stats = db.stats();
    assert!(stats.slices > 0 && stats.passes > 0, "{stats:?}");
    assert!(count(&names, "log-") <= 4, "logs kept: {names:?}");
    drop(db);
    for _ in 0..3 {
        let db: Engine<App> = Engine::open(&dir, options).unwrap();
        assert_eq!(balance(&db), 1_000_000 - 998);
        // Long gone from the logs, but not forgotten.
        assert_eq!(db.call(2, DEBIT), Ok(first.clone()));
        assert_eq!(db.call(2, CREATE), Ok(Outcome::IdConflict));
        assert_eq!(balance(&db), 1_000_000 - 998);
    }
}

/// After each closed log a share of the state is saved, and a share that is
/// missing or damaged is noticed.
#[test]
fn the_state_is_saved_a_share_at_a_time() {
    const ACCOUNTS: u64 = 2000;
    // A log takes 15 batches of a block each.
    const ROUNDS: u64 = 10;
    const DEBITS: u64 = ROUNDS * 15;
    let create = |account| Command::CreateAccount {
        account,
        balance: 1_000_000,
    };
    for (name, retry_window_ms) in [("share", None), ("share-window", Some(600_000))] {
        let dir = dir(name);
        let mut options = Options {
            log_size: 64 * 1024,
            snapshots: SnapshotPolicy {
                pass_logs: 4,
                chunk_rows: 100,
            },
            ..Options::default()
        };
        options.limits.retry_window_ms = retry_window_ms;
        let db: Engine<App> = Engine::open(&dir, options).unwrap();
        let (to, from) = completions();
        let made: Vec<u128> = (0..ACCOUNTS).map(|n| id_made(0, u128::from(n))).collect();
        for (account, &id) in (0..).zip(&made) {
            db.submit(id, create(account), account, to.clone()).unwrap();
        }
        for _ in &made {
            assert!(matches!(from.recv(), Ok((_, Outcome::Done(_)))));
        }
        let debit = id_made(0, 10_000);
        let first = db.call(debit, DEBIT).unwrap();
        assert_eq!(first, Outcome::Done(Reply::Balance(999_999)));
        for n in 1..DEBITS {
            db.call(id_made(0, 10_000 + u128::from(n)), DEBIT).unwrap();
            // So that the housekeeper has one log at a time to deal with.
            if n % 15 == 0 {
                std::thread::sleep(Duration::from_millis(30));
            }
        }
        let names = settled(&dir);
        let stats = db.stats();
        assert!(stats.passes >= 2, "{stats:?}");
        assert!(stats.replay_logs <= 6, "{stats:?}");
        let mut whole = Vec::new();
        db.read(|s| s.encode(&mut whole));
        drop(db);

        let size = |name: &String| fs::metadata(dir.join(name)).unwrap().len();
        let slices: Vec<&String> = names.iter().filter(|n| n.starts_with("slice-")).collect();
        let last = size(slices.last().expect("a slice"));
        println!(
            "{name}: {} bytes in all, last {last}: {slices:?}",
            whole.len()
        );
        assert!(slices.len() >= 2, "{names:?}");
        assert!(
            last * 2 < whole.len() as u64,
            "{last} bytes of {}",
            whole.len()
        );

        let reopen = || {
            let db: Engine<App> = Engine::open(&dir, options).unwrap();
            assert_eq!(balance(&db), 1_000_000 - DEBITS);
            db.read(|s| {
                assert_eq!(s.accounts.len() as u64, ACCOUNTS);
                assert_eq!(s.accounts[&(ACCOUNTS - 1)].balance, 1_000_000);
            });
            // Long gone from the logs, but not forgotten.
            assert_eq!(db.call(made[0], create(0)), Ok(Outcome::Done(Reply::Ok)));
            assert_eq!(db.call(made[0], DEBIT), Ok(Outcome::IdConflict));
            assert_eq!(db.call(debit, DEBIT), Ok(first.clone()));
            assert_eq!(balance(&db), 1_000_000 - DEBITS);
        };
        reopen();

        let names = files(&dir);
        let oldest = dir.join(
            names
                .iter()
                .find(|n| n.starts_with("slice-"))
                .expect("a slice"),
        );
        let good = fs::read(&oldest).unwrap();
        let mut bad = good.clone();
        bad[100] ^= 1;
        for (bytes, want) in [(None, "missing"), (Some(bad), "damaged")] {
            match &bytes {
                None => fs::remove_file(&oldest).unwrap(),
                Some(bytes) => fs::write(&oldest, bytes).unwrap(),
            }
            match Engine::<App>::open(&dir, options) {
                Err(OpenError::Corrupt(why)) => assert!(why.contains(want), "{why}"),
                Err(e) => panic!("unexpected error: {e}"),
                Ok(_) => panic!("opened with a share {want}"),
            }
        }
        fs::write(&oldest, &good).unwrap();
        reopen();
    }
}

#[test]
fn a_database_made_before_the_rename_refuses_to_open() {
    let dir = dir("renamed");
    let db = open(&dir);
    db.call(1, CREATE).unwrap();
    drop(db);
    let path = dir.join(FIRST_LOG);
    let mut log = fs::read(&path).unwrap();
    // The header as it was then: the old magic number, with its checksum.
    log[..8].copy_from_slice(b"somedb02");
    let crc = crc32c::crc32c(&log[..48]);
    log[48..52].copy_from_slice(&crc.to_le_bytes());
    fs::write(&path, &log).unwrap();
    match Engine::<App>::open(&dir, small()) {
        Err(OpenError::Corrupt(why)) => assert!(why.contains("earlier version"), "{why}"),
        Err(e) => panic!("unexpected error: {e}"),
        Ok(_) => panic!("opened a database in the old format"),
    }
}

#[test]
fn a_damaged_manifest_refuses_to_open() {
    let dir = dir("manifest");
    let options = Options {
        log_size: 16 * 1024,
        ..Options::default()
    };
    let db: Engine<App> = Engine::open(&dir, options).unwrap();
    db.call(1, CREATE).unwrap();
    for id in 2..20 {
        db.call(id, DEBIT).unwrap();
    }
    settled(&dir);
    drop(db);
    let path = dir.join("manifest");
    let good = fs::read(&path).unwrap();
    for at in [0, 8, 20, 45] {
        let mut bad = good.clone();
        bad[at] ^= 1;
        fs::write(&path, &bad).unwrap();
        match Engine::<App>::open(&dir, options) {
            Err(OpenError::Corrupt(why)) => println!("{why}"),
            Err(e) => panic!("unexpected error: {e}"),
            Ok(_) => panic!("opened with a damaged manifest"),
        }
    }
    // Without it there is nothing to start from.
    fs::remove_file(&path).unwrap();
    assert!(matches!(
        Engine::<App>::open(&dir, options),
        Err(OpenError::Corrupt(_))
    ));
    fs::write(&path, &good).unwrap();
    let db: Engine<App> = Engine::open(&dir, options).unwrap();
    assert_eq!(balance(&db), 1_000_000 - 18);
}

#[test]
fn a_database_with_snapshots_refuses_to_open() {
    let dir = dir("snapshots");
    drop(open(&dir));
    fs::write(dir.join("snapshot-0000000000000001"), [0; 64]).unwrap();
    match Engine::<App>::open(&dir, small()) {
        Err(OpenError::Corrupt(why)) => assert!(why.contains("earlier version"), "{why}"),
        Err(e) => panic!("unexpected error: {e}"),
        Ok(_) => panic!("opened a database in the old format"),
    }
}

/// A request ID made this many seconds ago (ahead of now, if negative).
fn id_made(seconds_ago: i64, n: u128) -> u128 {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    ((now - seconds_ago * 1000) as u128) << 80 | n
}

fn window(seconds: u64) -> Options {
    let mut options = Options {
        log_size: 64 * 1024,
        ..Options::default()
    };
    options.limits.retry_window_ms = Some(seconds * 1000);
    options
}

#[test]
fn old_request_ids_are_refused_and_forgotten() {
    let dir = dir("window");
    let db: Engine<App> = Engine::open(&dir, window(3600)).unwrap();
    // Made ten minutes ago: fine within an hour.
    db.call(id_made(600, 1), CREATE).unwrap();
    let old: Vec<u128> = (0..600).map(|n| id_made(600, 100 + n)).collect();
    for &id in &old {
        assert!(matches!(db.call(id, DEBIT), Ok(Outcome::Done(_))));
    }
    settled(&dir);
    // Closing waits for the housekeeper to finish what it is doing.
    drop(db);
    let names = files(&dir);
    let kept = count(&names, "ids-");
    assert!(kept > 20, "only {kept} ID files kept: {names:?}");
    assert!(count(&names, "log-") <= 4, "logs kept: {names:?}");

    // Now a window of one minute.
    let db: Engine<App> = Engine::open(&dir, window(60)).unwrap();
    assert_eq!(db.call(old[0], DEBIT), Ok(Outcome::KeyExpired));
    assert_eq!(db.call(old[599], DEBIT), Ok(Outcome::KeyExpired));
    assert_eq!(db.call(id_made(-3600, 2), DEBIT), Ok(Outcome::KeyTooNew));
    let recent = id_made(0, 3);
    let first = db.call(recent, DEBIT).unwrap();
    assert_eq!(first, Outcome::Done(Reply::Balance(999_399)));
    // Enough new logs for a horizon past the old IDs.
    for n in 0..50 {
        db.call(id_made(0, 1000 + n), DEBIT).unwrap();
    }
    settled(&dir);
    drop(db);
    let names = files(&dir);
    assert!(count(&names, "ids-") < 8, "old ID files remain: {names:?}");
    // The IDs are in ID files, not with the state.
    for name in names.iter().filter(|n| n.starts_with("slice-")) {
        let len = fs::metadata(dir.join(name)).unwrap().len();
        assert!(len <= 8192, "{name} is {len} bytes");
    }

    // A longer window again does not bring the forgotten ones back.
    for seconds in [60, 3600] {
        let db: Engine<App> = Engine::open(&dir, window(seconds)).unwrap();
        assert_eq!(db.call(old[0], DEBIT), Ok(Outcome::KeyExpired));
        assert_eq!(db.call(recent, DEBIT), Ok(first.clone()));
        assert_eq!(balance(&db), 999_349);
    }

    // Without a window, they would be applied a second time.
    let mut forever = window(60);
    forever.limits.retry_window_ms = None;
    match Engine::<App>::open(&dir, forever) {
        Err(OpenError::Settings(why)) => println!("{why}"),
        Err(e) => panic!("unexpected error: {e}"),
        Ok(_) => panic!("opened without a window"),
    }
}

#[test]
fn ids_carry_over_when_a_window_is_switched_on() {
    let dir = dir("switch");
    let mut forever = window(600);
    forever.limits.retry_window_ms = None;
    let db: Engine<App> = Engine::open(&dir, forever).unwrap();
    db.call(id_made(0, 1), CREATE).unwrap();
    let early = id_made(0, 2);
    let first = db.call(early, DEBIT).unwrap();
    for n in 0..120 {
        db.call(id_made(0, 100 + n), DEBIT).unwrap();
    }
    // The early ID is now only in an ID file: its log is gone.
    settled(&dir);
    drop(db);

    let db: Engine<App> = Engine::open(&dir, window(600)).unwrap();
    assert_eq!(db.call(early, DEBIT), Ok(first.clone()));
    let later = id_made(0, 3);
    let second = db.call(later, DEBIT).unwrap();
    for n in 0..120 {
        db.call(id_made(0, 1000 + n), DEBIT).unwrap();
    }
    settled(&dir);
    drop(db);

    let db: Engine<App> = Engine::open(&dir, window(600)).unwrap();
    assert_eq!(db.call(early, DEBIT), Ok(first));
    assert_eq!(db.call(later, DEBIT), Ok(second));
    assert_eq!(balance(&db), 1_000_000 - 242);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn commands_and_lookups_can_be_awaited() {
    // Nothing here may wait for ever.
    let limit = Duration::from_secs(30);
    tokio::time::timeout(limit, awaited()).await.expect("hung");
}

async fn awaited() {
    let dir = dir("async");
    let mut options = window(3600);
    let db: Engine<App> = Engine::open(&dir, options).unwrap();
    db.call_async(id_made(900, 1), CREATE).await.unwrap();
    // Submitted when called, whether or not anyone waits.
    let old = id_made(900, 2);
    drop(db.call_async(old, DEBIT));
    let reply = Reply::Balance(999_999);
    assert_eq!(db.lookup_async(old).await.unwrap(), Lookup::Done(reply));
    drop(db);

    options.limits.retry_window_ms = Some(600_000);
    options.limits.lookup_window_ms = Some(3_600_000);
    let db = std::sync::Arc::new(Engine::<App>::open(&dir, options).unwrap());
    let tasks: Vec<_> = (0..1000)
        .map(|n| {
            let db = db.clone();
            tokio::spawn(async move { db.call_async(id_made(0, 100 + n), DEBIT).await })
        })
        .collect();
    for task in tasks {
        let outcome = task.await.unwrap();
        assert!(matches!(outcome, Ok(Outcome::Done(_))), "{outcome:?}");
    }
    assert_eq!(db.call_async(old, DEBIT).await, Ok(Outcome::KeyExpired));
    // Expired: one is found in the files, and one was never applied.
    assert_eq!(db.lookup_async(old).await.unwrap(), Lookup::Done(reply));
    let never = db.lookups().lookup_async(id_made(900, 3)).await.unwrap();
    assert_eq!(never, Lookup::Never);
    let unused = db.lookup_async(id_made(0, 4)).await.unwrap();
    assert_eq!(unused, Lookup::NotYet);
    assert_eq!(balance(&db), 1_000_000 - 1001);
}

/// Without a window every ID is kept for ever. With one switched on, those
/// older than the lookup window are let go, and a lookup must not then say they
/// were never applied.
#[test]
fn lookups_from_before_a_window_are_unknown_not_never() {
    let dir = dir("switch-lookup");
    let mut forever = window(600);
    forever.limits.retry_window_ms = None;
    let db: Engine<App> = Engine::open(&dir, forever).unwrap();
    db.call(id_made(7200, 1), CREATE).unwrap();
    let ancient = id_made(7200, 2);
    db.call(ancient, DEBIT).unwrap();
    // Enough to fill the first log with IDs as old.
    for n in 0..40 {
        db.call(id_made(7200, 10 + n), DEBIT).unwrap();
    }
    let early = id_made(900, 3);
    let Ok(Outcome::Done(reply)) = db.call(early, DEBIT) else {
        panic!("refused")
    };
    for n in 0..120 {
        db.call(id_made(0, 100 + n), DEBIT).unwrap();
    }
    settled(&dir);
    drop(db);

    let mut options = window(600);
    options.limits.lookup_window_ms = Some(3_600_000);
    let db: Engine<App> = Engine::open(&dir, options).unwrap();
    assert_eq!(db.call(early, DEBIT), Ok(Outcome::KeyExpired));
    assert_eq!(db.call(ancient, DEBIT), Ok(Outcome::KeyExpired));
    // New logs, taken in with the window.
    for n in 0..120 {
        db.call(id_made(0, 1000 + n), DEBIT).unwrap();
    }
    settled(&dir);
    let check = |db: &Engine<App>| {
        assert_eq!(db.lookup(ancient).unwrap(), Lookup::Forgotten);
        assert_eq!(db.lookup(early).unwrap(), Lookup::Done(reply));
    };
    check(&db);
    drop(db);
    let db: Engine<App> = Engine::open(&dir, options).unwrap();
    check(&db);
    assert_eq!(balance(&db), 1_000_000 - 282);
}

#[test]
fn a_missing_or_damaged_id_file_refuses_to_open() {
    let dir = dir("idfile");
    let options = Options {
        log_size: 16 * 1024,
        ..window(600)
    };
    let db: Engine<App> = Engine::open(&dir, options).unwrap();
    db.call(id_made(0, 1), CREATE).unwrap();
    for n in 0..20 {
        db.call(id_made(0, 100 + n), DEBIT).unwrap();
    }
    settled(&dir);
    drop(db);

    // The last ID file whose log is not replayed.
    let saved = store::saved(&FileDir::open(&dir).unwrap()).unwrap();
    let from = saved.logs_from;
    assert!(from >= 2, "{saved:?}");
    let last = dir.join(format!("ids-{:016x}", from - 1));
    let good = fs::read(&last).unwrap();
    let mut flipped = good.clone();
    // In the first record, after the header.
    flipped[60] ^= 1;
    let mut header = good.clone();
    header[20] ^= 1;

    for bad in [None, Some(flipped), Some(header)] {
        match &bad {
            None => fs::remove_file(&last).unwrap(),
            Some(bytes) => fs::write(&last, bytes).unwrap(),
        }
        match Engine::<App>::open(&dir, options) {
            Err(OpenError::Corrupt(why)) => println!("{why}"),
            Err(e) => panic!("unexpected error: {e}"),
            Ok(_) => panic!("opened with a broken ID file"),
        }
    }
    fs::write(&last, &good).unwrap();
    let db: Engine<App> = Engine::open(&dir, options).unwrap();
    assert_eq!(balance(&db), 1_000_000 - 20);
}

#[test]
fn lookups_say_what_became_of_a_request() {
    let dir = dir("lookup");
    let options = |retry: u64, lookup: Option<u64>| {
        let mut options = Options {
            log_size: 16 * 1024,
            ..window(retry)
        };
        options.limits.lookup_window_ms = lookup.map(|s| s * 1000);
        options
    };
    // Three to a log. The first log's IDs were all made 15 minutes ago.
    let db: Engine<App> = Engine::open(&dir, options(3600, None)).unwrap();
    db.call(id_made(900, 1), CREATE).unwrap();
    let old = id_made(900, 2);
    let first = db.call(old, DEBIT).unwrap();
    db.call(id_made(900, 3), DEBIT).unwrap();
    for n in 0..20 {
        db.call(id_made(0, 100 + n), DEBIT).unwrap();
    }
    // In the newest log.
    let late = id_made(900, 4);
    let second = db.call(late, DEBIT).unwrap();
    let recent = id_made(0, 5);
    assert_eq!(db.lookup(recent).unwrap(), Lookup::NotYet);
    let Outcome::Done(reply) = first else {
        panic!("{first:?}")
    };
    assert_eq!(db.lookup(old).unwrap(), Lookup::Done(reply));
    settled(&dir);
    drop(db);

    // Now they can no longer be retried, but can still be looked up.
    let db: Engine<App> = Engine::open(&dir, options(600, Some(3600))).unwrap();
    assert_eq!(db.call(old, DEBIT), Ok(Outcome::KeyExpired));
    assert_eq!(db.lookup(old).unwrap(), Lookup::Done(reply));
    let Outcome::Done(late_reply) = second else {
        panic!("{second:?}")
    };
    assert_eq!(db.lookup(late).unwrap(), Lookup::Done(late_reply));
    assert_eq!(db.lookup(id_made(900, 6)).unwrap(), Lookup::Never);
    assert_eq!(db.lookup(recent).unwrap(), Lookup::NotYet);
    drop(db);

    // Kept only for the retry window: once a new log is taken in, they are
    // gone.
    let db: Engine<App> = Engine::open(&dir, options(600, None)).unwrap();
    for n in 0..20 {
        db.call(id_made(0, 200 + n), DEBIT).unwrap();
    }
    settled(&dir);
    assert_eq!(db.lookup(old).unwrap(), Lookup::Forgotten);
    assert_eq!(db.lookup(id_made(900, 6)).unwrap(), Lookup::Forgotten);
    assert_eq!(db.lookup(id_made(300, 7)).unwrap(), Lookup::NotYet);
    assert_eq!(db.lookup(recent).unwrap(), Lookup::NotYet);
}

#[test]
fn a_full_disk_refuses_changes_until_ids_expire() {
    let dir = dir("full");
    let mut options = Options {
        log_size: 16 * 1024,
        ..window(600)
    };
    options.limits.retry_window_ms = Some(2000);
    // Four logs that may be replayed and a spare, room for one more, a few
    // blocks of state and a manifest, and ten ID files of a block each.
    options.disk_limit = Some((64 + 16 + 16 + 20 + 40) * 1024);
    let db: Engine<App> = Engine::open(&dir, options).unwrap();
    db.call(id_made(0, 1), CREATE).unwrap();
    let mut accepted = None;
    let mut full = false;
    for n in 0..5000 {
        let id = id_made(0, 100 + n);
        match db.call(id, DEBIT).unwrap() {
            Outcome::Done(reply) => accepted = Some((id, reply)),
            Outcome::DiskFull => {
                full = true;
                break;
            }
            other => panic!("{other:?}"),
        }
    }
    assert!(full, "never full: {:?}", db.stats());
    let before = balance(&db);
    // What was accepted is still answered, and can be looked up.
    let (id, reply) = accepted.unwrap();
    assert_eq!(db.call(id, DEBIT), Ok(Outcome::Done(reply)));
    assert_eq!(db.lookup(id).unwrap(), Lookup::Done(reply));
    assert_eq!(balance(&db), before);

    // As the ID files expire, room comes back.
    for n in 0.. {
        std::thread::sleep(Duration::from_millis(200));
        match db.call(id_made(0, 10_000 + n), DEBIT).unwrap() {
            Outcome::Done(_) => break,
            Outcome::DiskFull => assert!(n < 50, "still full: {:?}", db.stats()),
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(balance(&db), before - 1);
    assert!(!db.stats().full);
}

#[test]
fn capacity_limits_refuse_growth_and_still_answer_retries() {
    let account = |account| Command::CreateAccount {
        account,
        balance: 10,
    };
    let limited = |max_rows, max_request_ids| Options {
        limits: Limits {
            max_rows,
            max_request_ids,
            ..Limits::default()
        },
        ..small()
    };
    let done = Ok(Outcome::Done(Reply::Ok));

    let dir = dir("capacity");
    let db: Engine<App> = Engine::open(&dir, limited(Some(2), None)).unwrap();
    assert_eq!(db.call(1, account(1)), done);
    assert_eq!(db.call(2, account(2)), done);
    assert_eq!(db.call(3, account(3)), Ok(Outcome::TooManyRows));
    // A change that adds no rows is taken.
    assert_eq!(db.call(4, DEBIT), Ok(Outcome::Done(Reply::Balance(9))));
    // The refusal was not stored: the retry is judged again.
    assert_eq!(db.lookup(3).unwrap(), Lookup::NotYet);
    assert_eq!(db.call(3, account(3)), Ok(Outcome::TooManyRows));
    assert_eq!(db.call(1, account(1)), done);
    drop(db);

    // A lower limit keeps what is there, and only refuses growth.
    let db: Engine<App> = Engine::open(&dir, limited(Some(1), None)).unwrap();
    assert_eq!(db.read(|s| s.accounts.len()), 2);
    assert_eq!(db.call(5, DEBIT), Ok(Outcome::Done(Reply::Balance(8))));
    assert_eq!(db.call(3, account(3)), Ok(Outcome::TooManyRows));
    drop(db);

    // IDs 1, 2, 4 and 5 are on record, more than the limit of 2 allows.
    let db: Engine<App> = Engine::open(&dir, limited(None, Some(2))).unwrap();
    assert_eq!(db.call(6, DEBIT), Ok(Outcome::TooManyIds));
    assert_eq!(db.call(1, account(1)), done);
    drop(db);

    let dir = self::dir("capacity-ids");
    let db: Engine<App> = Engine::open(&dir, limited(None, Some(2))).unwrap();
    assert_eq!(db.call(1, account(1)), done);
    assert_eq!(db.call(2, account(2)), done);
    assert_eq!(db.call(3, account(3)), Ok(Outcome::TooManyIds));
    assert_eq!(db.call(1, account(1)), done);
    assert_eq!(db.call(1, account(2)), Ok(Outcome::IdConflict));
    // A command the program refuses is still told why.
    assert_eq!(db.call(4, account(1)), Ok(Outcome::Rejected(Reply::Exists)));
    assert_eq!(db.read(|s| s.accounts.len()), 2);
}

/// Writes `batches` batches of one change each: batch n is in block n.
fn one_per_block(dir: &Path, batches: u128) {
    let db = open(dir);
    db.call(1, CREATE).unwrap();
    for i in 1..batches {
        db.call(1 + i, DEBIT).unwrap();
    }
}

fn damage(dir: &Path, block: u64) {
    let file = OpenOptions::new()
        .write(true)
        .open(dir.join(FIRST_LOG))
        .unwrap();
    file.write_all_at(b"damage", block * BLOCK as u64 + 50)
        .unwrap();
}

#[test]
fn damage_in_the_middle_refuses_to_open() {
    let dir = dir("corrupt");
    one_per_block(&dir, 5);
    damage(&dir, 2);
    let before = fs::read(dir.join(FIRST_LOG)).unwrap();
    match Engine::<App>::open(&dir, small()) {
        Err(OpenError::Corrupt(why)) => println!("{why}"),
        Err(e) => panic!("unexpected error: {e}"),
        Ok(_) => panic!("opened a damaged log"),
    }
    assert_eq!(fs::read(dir.join(FIRST_LOG)).unwrap(), before, "changed");
}

#[test]
fn the_second_copy_stands_in_for_a_damaged_batch() {
    let dir = dir("copy");
    one_per_block(&dir, 3);
    drop(open(&dir)); // block 4 now repeats batch 3
    damage(&dir, 3);
    let db = open(&dir);
    assert_eq!(balance(&db), 999_998);
    db.call(100, DEBIT).unwrap();
    drop(db);
    assert_eq!(balance(&open(&dir)), 999_997);
}

#[test]
fn damage_to_the_only_copy_of_the_last_batch_looks_like_a_torn_write() {
    let dir = dir("last");
    one_per_block(&dir, 3);
    damage(&dir, 3);
    // A known limit of keeping one copy: the last change is dropped.
    assert_eq!(balance(&open(&dir)), 999_999);
}

#[test]
fn replies_wait_for_what_they_depend_on() {
    let Opened {
        mut writer,
        mut publisher,
        mut store,
    } = core::open::<App, &str, _>(
        FakeDir::new(1),
        1 << 20,
        Limits::default(),
        Faults::default(),
    )
    .unwrap();
    writer.submit("create", 1, &CREATE, 0).unwrap();
    // Refused only because of a change that is not on disk yet.
    writer.submit("again", 2, &CREATE, 0).unwrap();
    writer.submit("retry", 1, &CREATE, 0).unwrap();
    writer.submit("conflict", 1, &DEBIT, 0).unwrap();
    assert_eq!(publisher.seq(), 0);

    let mut released = Vec::new();
    let batch = writer.take_batch().unwrap();
    core::commit(
        &mut store,
        batch,
        Faults::default(),
        &mut |changes, seq| publisher.publish(changes, seq),
        &mut |token, outcome| released.push((token, outcome)),
    )
    .unwrap();
    assert_eq!(publisher.seq(), 1);
    assert_eq!(
        released,
        [
            ("create", Outcome::Done(Reply::Ok)),
            ("again", Outcome::Rejected(Reply::Exists)),
            ("retry", Outcome::Done(Reply::Ok)),
            ("conflict", Outcome::IdConflict),
        ]
    );
}

#[test]
fn a_disk_failure_stops_the_engine() {
    let disk = FakeDir::new(1);
    let db: Engine<App> = Engine::start(disk.clone(), small()).unwrap();
    db.call(1, CREATE).unwrap();
    // Wait for the spare, so that the housekeeper is idle.
    while !dimedb::disk::Dir::list(&disk)
        .unwrap()
        .contains(&"spare".to_string())
    {
        std::thread::sleep(Duration::from_millis(1));
    }
    disk.machine().fail_per_mille = 1000;
    assert_eq!(db.call(2, DEBIT), Ok(Outcome::Unknown));
    disk.machine().fail_per_mille = 0;
    // The disk works again, but the engine does not trust it.
    assert_eq!(db.call(3, DEBIT), Err(Stopped));
    assert_eq!(balance(&db), 1_000_000);
}

#[test]
fn decoding_noise_never_panics() {
    let mut rng = Rng(99);
    for _ in 0..200_000 {
        let len = rng.below(120) as usize;
        let bytes: Vec<u8> = (0..len)
            .map(|_| {
                // Small values reach further into the decoder.
                let b = rng.next() as u8;
                if rng.chance(50) { b % 12 } else { b }
            })
            .collect();
        let _ = log::decode_entry::<App>(&mut Reader::new(&bytes));
        let _ = Write::decode(&mut Reader::new(&bytes));
        let _ = Reply::decode(&mut Reader::new(&bytes));
        let _ = State::decode(&mut Reader::new(&bytes));
        let _ = Command::decode(&mut Reader::new(&bytes));
    }
    // A whole log of noise behind a good header, or in place of one.
    for seed in 0..300 {
        let mut rng = Rng(seed);
        let header = log::header(7, 0, 1, 64 * 1024, 16 * 1024, App::VERSION);
        let mut noise: Vec<u8> = (0..64 * 1024).map(|_| rng.next() as u8).collect();
        if rng.chance(90) {
            noise[..BLOCK].copy_from_slice(&header);
        }
        // Plausible frame starts, so the length checks get exercised.
        for block in 1..16 {
            if rng.chance(50) {
                let at = block * BLOCK;
                noise[at..at + 4].copy_from_slice(b"btch");
                noise[at + 4..at + 12].copy_from_slice(&7u64.to_le_bytes());
            }
        }
        let disk = FakeDir::new(seed);
        disk.plant(FIRST_LOG, &noise);
        let limits = Limits {
            retry_window_ms: rng.chance(50).then(|| rng.below(10_000)),
            ..Limits::default()
        };
        let _ = core::open::<App, (), _>(disk, 64 * 1024, limits, Faults::default());
    }
    // Noise in a saved database's manifest or in one of its slices, with right
    // checksums more often than not, to get past them.
    for seed in 0..3000 {
        let mut rng = Rng(seed);
        let disk = FakeDir::new(seed);
        let limits = Limits {
            retry_window_ms: rng.chance(50).then(|| 1000 + rng.below(10_000)),
            ..Limits::default()
        };
        let mut db =
            core::open::<App, (), _>(disk.clone(), 16 * 1024, limits, Faults::default()).unwrap();
        commit_one(&mut db, 1, CREATE);
        for id in 0..rng.below(6) {
            commit_one(&mut db, 2 + u128::from(id), DEBIT);
            save_by_hand(&mut db, &disk, &limits);
        }
        save_by_hand(&mut db, &disk, &limits);
        drop(db);
        let manifest = read_all(&disk, "manifest");
        let files = store::saved(&disk).unwrap().files;
        let name = match rng.below(2) {
            0 => "manifest".to_string(),
            _ => files[rng.below(files.len() as u64) as usize].clone(),
        };
        let mut bytes = read_all(&disk, &name);
        let end = 16 + u64::from_le_bytes(bytes[8..16].try_into().unwrap()) as usize;
        let old = bytes[end..end + 4].to_vec();
        for _ in 0..1 + rng.below(6) {
            let at = rng.below(end as u64) as usize;
            bytes[at] = match rng.chance(60) {
                true => rng.below(12) as u8,
                false => rng.next() as u8,
            };
        }
        if rng.chance(90) {
            let end = 16 + u64::from_le_bytes(bytes[8..16].try_into().unwrap()) as usize;
            if let Some(end) = (end < bytes.len() - 4).then_some(end) {
                let crc = crc32c::crc32c(&bytes[..end]).to_le_bytes();
                bytes[end..end + 4].copy_from_slice(&crc);
                // The manifest says what checksum a slice has.
                let mut listed = manifest.clone();
                let stop = 16 + u64::from_le_bytes(listed[8..16].try_into().unwrap()) as usize;
                if let Some(at) = listed[..stop].windows(4).position(|w| w == old)
                    && name != "manifest"
                {
                    listed[at..at + 4].copy_from_slice(&crc);
                    let sum = crc32c::crc32c(&listed[..stop]).to_le_bytes();
                    listed[stop..stop + 4].copy_from_slice(&sum);
                    disk.plant("manifest", &listed);
                }
            }
        }
        disk.plant(&name, &bytes);
        let _ = core::open::<App, (), _>(disk, 16 * 1024, limits, Faults::default());
    }
}

/// All of a file.
fn read_all(disk: &FakeDir, name: &str) -> Vec<u8> {
    let mut file = Dir::open(disk, name).unwrap();
    let len = dimedb::disk::Disk::len(&mut file).unwrap();
    let mut bytes = vec![0; len as usize];
    dimedb::disk::Disk::read_at(&mut file, 0, &mut bytes).unwrap();
    bytes
}

/// What the housekeeper does once a log is closed: a share of the state saved,
/// and what that makes unnecessary removed.
fn save_by_hand<P: Program>(db: &mut Opened<P, (), FakeDir>, disk: &FakeDir, limits: &Limits) {
    db.store.rotate(db.writer.last_seq() + 1).unwrap();
    let generation = db.store.generation();
    let policy = SnapshotPolicy {
        pass_logs: 2,
        chunk_rows: 1,
    };
    let mut slicer = store::Slicer::<P>::start(disk, generation, policy, false, Faults::default())
        .unwrap()
        .expect("a step");
    while !slicer.step(db.publisher.state(), db.publisher.seq()) {}
    let times = Times {
        now_ms: db.writer.now_ms(),
        horizon: db.writer.horizon(),
    };
    slicer.finish(disk, limits, times).unwrap();
    store::prune(disk, Faults::default(), &mut |_| {}).unwrap();
}

/// A power cut can leave the last block of a file only partly there, with an
/// old frame in the part that is. Growing the file must not bring it into view.
#[test]
fn recovery_clears_a_partial_last_block() {
    const CAPACITY: u64 = 16 * 1024;
    let disk = FakeDir::new(1);
    // One batch in the first block after the header.
    let open = || {
        core::open::<App, (), _>(disk.clone(), CAPACITY, Limits::default(), Faults::default())
            .unwrap()
    };
    let Opened {
        mut writer,
        mut publisher,
        mut store,
    } = open();
    writer.submit((), 1, &CREATE, 0).unwrap();
    core::commit(
        &mut store,
        writer.take_batch().unwrap(),
        Faults::default(),
        &mut |changes, seq| publisher.publish(changes, seq),
        &mut |(), _| {},
    )
    .unwrap();

    let mut file = dimedb::disk::Dir::open(&disk, FIRST_LOG).unwrap();
    let mut bytes = vec![0; CAPACITY as usize];
    dimedb::disk::Disk::read_at(&mut file, 0, &mut bytes).unwrap();
    // Past the end of the file: most of a block, starting with an old frame.
    let old = bytes[BLOCK..2 * BLOCK].to_vec();
    bytes.extend_from_slice(&old[..7 * 512]);
    disk.plant(FIRST_LOG, &bytes);
    drop(open());
    let mut file = dimedb::disk::Dir::open(&disk, FIRST_LOG).unwrap();
    let len = dimedb::disk::Disk::len(&mut file).unwrap();
    assert!(len.is_multiple_of(BLOCK as u64));
    let mut tail = vec![0; (len - CAPACITY) as usize];
    dimedb::disk::Disk::read_at(&mut file, CAPACITY, &mut tail).unwrap();
    assert!(tail.iter().all(|&b| b == 0), "the old frame is still there");
}

/// Recovery makes writes in the order of their rows, and of those to one row
/// the last is enough. Either comes to the same as making them as they were
/// made, whatever the rules wrote.
#[test]
fn the_last_write_to_each_row_is_enough() {
    fn run(state: &mut State, command: Command, now_ms: u64, writes: &mut Vec<Write>) {
        if let Verdict::Accept(made, _) = App::check(state, &command, now_ms) {
            for write in &made {
                state.apply(write);
            }
            writes.extend(made);
        }
    }

    /// Makes the writes sorted by row, all of them or only the last to each.
    fn by_row(start: &State, writes: &[Write], last_only: bool) -> State {
        let mut sorted: Vec<&Write> = writes.iter().collect();
        sorted.sort_by(|a, b| State::order(a, b));
        let mut state = start.clone();
        for (i, write) in sorted.iter().enumerate() {
            let next = sorted.get(i + 1);
            let last = next.is_none_or(|next| State::order(write, next).is_ne());
            if last || !last_only {
                state.apply(write);
            }
        }
        state
    }

    for seed in 0..10 {
        let mut rng = Rng(seed);
        let mut state = State::default();
        let mut writes = Vec::new();
        run(
            &mut state,
            Command::CreateSeats { count: 20 },
            0,
            &mut writes,
        );
        for account in 0..8 {
            let create = Command::CreateAccount {
                account,
                balance: 1000,
            };
            run(&mut state, create, 0, &mut writes);
        }

        let start = state.clone();
        writes.clear();
        // The state before every 500th command, and the writes made by then.
        let mut marks = Vec::new();
        let mut now_ms = 0;
        for i in 0..5000 {
            if i % 500 == 0 {
                marks.push((state.clone(), writes.len()));
            }
            now_ms += rng.below(21);
            let seat = rng.below(20);
            let buyer = rng.below(5);
            let account = rng.below(12);
            let amount = rng.below(50);
            let command = match rng.below(7) {
                0 => Command::Reserve {
                    seat,
                    buyer,
                    hold_ms: 1 + rng.below(49),
                },
                1 => Command::Confirm { seat, buyer },
                2 => Command::Cancel { seat, buyer },
                3 => Command::Debit { account, amount },
                4 => Command::Credit { account, amount },
                5 => Command::Fee {
                    account,
                    per_million: 1 + rng.below(100_000),
                },
                _ => Command::CreateAccount {
                    account,
                    balance: amount,
                },
            };
            run(&mut state, command, now_ms, &mut writes);
        }

        marks.push((start, 0));
        for (from, at) in marks {
            for last_only in [false, true] {
                assert_eq!(
                    by_row(&from, &writes[at..], last_only),
                    state,
                    "seed {seed}, from write {at}, last only: {last_only}"
                );
            }
        }
        // Read back, the index of buyers is as it was.
        let read = State::decode(&mut Reader::new(&encoded(&state))).unwrap();
        for buyer in 0..5 {
            let seats = |s: &State| {
                s.seats
                    .find(&buyer)
                    .map(|(&n, &seat)| (n, seat))
                    .collect::<Vec<_>>()
            };
            assert_eq!(seats(&read), seats(&state), "seed {seed}, buyer {buyer}");
        }
    }
}

fn encoded(value: &impl Encode) -> Vec<u8> {
    let mut out = Vec::new();
    value.encode(&mut out);
    out
}

/// Numbers, as stored.
fn u64s(fields: &[u64]) -> Vec<u8> {
    let mut out = Vec::new();
    for &field in fields {
        put_u64(&mut out, field);
    }
    out
}

/// A tag, then numbers.
fn tagged(tag: u8, fields: &[u64]) -> Vec<u8> {
    let mut out = Vec::new();
    put_u8(&mut out, tag);
    out.extend(u64s(fields));
    out
}

/// The example application's format, byte for byte: a change to it shows up
/// here before it reaches a database.
#[test]
fn the_format_is_pinned() {
    let commands = [
        (Command::CreateSeats { count: 3 }, tagged(1, &[3])),
        (CREATE, tagged(2, &[1, 1_000_000])),
        (
            Command::Reserve {
                seat: 4,
                buyer: 5,
                hold_ms: 6,
            },
            tagged(3, &[4, 5, 6]),
        ),
        (Command::Confirm { seat: 1, buyer: 2 }, tagged(4, &[1, 2])),
        (Command::Cancel { seat: 1, buyer: 2 }, tagged(5, &[1, 2])),
        (DEBIT, tagged(6, &[1, 1])),
        (
            Command::Credit {
                account: 7,
                amount: 8,
            },
            tagged(7, &[7, 8]),
        ),
        (
            Command::Fee {
                account: 7,
                per_million: 9,
            },
            tagged(8, &[7, 9]),
        ),
    ];
    for (command, bytes) in commands {
        assert_eq!(encoded(&command), bytes, "{command:?}");
    }
    let now = Account {
        balance: 3,
        credited: 5,
        debited: 2,
    };
    // The table's tag, then the row's: 1 to put it, 2 to delete it.
    let writes = [
        (
            Write::SeatCount(Row::Put((), 3)),
            [vec![1], tagged(1, &[3])].concat(),
        ),
        (
            Write::Seats(Row::Put(
                4,
                Seat::Held {
                    buyer: 5,
                    until_ms: 6,
                },
            )),
            [vec![2], tagged(1, &[4]), tagged(1, &[5, 6])].concat(),
        ),
        (
            Write::Seats(Row::Put(4, Seat::Sold { buyer: 5 })),
            [vec![2], tagged(1, &[4]), tagged(2, &[5])].concat(),
        ),
        (
            Write::Seats(Row::Delete(4)),
            [vec![2], tagged(2, &[4])].concat(),
        ),
        (
            Write::Accounts(Row::Put(7, now)),
            [vec![3], tagged(1, &[7, 3, 5, 2])].concat(),
        ),
    ];
    for (write, bytes) in writes {
        assert_eq!(encoded(&write), bytes, "{write:?}");
        assert_eq!(Write::decode(&mut Reader::new(&bytes)), Some(write));
    }
    let replies = [
        (Reply::Ok, tagged(1, &[])),
        (Reply::Held { until_ms: 6 }, tagged(2, &[6])),
        (Reply::Balance(3), tagged(3, &[3])),
        (Reply::NoSuchSeat, tagged(4, &[])),
        (Reply::Taken, tagged(5, &[])),
        (Reply::TooManySeats, tagged(6, &[])),
        (Reply::NotHolder, tagged(7, &[])),
        (Reply::NoSuchAccount, tagged(8, &[])),
        (Reply::Insufficient { balance: 3 }, tagged(9, &[3])),
        (Reply::Exists, tagged(10, &[])),
        (Reply::Invalid, tagged(11, &[])),
    ];
    for (reply, bytes) in replies {
        assert_eq!(encoded(&reply), bytes, "{reply:?}");
        assert_eq!(Reply::decode(&mut Reader::new(&bytes)), Some(reply));
    }

    let mut state = State::default();
    for write in [
        Write::SeatCount(Row::Put((), 3)),
        Write::Seats(Row::Put(
            0,
            Seat::Held {
                buyer: 5,
                until_ms: 6,
            },
        )),
        Write::Seats(Row::Put(2, Seat::Sold { buyer: 4 })),
        Write::Accounts(Row::Put(7, now)),
    ] {
        state.apply(&write);
    }
    // How many tables, then each: its tag, its count of rows, and the rows.
    let bytes = [
        vec![3],
        vec![1],
        u64s(&[1, 3]),
        vec![2],
        u64s(&[2, 0]),
        tagged(1, &[5, 6]),
        u64s(&[2]),
        tagged(2, &[4]),
        vec![3],
        u64s(&[1, 7, 3, 5, 2]),
    ]
    .concat();
    assert_eq!(encoded(&state), bytes);
    // The index of buyers, which is not stored, comes back too.
    let read = State::decode(&mut Reader::new(&bytes)).unwrap();
    assert_eq!(read, state);
    assert_eq!(read.live_seats(5, 0), 1);
    assert_eq!(read.live_seats(4, 0), 1);

    // Version 1 stored every seat, free ones too, then the accounts.
    let old = [
        u64s(&[3]),
        tagged(1, &[5, 6]),
        tagged(0, &[]),
        tagged(2, &[4]),
        u64s(&[1, 7, 3, 5, 2]),
    ]
    .concat();
    let upgraded = App::upgrade_state(1, &mut Reader::new(&old)).unwrap();
    assert_eq!(upgraded, state);
    assert_eq!(upgraded.live_seats(5, 0), 1);
    assert_eq!(App::upgrade_state(3, &mut Reader::new(&old)), None);
}

/// One table, then another added, declared before it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Tables)]
#[dimedb(writes = BeforeWrite)]
struct Before {
    #[dimedb(table = 1)]
    names: Table<u64, String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Tables)]
#[dimedb(writes = AfterWrite)]
struct After {
    #[dimedb(table = 2)]
    counts: Table<String, u64>,
    #[dimedb(table = 1)]
    names: Table<u64, String>,
}

#[test]
fn a_table_can_be_added_without_a_new_version() {
    let mut before = Before::default();
    let write = BeforeWrite::Names(Row::Put(7, "seven".into()));
    before.apply(&write);
    let after = After::decode(&mut Reader::new(&encoded(&before))).unwrap();
    assert_eq!(after.names, before.names);
    assert!(after.counts.is_empty());
    // An earlier version's writes read the same.
    let read = AfterWrite::decode(&mut Reader::new(&encoded(&write)));
    assert_eq!(read, Some(AfterWrite::Names(Row::Put(7, "seven".into()))));

    // A table that is not known is refused, not dropped.
    let mut after = after;
    after.apply(&AfterWrite::Counts(Row::Put("seven".into(), 7)));
    assert_eq!(Before::decode(&mut Reader::new(&encoded(&after))), None);
    let write = encoded(&AfterWrite::Counts(Row::Delete("seven".into())));
    assert_eq!(BeforeWrite::decode(&mut Reader::new(&write)), None);
    // As is a table twice.
    let twice = [
        vec![2],
        encoded(&before)[1..].to_vec(),
        encoded(&before)[1..].to_vec(),
    ]
    .concat();
    assert_eq!(Before::decode(&mut Reader::new(&twice)), None);
}

fn random_write(rng: &mut Rng) -> Write {
    let key = rng.below(24);
    let seat = Seat::Held {
        buyer: rng.below(4),
        until_ms: rng.below(100),
    };
    let account = Account {
        balance: rng.below(100),
        credited: rng.below(100),
        debited: rng.below(100),
    };
    match rng.below(7) {
        0 => Write::SeatCount(Row::Put((), rng.below(100))),
        1 | 2 => Write::Seats(Row::Put(key, seat)),
        3 => Write::Seats(Row::Delete(key)),
        4 | 5 => Write::Accounts(Row::Put(key, account)),
        _ => Write::Accounts(Row::Delete(key)),
    }
}

/// Rows copied a few at a time while writes go on are put right by making
/// every write since the copy began again.
#[test]
fn a_copy_taken_while_writing_is_put_right_by_the_writes_since() {
    for seed in 0..2000 {
        let mut rng = Rng(seed);
        let mut state = State::default();
        for _ in 0..rng.below(80) {
            state.apply(&random_write(&mut rng));
        }
        let mut copy = State::default();
        let mut since = Vec::new();
        for &table in State::TAGS {
            let mut after: Option<Vec<u8>> = None;
            loop {
                let max = 1 + rng.below(4) as usize;
                let mut bytes = Vec::new();
                let chunk = state
                    .copy_rows(table, after.as_deref(), max, &mut bytes)
                    .unwrap();
                assert!(chunk.rows <= max);
                let mut input = Reader::new(&bytes);
                copy.load_rows(table, chunk.rows as u64, &mut input)
                    .unwrap();
                assert!(input.is_empty());
                if let (Some(after), Some(last)) = (&after, &chunk.last) {
                    let order = State::key_cmp(table, after, last);
                    assert_eq!(order, Some(std::cmp::Ordering::Less));
                }
                after = chunk.last.or(after);
                for _ in 0..rng.below(4) {
                    let write = random_write(&mut rng);
                    state.apply(&write);
                    since.push(write);
                }
                if chunk.end {
                    break;
                }
            }
        }
        for write in &since {
            copy.apply(write);
        }
        assert_eq!(copy, state, "seed {seed}");
        for buyer in 0..4 {
            let held = |s: &State| s.seats.find(&buyer).map(|(&k, _)| k).collect::<Vec<_>>();
            assert_eq!(held(&copy), held(&state), "seed {seed}, buyer {buyer}");
        }
    }
    assert_eq!(
        State::default().copy_rows(9, None, 1, &mut Vec::new()),
        None
    );
}

/// Shapes the example application does not use.
#[derive(Debug, Clone, PartialEq, Encode, Decode)]
struct Everything<T> {
    flag: bool,
    small: i16,
    name: String,
    maybe: Option<T>,
    list: Vec<(u8, T)>,
    keyed: std::collections::BTreeMap<u32, std::collections::BTreeSet<u64>>,
    unit: Nothing,
    wrapped: Wrapped,
}

#[derive(Debug, Clone, PartialEq, Encode, Decode)]
struct Nothing;

#[derive(Debug, Clone, PartialEq, Encode, Decode)]
enum Wrapped {
    #[dimedb(tag = 200)]
    One(Box<u64>),
    #[dimedb(tag = 7)]
    None,
}

#[test]
fn derived_encodings_read_back_and_refuse_nonsense() {
    let value = Everything {
        flag: true,
        small: -3,
        name: "dimé".into(),
        maybe: Some(9u32),
        list: vec![(1, 2), (3, 4)],
        keyed: [(5, [6, 7].into())].into(),
        unit: Nothing,
        wrapped: Wrapped::One(Box::new(8)),
    };
    let bytes = encoded(&value);
    let mut input = Reader::new(&bytes);
    assert_eq!(Everything::decode(&mut input), Some(value.clone()));
    assert!(input.is_empty());
    // Every shorter prefix is refused.
    for end in 0..bytes.len() {
        assert_eq!(
            Everything::<u32>::decode(&mut Reader::new(&bytes[..end])),
            None
        );
    }
    assert_eq!(encoded(&Wrapped::None), [7]);
    assert_eq!(Wrapped::decode(&mut Reader::new(&[8])), None);
    assert_eq!(bool::decode(&mut Reader::new(&[2])), None);
    // A count larger than the bytes left is refused before anything is
    // allocated for it.
    let mut huge = Vec::new();
    put_u64(&mut huge, u64::MAX);
    assert_eq!(Vec::<u8>::decode(&mut Reader::new(&huge)), None);
    assert_eq!(String::decode(&mut Reader::new(&huge)), None);
    // A key twice is not something encoding writes.
    let mut twice = Vec::new();
    put_u64(&mut twice, 2);
    put_u8(&mut twice, 1);
    put_u8(&mut twice, 1);
    let set = std::collections::BTreeSet::<u8>::decode(&mut Reader::new(&twice));
    assert_eq!(set, None);
}

/// A directory that holds back the saving of the state while told to.
#[derive(Clone)]
struct Held {
    inner: FileDir,
    hold: Arc<AtomicBool>,
    /// Once let go, saving it panics.
    panics: bool,
}

impl Dir for Held {
    type File = FileDisk;

    fn create(&self, name: &str) -> std::io::Result<FileDisk> {
        if name == "slice.tmp" {
            while self.hold.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_millis(1));
            }
            assert!(!self.panics, "the panic this test is about");
        }
        self.inner.create(name)
    }

    fn open(&self, name: &str) -> std::io::Result<FileDisk> {
        self.inner.open(name)
    }

    fn rename(&self, from: &str, to: &str) -> std::io::Result<()> {
        self.inner.rename(from, to)
    }

    fn remove(&self, name: &str) -> std::io::Result<()> {
        self.inner.remove(name)
    }

    fn list(&self) -> std::io::Result<Vec<String>> {
        self.inner.list()
    }

    fn sync(&self) -> std::io::Result<()> {
        self.inner.sync()
    }

    fn new_id(&self) -> std::io::Result<u64> {
        self.inner.new_id()
    }
}

/// A database with small logs, whose housekeeper is held back, and which lets
/// 2 closed logs wait for it.
fn held(path: &Path, panics: bool) -> (Engine<App>, Arc<AtomicBool>) {
    let hold = Arc::new(AtomicBool::new(true));
    let dir = Held {
        inner: FileDir::open(path).unwrap(),
        hold: hold.clone(),
        panics,
    };
    let options = Options {
        log_size: 16 * 1024,
        max_pending_logs: Some(2),
        ..Options::default()
    };
    (Engine::start(dir, options).expect("open"), hold)
}

/// Waits up to 10 s for `done`, and says whether it came.
fn soon(done: impl Fn() -> bool) -> bool {
    let begin = Instant::now();
    while !done() && begin.elapsed() < Duration::from_secs(10) {
        std::thread::sleep(Duration::from_millis(1));
    }
    done()
}

#[test]
fn writers_wait_for_a_housekeeper_that_falls_behind() {
    let path = dir("behind");
    let (db, hold) = held(&path, false);
    db.call(1, CREATE).unwrap();
    let (to, from) = completions();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            for i in 0..20_000 {
                db.submit(10 + i, DEBIT, i as u64, to.clone()).unwrap();
            }
        });
        let stalled = soon(|| db.stats().stalls >= 1);
        let before = db.stats().rotations;
        std::thread::sleep(Duration::from_millis(200));
        let after = db.stats().rotations;
        // Let go before anything can fail, or the test would never end.
        hold.store(false, Ordering::Relaxed);
        assert!(stalled, "no writer was held up");
        assert_eq!(before, after, "logs went on being closed");
    });
    drop(db);
    drop(to);
    let replies: Vec<_> = from.iter().collect();
    assert_eq!(replies.len(), 20_000);
    assert!(replies.iter().all(|(_, o)| matches!(o, Outcome::Done(_))));
    assert_eq!(balance(&open(&path)), 980_000);
}

#[test]
fn a_panic_saving_the_state_releases_waiting_writers() {
    let (db, hold) = held(&dir("panic"), true);
    let db = Arc::new(db);
    db.call(1, CREATE).unwrap();
    let writer = {
        let db = db.clone();
        std::thread::spawn(move || {
            let (to, _from) = completions();
            (0..100_000).any(|i| db.submit(10 + i, DEBIT, 0, to.clone()) == Err(Stopped))
        })
    };
    let stalled = soon(|| db.stats().stalls >= 1);
    hold.store(false, Ordering::Relaxed);
    assert!(stalled, "no writer was held up");
    assert!(soon(|| writer.is_finished()), "the writer is still waiting");
    assert!(writer.join().unwrap(), "the writer was never refused");
    assert!(db.is_stopped());
}

/// Saving the state costs each log a share, so writers are not held up for long
/// and what a recovery replays stays bounded.
#[test]
fn saving_the_state_keeps_up_with_writers() {
    const ACCOUNTS: u64 = 20_000;
    const DEBITS: u64 = 200_000;
    let dir = dir("keeps-up");
    let options = Options {
        log_size: 1 << 20,
        ..Options::default()
    };
    let db: Engine<App> = Engine::open(&dir, options).unwrap();
    let (to, from) = completions();
    for account in 0..ACCOUNTS {
        let create = Command::CreateAccount {
            account,
            balance: 1_000_000,
        };
        db.submit(u128::from(account), create, account, to.clone())
            .unwrap();
    }
    for n in 0..DEBITS {
        let id = u128::from(ACCOUNTS + n);
        db.submit(id, DEBIT, n, to.clone()).unwrap();
    }
    for _ in 0..ACCOUNTS + DEBITS {
        assert!(matches!(from.recv(), Ok((_, Outcome::Done(_)))));
    }
    settled(&dir);
    let stats = db.stats();
    println!("{stats:?}");
    assert!(stats.passes >= 1, "{stats:?}");
    // A pass of two logs, the logs that may wait, and room to spare.
    assert!(stats.replay_logs <= 8, "{stats:?}");
    assert!(
        stats.stalled_ms < 1000 * stats.stalls.max(1),
        "a long wait: {stats:?}"
    );
    drop(db);
    let db: Engine<App> = Engine::open(&dir, options).unwrap();
    assert_eq!(balance(&db), 1_000_000 - DEBITS);
}

/// Rows that come and go in key order, as in a queue: each command adds one at
/// the end and takes the oldest.
struct Queue;

/// Rows a queue holds.
const QUEUED: u64 = 100;

#[derive(Debug, Clone, Default, PartialEq, Eq, Tables)]
#[dimedb(writes = QueueWrite)]
struct Items {
    #[dimedb(table = 1)]
    items: Table<u64, u64>,
}

impl Program for Queue {
    type State = Items;
    /// The number to add.
    type Command = u64;
    type Reply = ();

    const VERSION: u32 = 1;

    fn check(_: &Items, &n: &u64, _: u64) -> Verdict<QueueWrite, ()> {
        let mut writes = vec![QueueWrite::Items(Row::Put(n, n))];
        if let Some(oldest) = n.checked_sub(QUEUED) {
            writes.push(QueueWrite::Items(Row::Delete(oldest)));
        }
        Verdict::Accept(writes, ())
    }
}

/// Adds the next `count` numbers to the queue.
fn push(db: &mut Opened<Queue, (), FakeDir>, next: &mut u64, count: u64) {
    for _ in 0..count {
        commit_one(db, u128::from(*next), *next);
        *next += 1;
    }
}

/// However fast rows are added ahead of where the saving has got to, a pass
/// over them ends, and what a recovery replays stays bounded.
#[test]
fn saving_keeps_up_with_rows_that_come_and_go() {
    const SIZE: u64 = 1 << 20;
    for (pass_logs, chunk_rows) in [(2, 8), (4, 8), (4, 1)] {
        let disk = FakeDir::new(pass_logs);
        let limits = Limits::default();
        let policy = SnapshotPolicy {
            pass_logs,
            chunk_rows,
        };
        let open = || core::open::<Queue, (), _>(disk.clone(), SIZE, limits, Faults::default());
        let mut db = open().unwrap();
        let mut next = 0;
        for _ in 0..40 {
            // Several times what is queued, between one log and the next.
            push(&mut db, &mut next, 3 * QUEUED);
            db.store.rotate(db.writer.last_seq() + 1).unwrap();
            let generation = db.store.generation();
            let faults = Faults::default();
            let mut slicer =
                store::Slicer::<Queue>::start(&disk, generation, policy, false, faults)
                    .unwrap()
                    .expect("a step");
            let mut chunks = 0;
            while !slicer.step(db.publisher.state(), db.publisher.seq()) {
                // More arrives than a chunk holds.
                push(&mut db, &mut next, chunk_rows as u64 + 1);
                chunks += 1;
                assert!(chunks < 2000, "the step never ends");
            }
            let times = Times {
                now_ms: db.writer.now_ms(),
                horizon: db.writer.horizon(),
            };
            slicer.finish(&disk, &limits, times).unwrap();
            store::prune(&disk, faults, &mut |_| {}).unwrap();
            let saved = store::saved(&disk).unwrap();
            let replayed = saved.generation - saved.logs_from;
            assert!(replayed <= 2 * pass_logs + 1, "{saved:?}");
            assert!(saved.files.len() as u64 <= 2 * pass_logs + 2, "{saved:?}");
        }
        let state = db.publisher.state().clone();
        drop(db);
        disk.power_loss();
        assert_eq!(*open().unwrap().publisher.state(), state);
    }
}

/// The next version of the example application: the same encodings under a new
/// number, so that only what an upgrade reads is accepted from the old one.
struct AppV2;

impl Program for AppV2 {
    type State = State;
    type Command = Command;
    type Reply = Reply;

    const VERSION: u32 = App::VERSION + 1;

    fn check(state: &State, command: &Command, now_ms: u64) -> Verdict<Write, Reply> {
        App::check(state, command, now_ms)
    }

    fn upgrade_state(from: u32, input: &mut Reader<'_>) -> Option<State> {
        (from == App::VERSION)
            .then(|| State::decode(input))
            .flatten()
    }

    fn upgrade_reply(from: u32, input: &mut Reader<'_>) -> Option<Reply> {
        (from == App::VERSION)
            .then(|| Reply::decode(input))
            .flatten()
    }
}

#[test]
fn close_leaves_one_whole_state() {
    let dir = dir("close");
    let db = open(&dir);
    db.call(1, CREATE).unwrap();
    // Each alone in a block of its own, so some 255 to a log.
    for id in 2..1002 {
        db.call(id, DEBIT).unwrap();
    }
    assert!(db.stats().rotations >= 3, "{:?}", db.stats());
    assert_eq!(db.close(), Ok(()));
    let names = files(&dir);
    assert_eq!(count(&names, "whole-"), 1, "{names:?}");
    assert_eq!(count(&names, "slice-"), 0, "{names:?}");
    assert_eq!(count(&names, "manifest"), 1, "{names:?}");
    assert_eq!(count(&names, "log-"), 1, "{names:?}");
    let db = open(&dir);
    assert_eq!(balance(&db), 999_000);
    // Closing again, with nothing new.
    assert_eq!(db.close(), Ok(()));
    assert_eq!(balance(&open(&dir)), 999_000);
}

#[test]
fn a_new_version_opens_what_the_old_one_closed() {
    for retry_window_ms in [None, Some(3_600_000)] {
        let dir = dir(&format!("upgrade-{}", retry_window_ms.is_some()));
        let mut options = Options {
            log_size: 16 * 1024,
            ..Options::default()
        };
        options.limits.retry_window_ms = retry_window_ms;
        // With a window, an ID says when it was made.
        let id = |n: u128| match retry_window_ms {
            Some(_) => id_made(0, n),
            None => n,
        };

        let db: Engine<App> = Engine::open(&dir, options).unwrap();
        db.call(id(1), CREATE).unwrap();
        let early = id(2);
        let first = db.call(early, DEBIT).unwrap();
        for n in 3..100 {
            db.call(id(n), DEBIT).unwrap();
        }
        db.close().unwrap();

        let db: Engine<AppV2> = Engine::open(&dir, options).unwrap();
        assert_eq!(db.read(|s| s.accounts[&1].balance), 999_902);
        assert_eq!(db.call(early, DEBIT), Ok(first.clone()));
        assert_eq!(db.call(early, CREATE), Ok(Outcome::IdConflict));
        for n in 100..200 {
            db.call(id(n), DEBIT).unwrap();
        }
        assert!(soon(|| db.stats().slices >= 2), "{:?}", db.stats());
        drop(db);

        let db: Engine<AppV2> = Engine::open(&dir, options).unwrap();
        assert_eq!(db.read(|s| s.accounts[&1].balance), 999_802);
        assert_eq!(db.call(early, DEBIT), Ok(first));
        drop(db);
        match Engine::<App>::open(&dir, options) {
            Err(OpenError::Version(why)) => println!("{why}"),
            Err(e) => panic!("unexpected error: {e}"),
            Ok(_) => panic!("an earlier version opened it"),
        }
    }
}

#[test]
fn a_new_version_refuses_what_was_not_closed() {
    // With logs closed since it was opened, and with none.
    for (name, log_size) in [("unclosed-small", 16 * 1024), ("unclosed", 1 << 20)] {
        let dir = dir(name);
        let options = Options {
            log_size,
            ..Options::default()
        };
        let db: Engine<App> = Engine::open(&dir, options).unwrap();
        db.call(1, CREATE).unwrap();
        for id in 2..50 {
            db.call(id, DEBIT).unwrap();
        }
        drop(db);
        match Engine::<AppV2>::open(&dir, options) {
            Err(OpenError::Version(why)) => assert!(why.contains("close"), "{why}"),
            Err(e) => panic!("unexpected error: {e}"),
            Ok(_) => panic!("opened without a clean close"),
        }
        // Nothing was changed, so the old version carries on.
        let db: Engine<App> = Engine::open(&dir, options).unwrap();
        assert_eq!(balance(&db), 999_952);
        db.close().unwrap();
        let db: Engine<AppV2> = Engine::open(&dir, options).unwrap();
        assert_eq!(db.read(|s| s.accounts[&1].balance), 999_952);
    }
}

/// Commits one command, and expects it to be accepted.
fn commit_one<P: Program, D: Dir>(db: &mut Opened<P, (), D>, id: u128, command: P::Command) {
    assert!(db.writer.submit((), id, &command, 0).is_ok());
    let batch = db.writer.take_batch().unwrap();
    core::commit(
        &mut db.store,
        batch,
        Faults::default(),
        &mut |changes, seq| db.publisher.publish(changes, seq),
        &mut |(), outcome| assert!(matches!(outcome, Outcome::Done(_)), "{outcome:?}"),
    )
    .unwrap();
}

/// What [`Engine::close`] does to the files, up to removing the old ones.
fn close_by_hand(db: &mut Opened<App, (), FakeDir>, disk: &FakeDir, limits: &Limits) {
    db.store.rotate(db.writer.last_seq() + 1).unwrap();
    let times = Times {
        now_ms: db.writer.now_ms(),
        horizon: db.writer.horizon(),
    };
    let generation = db.store.generation();
    let (state, seq) = (db.publisher.state(), db.publisher.seq());
    let faults = Faults::default();
    store::write_closed_whole::<App, _>(disk, generation, state, seq, limits, times, faults)
        .unwrap();
}

#[test]
fn an_upgrade_survives_crashes() {
    const SIZE: u64 = 16 * 1024;
    for seed in 0..200 {
        let mut rng = Rng(seed);
        let disk = FakeDir::new(seed);
        let limits = Limits::default();
        let crash = |rng: &mut Rng| {
            if rng.chance(50) {
                disk.power_loss();
            } else {
                disk.kill();
            }
        };
        let mut old =
            core::open::<App, (), _>(disk.clone(), SIZE, limits, Faults::default()).unwrap();
        commit_one(&mut old, 1, CREATE);
        for id in 0..rng.below(12) {
            commit_one(&mut old, 2 + u128::from(id), DEBIT);
        }
        close_by_hand(&mut old, &disk, &limits);
        store::prune(&disk, Faults::default(), &mut |_| {}).unwrap();
        let closed = old.publisher.state().clone();
        drop(old);
        crash(&mut rng);

        // The first open by the new version, dying along the way.
        let mut attempt = 0;
        let mut new = loop {
            disk.machine().dies_in = (attempt < 6).then(|| rng.below(8));
            match core::open::<AppV2, (), _>(disk.clone(), SIZE, limits, Faults::default()) {
                Ok(opened) => break opened,
                Err(OpenError::Io(_)) if attempt < 6 => crash(&mut rng),
                Err(e) => panic!("seed {seed}: {e}"),
            }
            attempt += 1;
        };
        disk.machine().dies_in = None;
        assert_eq!(*new.publisher.state(), closed, "seed {seed}");

        for id in 0..1 + rng.below(8) {
            commit_one(&mut new, 100 + u128::from(id), DEBIT);
        }
        let after = new.publisher.state().clone();
        drop(new);
        disk.power_loss();
        let again = core::open::<AppV2, (), _>(disk.clone(), SIZE, limits, Faults::default())
            .unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        assert_eq!(*again.publisher.state(), after, "seed {seed}");
    }
}

/// A removal cut short leaves logs the new version must not read, even to look
/// a request up.
#[test]
fn a_lookup_passes_over_logs_an_earlier_version_left() {
    const SIZE: u64 = 16 * 1024;
    let disk = FakeDir::new(1);
    let limits = Limits {
        retry_window_ms: Some(1000),
        ..Limits::default()
    };
    let mut old = core::open::<App, (), _>(disk.clone(), SIZE, limits, Faults::default()).unwrap();
    commit_one(&mut old, 1, CREATE);
    commit_one(&mut old, 2, DEBIT);
    // Nothing is removed.
    close_by_hand(&mut old, &disk, &limits);
    drop(old);
    drop(core::open::<AppV2, (), _>(disk.clone(), SIZE, limits, Faults::default()).unwrap());
    assert!(disk.list().unwrap().iter().any(|n| n == FIRST_LOG));
    let found = store::find::<AppV2, _>(&disk, 2, Faults::default()).unwrap();
    assert_eq!(found, Some((2, Reply::Balance(999_999))));
}

/// Where `Engine::backup` makes a copy before it is complete.
fn partial(to: &Path) -> PathBuf {
    let mut name = to.file_name().unwrap().to_os_string();
    name.push(".partial");
    to.with_file_name(name)
}

#[test]
fn a_backup_holds_everything_acknowledged_before_it() {
    // The writer stops after this many, whatever becomes of the backup.
    const DEBITS: u64 = 2000;
    for retry_window_ms in [None, Some(3_600_000)] {
        let name = format!("backup-{}", retry_window_ms.is_some());
        let dir = dir(&name);
        let to = self::dir(&format!("{name}-copy"));
        let mut options = Options {
            log_size: 16 * 1024,
            ..Options::default()
        };
        options.limits.retry_window_ms = retry_window_ms;
        let id = |n: u128| match retry_window_ms {
            Some(_) => id_made(0, n),
            None => n,
        };
        let first = id(2);

        let db: Engine<App> = Engine::open(&dir, options).unwrap();
        db.call(id(1), CREATE).unwrap();
        let acked = AtomicU64::new(0);
        let stop = AtomicBool::new(false);
        // Debits go on all the while, one at a time.
        let (before, after) = std::thread::scope(|scope| {
            scope.spawn(|| {
                for n in 2..2 + u128::from(DEBITS) {
                    if stop.load(Ordering::Relaxed) {
                        break;
                    }
                    let request = if n == 2 { first } else { id(n) };
                    assert!(matches!(db.call(request, DEBIT), Ok(Outcome::Done(_))));
                    acked.fetch_add(1, Ordering::SeqCst);
                }
            });
            let started = soon(|| acked.load(Ordering::SeqCst) >= 50);
            if !started {
                stop.store(true, Ordering::Relaxed);
            }
            assert!(started, "the writes never got going");
            let before = acked.load(Ordering::SeqCst);
            let copied = db.backup(&to).unwrap();
            let after = acked.load(Ordering::SeqCst);
            println!("{copied:?}");
            // Writes went on during and after the copy: it did not wait for
            // them to stop.
            let went_on =
                after + 20 <= DEBITS && soon(|| acked.load(Ordering::SeqCst) >= after + 20);
            stop.store(true, Ordering::Relaxed);
            assert!(
                went_on,
                "the backup waited for the writes to stop: {after} of {DEBITS} done"
            );
            (before, after)
        });
        assert!(!partial(&to).exists());

        let copy: Engine<App> = Engine::open(&to, options).unwrap();
        let debited = 1_000_000 - balance(&copy);
        // One more may have been stored, and not yet counted.
        assert!(
            (before..=after + 1).contains(&debited),
            "{debited} debits, {before} before and {after} after"
        );
        assert_eq!(
            copy.call(first, DEBIT),
            Ok(Outcome::Done(Reply::Balance(999_999)))
        );
        drop(copy);
        // The database went on as before.
        let total = acked.load(Ordering::SeqCst);
        drop(db);
        let db: Engine<App> = Engine::open(&dir, options).unwrap();
        assert_eq!(balance(&db), 1_000_000 - total);
    }
}

#[test]
fn a_backup_needs_a_place_of_its_own() {
    let dir = dir("backup-place");
    let to = self::dir("backup-place-copy");
    let db = open(&dir);
    // Nothing yet, which makes an empty copy.
    db.backup(&to).unwrap();
    let refused = |result: Result<_, BackupError>| match result {
        Err(BackupError::Files(OpenError::Io(e))) => {
            assert_eq!(e.kind(), std::io::ErrorKind::AlreadyExists, "{e}");
        }
        other => panic!("not refused: {other:?}"),
    };
    refused(db.backup(&to));
    let again = self::dir("backup-place-again");
    fs::create_dir(partial(&again)).unwrap();
    refused(db.backup(&again));
    assert!(!again.exists());
    // The partial copy is not ours to remove.
    assert!(partial(&again).exists());
    fs::remove_dir(partial(&again)).unwrap();
    db.call(1, CREATE).unwrap();
    db.backup(&again).unwrap();
    drop(db);
    assert!(open(&to).read(|s| s.accounts.is_empty()));
    assert_eq!(balance(&open(&again)), 1_000_000);
}

/// Small enough that kills land while logs are started and the state saved.
fn many_logs() -> Options {
    Options {
        log_size: 256 * 1024,
        ..Options::default()
    }
}

/// Run by `acknowledged_changes_survive_kill_9`, in a process of its own.
#[test]
#[ignore]
fn child_writer() {
    let Ok(dir) = std::env::var("DIMEDB_CHILD_DIR") else {
        return;
    };
    let db: Engine<App> = Engine::open(Path::new(&dir), many_logs()).unwrap();
    db.call(1, CREATE).unwrap();
    let (to, from) = completions();
    let mut next: u64 = 10;
    for _ in 0..200 {
        db.submit(u128::from(next), DEBIT, next, to.clone())
            .unwrap();
        next += 1;
    }
    let mut out = std::io::stdout().lock();
    for (id, outcome) in from.iter() {
        if let Outcome::Done(Reply::Balance(balance)) = outcome {
            writeln!(out, "ack {id} {balance}").unwrap();
        }
        // Keep going until killed.
        if db
            .submit(u128::from(next), DEBIT, next, to.clone())
            .is_err()
        {
            break;
        }
        next += 1;
    }
}

/// A killed process, not a power cut: the operating system keeps its memory.
#[test]
fn acknowledged_changes_survive_kill_9() {
    for round in 0..5 {
        let dir = dir(&format!("kill-{round}"));
        let mut child = Process::new(std::env::current_exe().unwrap())
            .args(["child_writer", "--exact", "--ignored", "--nocapture"])
            .env("DIMEDB_CHILD_DIR", &dir)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let mut acked = Vec::new();
        let mut take = |line: String| {
            // The harness prints on the same line as the first output.
            if let Some(at) = line.find("ack ") {
                let mut words = line[at + 4..].split(' ');
                if let (Some(Ok(id)), Some(Ok(balance))) = (
                    words.next().map(str::parse::<u128>),
                    words.next().map(str::parse::<u64>),
                ) {
                    acked.push((id, balance));
                }
            }
        };
        for line in lines.by_ref().take(1000 + round * 700) {
            take(line.unwrap());
        }
        std::thread::sleep(Duration::from_millis(3));
        child.kill().unwrap();
        child.wait().unwrap();
        // Replies that were printed before the kill count too. A last line
        // cut short could name a wrong balance, so it is left out.
        let mut rest: Vec<String> = lines.map_while(Result::ok).collect();
        rest.pop();
        rest.into_iter().for_each(&mut take);
        assert!(acked.len() >= 900, "only {} replies", acked.len());

        let left = files(&dir);
        let db: Engine<App> = Engine::open(&dir, many_logs()).unwrap();
        let after = balance(&db);
        for &(id, then) in &acked {
            assert_eq!(
                db.call(id, DEBIT),
                Ok(Outcome::Done(Reply::Balance(then))),
                "request {id}"
            );
        }
        assert_eq!(balance(&db), after, "a retry was applied");
        assert!(after <= 1_000_000 - acked.len() as u64);
        println!(
            "round {round}: {} acknowledged, all kept; left behind: {left:?}",
            acked.len()
        );
    }
}

#[test]
fn slow_read_does_not_block_writes_or_replies() {
    let dir = dir("lockfree-read");
    let db: Arc<Engine<App>> = Arc::new(Engine::open(&dir, Options::default()).unwrap());
    assert_eq!(
        db.call(
            1,
            Command::CreateAccount {
                account: 1,
                balance: 100
            }
        ),
        Ok(Outcome::Done(Reply::Ok))
    );

    let entered = Arc::new(std::sync::Barrier::new(2));
    let release = Arc::new(std::sync::Barrier::new(2));

    let reader = {
        let db = db.clone();
        let entered = entered.clone();
        let release = release.clone();
        std::thread::spawn(move || {
            db.read(|state| {
                assert_eq!(state.accounts[&1].balance, 100);
                // Signal writer that we are actively inside `Engine::read`.
                entered.wait();
                // Stay inside `Engine::read` until writer has committed 50 updates!
                release.wait();
                // Snapshot isolation: the held read still sees the pre-write balance.
                assert_eq!(state.accounts[&1].balance, 100);
            });
        })
    };

    entered.wait();
    // All 50 writes must commit and reply without waiting on the slow reader.
    for i in 2..=51u128 {
        assert_eq!(
            db.call(
                i,
                Command::Credit {
                    account: 1,
                    amount: 1
                }
            ),
            Ok(Outcome::Done(Reply::Balance(100 + (i as u64 - 1))))
        );
    }
    release.wait();
    reader.join().unwrap();

    // A fresh read sees all 50 committed writes.
    assert_eq!(db.read(|s| s.accounts[&1].balance), 150);
}

#[test]
fn tiered_ids_demote_to_bloom_and_recover_cold_retries_from_disk() {
    let dir = dir("tiered-ids");
    let disk = FileDir::open(&dir).unwrap();
    let limits = Limits {
        retry_window_ms: Some(60_000),
        lookup_window_ms: Some(120_000),
        ..Limits::default()
    };
    let policy = SnapshotPolicy {
        pass_logs: 2,
        chunk_rows: 64,
    };
    let log_size = 16 * 1024;
    let id = |time_ms: u64, n: u64| u128::from(time_ms) << 80 | u128::from(n);

    let core::Opened {
        mut writer,
        mut publisher,
        mut store,
    } = core::open::<App, u64, _>(disk.clone(), log_size, limits, Faults::default()).unwrap();

    let t0 = 1_000_000u64;
    let mut seq_replies = Vec::new();
    let mut next_token = 0u64;

    // Create account 1 first.
    {
        let create_id = id(t0, 0);
        let tok = next_token;
        next_token += 1;
        writer
            .submit(
                tok,
                create_id,
                &Command::CreateAccount {
                    account: 1,
                    balance: 0,
                },
                t0,
            )
            .unwrap();
        let batch = writer.take_batch().unwrap();
        core::commit(
            &mut store,
            batch,
            Faults::default(),
            &mut |changes, seq| publisher.publish(changes, seq),
            &mut |_t, _outcome| {},
        )
        .unwrap();
        writer.set_stored_ms(store.stored_ms());
        writer.set_durable_seq(publisher.seq());
    }

    // Commit 300 credits spread over 30 seconds (100ms apart), rotating logs
    // and running the slicer so `ids-*` files are created and old logs pruned.
    for i in 0..300u64 {
        let ts = t0 + (i + 1) * 100;
        let req_id = id(ts, i + 1);
        let cmd = Command::Credit {
            account: 1,
            amount: 10,
        };
        let tok = next_token;
        next_token += 1;
        writer.submit(tok, req_id, &cmd, ts).unwrap();
        let batch = writer.take_batch().unwrap();
        let mut got = None;
        core::commit(
            &mut store,
            batch,
            Faults::default(),
            &mut |changes, seq| publisher.publish(changes, seq),
            &mut |_t, outcome| got = Some(outcome),
        )
        .unwrap();
        writer.set_stored_ms(store.stored_ms());
        writer.set_durable_seq(publisher.seq());
        let expected_balance = (i + 1) * 10;
        assert_eq!(got, Some(Outcome::Done(Reply::Balance(expected_balance))));
        seq_replies.push((req_id, expected_balance));

        if i % 50 == 49 {
            store.rotate(writer.last_seq() + 1).unwrap();
            if let Some(mut slicer) = store::Slicer::<App>::start(
                &disk,
                store.generation(),
                policy,
                false,
                Faults::default(),
            )
            .unwrap()
            {
                while !slicer.step(publisher.state(), publisher.seq()) {}
                let times = store::Times {
                    now_ms: writer.now_ms(),
                    horizon: writer.horizon(),
                };
                slicer.finish(&disk, &limits, times).unwrap();
                store::prune(&disk, Faults::default(), &mut |_| {}).unwrap();
            }
        }
    }

    // Older buckets (>5s old) must now be compacted into compact cold Bloom filters.
    assert!(
        writer.ids().cold_len() > 150,
        "expected most older IDs in cold Bloom filters, got cold={} hot={}",
        writer.ids().cold_len(),
        writer.ids().hot_len()
    );
    assert!(writer.ids().hot_len() < writer.ids().len());

    // 1. Retry a cold ID with the SAME command -> exact Done(original_reply) from `ids-*`.
    let (cold_id, cold_bal) = seq_replies[5];
    let now = t0 + 30_100;
    let same_cmd = Command::Credit {
        account: 1,
        amount: 10,
    };
    let immediate = writer
        .submit_with_flushed(next_token, cold_id, &same_cmd, now, publisher.seq())
        .unwrap();
    assert_eq!(
        immediate,
        Some((next_token, Outcome::Done(Reply::Balance(cold_bal))))
    );
    next_token += 1;

    // 2. Retry the same cold ID with a DIFFERENT command -> IdConflict (command_hash verified).
    let diff_cmd = Command::Credit {
        account: 1,
        amount: 999,
    };
    let immediate = writer
        .submit_with_flushed(next_token, cold_id, &diff_cmd, now, publisher.seq())
        .unwrap();
    assert_eq!(immediate, Some((next_token, Outcome::IdConflict)));
    next_token += 1;

    // 3. Lookup on a cold ID returns Flushed(original_reply).
    match writer
        .find_with_flushed(next_token, cold_id, now, publisher.seq())
        .unwrap()
    {
        core::FindResult::Flushed(_, reply) => assert_eq!(reply, Reply::Balance(cold_bal)),
        _ => panic!("expected Flushed reply for durable cold ID"),
    }

    // 4. Reopen from disk: older `ids-*` buckets reopen directly into cold Bloom filters,
    //    and cold retries/conflicts still work accurately.
    drop(writer);
    drop(publisher);
    drop(store);
    let reopened =
        core::open::<App, u64, _>(disk.clone(), log_size, limits, Faults::default()).unwrap();
    assert!(
        reopened.writer.ids().cold_len() > 150,
        "reopened DB should keep older IDs cold, got cold={} hot={}",
        reopened.writer.ids().cold_len(),
        reopened.writer.ids().hot_len()
    );
    assert_eq!(
        reopened.writer.recorded(cold_id),
        Some((7, Reply::Balance(cold_bal)))
    );
    let mut rw = reopened.writer;
    let immediate = rw
        .submit_with_flushed(0, cold_id, &same_cmd, now, reopened.publisher.seq())
        .unwrap();
    assert_eq!(
        immediate,
        Some((0, Outcome::Done(Reply::Balance(cold_bal))))
    );
    let immediate = rw
        .submit_with_flushed(1, cold_id, &diff_cmd, now, reopened.publisher.seq())
        .unwrap();
    assert_eq!(immediate, Some((1, Outcome::IdConflict)));
}

#[test]
fn slicer_single_instant_snapshot_preserves_invariants_under_concurrent_writes() {
    let dir = dir("single-instant-slice");
    let opts = Options {
        log_size: 16 * 1024,
        snapshots: SnapshotPolicy {
            pass_logs: 2,
            chunk_rows: 16,
        },
        ..Options::default()
    };
    let db: Arc<Engine<App>> = Arc::new(Engine::open(&dir, opts).unwrap());
    const ACCOUNTS: u64 = 100;
    const INITIAL: u64 = 10_000;
    let mut rid = 1u128;
    for a in 0..ACCOUNTS {
        assert_eq!(
            db.call(
                rid,
                Command::CreateAccount {
                    account: a,
                    balance: INITIAL
                }
            ),
            Ok(Outcome::Done(Reply::Ok))
        );
        rid += 1;
    }

    // Run 600 transfers across accounts while triggering multiple log rotations and slices.
    for step in 0..600u64 {
        let from = step % ACCOUNTS;
        let to = (step * 7 + 13) % ACCOUNTS;
        if from == to {
            continue;
        }
        let outcome = db
            .call(
                rid,
                Command::Transfer {
                    from,
                    to,
                    amount: 5,
                },
            )
            .unwrap();
        assert!(matches!(outcome, Outcome::Done(_)));
        rid += 1;
    }

    // Wait briefly for housekeeper to write slices, then verify conservation across reopen.
    let deadline = Instant::now() + Duration::from_secs(5);
    while db.stats().slices == 0 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    let stats = db.stats();
    assert!(stats.slices >= 1, "expected background slices to run");
    let expected_total = ACCOUNTS * INITIAL;
    let live_total: u64 = db.read(|s| s.accounts.values().map(|a| a.balance).sum());
    assert_eq!(live_total, expected_total);

    drop(db);
    let reopened: Engine<App> = Engine::open(&dir, opts).unwrap();
    let recovered_total: u64 = reopened.read(|s| s.accounts.values().map(|a| a.balance).sum());
    assert_eq!(recovered_total, expected_total);
}

/// A `Dir` wrapper that pauses on `ids-*` reads when armed, to prove cold-ID
/// retries on `Engine::submit` / `Engine::call` do not hold the writer mutex.
#[derive(Clone)]
struct SlowIdReadDir {
    inner: FileDir,
    arm_slow: Arc<AtomicBool>,
    entered_read: Arc<AtomicBool>,
    release_read: Arc<AtomicBool>,
}

impl Dir for SlowIdReadDir {
    type File = FileDisk;

    fn create(&self, name: &str) -> std::io::Result<Self::File> {
        self.inner.create(name)
    }

    fn open(&self, name: &str) -> std::io::Result<Self::File> {
        if self.arm_slow.load(Ordering::Acquire) && name.starts_with("ids-") {
            self.entered_read.store(true, Ordering::Release);
            let deadline = Instant::now() + Duration::from_secs(5);
            while !self.release_read.load(Ordering::Acquire) && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(5));
            }
        }
        self.inner.open(name)
    }

    fn rename(&self, from: &str, to: &str) -> std::io::Result<()> {
        self.inner.rename(from, to)
    }

    fn remove(&self, name: &str) -> std::io::Result<()> {
        self.inner.remove(name)
    }

    fn list(&self) -> std::io::Result<Vec<String>> {
        self.inner.list()
    }

    fn sync(&self) -> std::io::Result<()> {
        self.inner.sync()
    }

    fn new_id(&self) -> std::io::Result<u64> {
        self.inner.new_id()
    }
}

#[test]
fn cold_id_retry_on_submit_resolves_off_writer_lock() {
    let path = dir("cold-retry-off-lock");
    let arm_slow = Arc::new(AtomicBool::new(false));
    let entered_read = Arc::new(AtomicBool::new(false));
    let release_read = Arc::new(AtomicBool::new(false));
    let wrapped = SlowIdReadDir {
        inner: FileDir::open(&path).unwrap(),
        arm_slow: arm_slow.clone(),
        entered_read: entered_read.clone(),
        release_read: release_read.clone(),
    };
    let mut opts = Options {
        log_size: 16 * 1024,
        ..Options::default()
    };
    // 4 s retry window -> 1 s hot window so buckets demote to cold Bloom filters quickly.
    opts.limits.retry_window_ms = Some(4_000);
    let db: Arc<Engine<App>> = Arc::new(Engine::start(wrapped, opts).unwrap());
    let now = || {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
    };
    let id_at = |t: u64, n: u64| (u128::from(t) << 80) | u128::from(n);

    let t0 = now();
    let cold_id = id_at(t0, 1);
    assert_eq!(db.call(cold_id, CREATE), Ok(Outcome::Done(Reply::Ok)));
    // Write enough entries to rotate at least one log so `ids-0` is produced.
    for i in 2..300u64 {
        assert!(matches!(
            db.call(
                id_at(now(), i),
                Command::Credit {
                    account: 1,
                    amount: 1
                }
            ),
            Ok(Outcome::Done(_))
        ));
    }
    // Wait until hot window (1s) passes and housekeeper creates `ids-0`.
    std::thread::sleep(Duration::from_millis(1_300));
    // Trigger demotion with a fresh write.
    assert!(matches!(
        db.call(
            id_at(now(), 1_000),
            Command::Credit {
                account: 1,
                amount: 1
            }
        ),
        Ok(Outcome::Done(_))
    ));
    let deadline = Instant::now() + Duration::from_secs(5);
    while db.stats().slices == 0 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }

    // Arm the slow `ids-*` reader and start a cold retry on a background thread.
    arm_slow.store(true, Ordering::Release);
    let db_retry = db.clone();
    let retry_thread = std::thread::spawn(move || db_retry.call(cold_id, CREATE));

    let wait_enter = Instant::now() + Duration::from_secs(3);
    while !entered_read.load(Ordering::Acquire) && Instant::now() < wait_enter {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(
        entered_read.load(Ordering::Acquire),
        "cold retry should hit disk ids-* lookup"
    );

    // While the cold retry is blocked reading `ids-*`, a concurrent fresh write
    // MUST complete quickly without stalling behind the writer mutex.
    let t_write = Instant::now();
    let fresh_outcome = db
        .call(
            id_at(now(), 2_000),
            Command::Credit {
                account: 1,
                amount: 5,
            },
        )
        .unwrap();
    assert!(matches!(fresh_outcome, Outcome::Done(_)));
    assert!(
        t_write.elapsed() < Duration::from_millis(500),
        "fresh write stalled behind cold retry disk I/O ({:?})",
        t_write.elapsed()
    );

    // Release the cold disk read and verify exact idempotent reply.
    release_read.store(true, Ordering::Release);
    assert_eq!(retry_thread.join().unwrap(), Ok(Outcome::Done(Reply::Ok)));
}

#[test]
fn lookups_after_engine_close_or_drop_return_stopped_without_deadlock() {
    for clean_close in [false, true] {
        let path = dir(if clean_close {
            "lookups-after-close"
        } else {
            "lookups-after-drop"
        });
        let mut opts = small();
        opts.limits.retry_window_ms = Some(60_000);
        let db: Engine<App> = Engine::open(&path, opts).unwrap();
        let lookups = db.lookups();
        if clean_close {
            db.close().unwrap();
        } else {
            drop(db);
        }

        // Expired IDs previously queued onto the writer after flusher exited and
        // deadlocked forever waiting for a reply.
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let expired_id = 1u128; // timestamp 0 -> expired
            let _ = tx.send(lookups.lookup(expired_id));
        });
        let res = rx
            .recv_timeout(Duration::from_secs(2))
            .expect("lookup after shutdown must not deadlock");
        assert!(matches!(res, Err(dimedb::LookupError::Stopped)));
    }
}

#[test]
fn visit_feed_errors_when_requested_seq_was_pruned() {
    let path = dir("feed-pruned-gap");
    let opts = Options {
        log_size: 16 * 1024,
        snapshots: SnapshotPolicy {
            pass_logs: 1,
            chunk_rows: 32,
        },
        ..Options::default()
    };
    let db: Engine<App> = Engine::open(&path, opts).unwrap();
    assert_eq!(db.call(1, CREATE), Ok(Outcome::Done(Reply::Ok)));
    for i in 2..1_500u64 {
        assert!(matches!(
            db.call(
                u128::from(i),
                Command::Credit {
                    account: 1,
                    amount: 1
                }
            ),
            Ok(Outcome::Done(_))
        ));
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    while db.stats().passes < 2 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    db.close().unwrap();

    // After clean close, old logs before the newest empty log are pruned.
    let fdir = FileDir::open(&path).unwrap();
    match dimedb::feed::read_feed::<App, _>(&fdir, 1) {
        Err(OpenError::Settings(_)) => {}
        other => panic!(
            "expected OpenError::Settings for pruned history, got {:?}",
            other.err()
        ),
    }
}

#[test]
fn concurrent_backups_to_same_path_do_not_delete_winner() {
    let path = dir("concurrent-backup");
    let db: Arc<Engine<App>> = Arc::new(open(&path));
    assert_eq!(db.call(1, CREATE), Ok(Outcome::Done(Reply::Ok)));
    for i in 2..50u64 {
        assert!(matches!(
            db.call(
                u128::from(i),
                Command::Credit {
                    account: 1,
                    amount: 1
                }
            ),
            Ok(Outcome::Done(_))
        ));
    }
    let target = dir("concurrent-backup-target");
    let barrier = Arc::new(std::sync::Barrier::new(4));
    let results: Vec<_> = std::thread::scope(|scope| {
        (0..4)
            .map(|_| {
                let db = db.clone();
                let target = target.clone();
                let barrier = barrier.clone();
                scope.spawn(move || {
                    barrier.wait();
                    db.backup(&target)
                })
            })
            .collect::<Vec<_>>()
            .into_iter()
            .map(|h| h.join().unwrap())
            .collect()
    });
    let successes = results.iter().filter(|r| r.is_ok()).count();
    assert_eq!(
        successes, 1,
        "exactly one concurrent backup should succeed, got {results:?}"
    );
    let reopened: Engine<App> = Engine::open(&target, small()).unwrap();
    assert_eq!(reopened.read(|s| s.accounts[&1].balance), 1_000_048);
    drop(reopened);
    let _ = fs::remove_dir_all(&target);
}

struct GatedFlushDisk {
    inner: FileDisk,
    is_log: bool,
    arm_pause: Arc<AtomicBool>,
    entered_flush: Arc<AtomicBool>,
    release_flush: Arc<AtomicBool>,
    fail_flush: Arc<AtomicBool>,
}

impl dimedb::disk::Disk for GatedFlushDisk {
    fn read_at(&mut self, offset: u64, buf: &mut [u8]) -> std::io::Result<()> {
        self.inner.read_at(offset, buf)
    }

    fn write_at(&mut self, offset: u64, buf: &[u8]) -> std::io::Result<()> {
        self.inner.write_at(offset, buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        if self.is_log && self.arm_pause.load(Ordering::Acquire) {
            self.entered_flush.store(true, Ordering::Release);
            let deadline = Instant::now() + Duration::from_secs(5);
            while !self.release_flush.load(Ordering::Acquire) && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(5));
            }
        }
        if self.is_log && self.fail_flush.load(Ordering::Acquire) {
            return Err(std::io::Error::other("injected WAL fsync failure"));
        }
        self.inner.flush()
    }

    fn len(&mut self) -> std::io::Result<u64> {
        self.inner.len()
    }
}

#[derive(Clone)]
struct GatedFlushDir {
    inner: FileDir,
    arm_pause: Arc<AtomicBool>,
    entered_flush: Arc<AtomicBool>,
    release_flush: Arc<AtomicBool>,
    fail_flush: Arc<AtomicBool>,
}

impl Dir for GatedFlushDir {
    type File = GatedFlushDisk;

    fn create(&self, name: &str) -> std::io::Result<Self::File> {
        Ok(GatedFlushDisk {
            inner: self.inner.create(name)?,
            is_log: name.starts_with("log-") || name == "inline.tmp" || name == "spare.tmp",
            arm_pause: self.arm_pause.clone(),
            entered_flush: self.entered_flush.clone(),
            release_flush: self.release_flush.clone(),
            fail_flush: self.fail_flush.clone(),
        })
    }

    fn open(&self, name: &str) -> std::io::Result<Self::File> {
        Ok(GatedFlushDisk {
            inner: self.inner.open(name)?,
            is_log: name.starts_with("log-") || name == "inline.tmp" || name == "spare.tmp",
            arm_pause: self.arm_pause.clone(),
            entered_flush: self.entered_flush.clone(),
            release_flush: self.release_flush.clone(),
            fail_flush: self.fail_flush.clone(),
        })
    }

    fn rename(&self, from: &str, to: &str) -> std::io::Result<()> {
        self.inner.rename(from, to)
    }

    fn remove(&self, name: &str) -> std::io::Result<()> {
        self.inner.remove(name)
    }

    fn list(&self) -> std::io::Result<Vec<String>> {
        self.inner.list()
    }

    fn sync(&self) -> std::io::Result<()> {
        self.inner.sync()
    }

    fn new_id(&self) -> std::io::Result<u64> {
        self.inner.new_id()
    }
}

#[test]
fn feed_and_shipper_deliver_events_only_after_wal_fsync() {
    let path = dir("post-fsync-feed-shipper");
    let arm_pause = Arc::new(AtomicBool::new(false));
    let entered_flush = Arc::new(AtomicBool::new(false));
    let release_flush = Arc::new(AtomicBool::new(false));
    let fail_flush = Arc::new(AtomicBool::new(false));
    let wrapped = GatedFlushDir {
        inner: FileDir::open(&path).unwrap(),
        arm_pause: arm_pause.clone(),
        entered_flush: entered_flush.clone(),
        release_flush: release_flush.clone(),
        fail_flush: fail_flush.clone(),
    };
    let db: Arc<Engine<App>> = Arc::new(Engine::start(wrapped, small()).unwrap());
    let mut feed = db.subscribe();
    let shipper = db.attach_shipper();

    // 1. Pause inside WAL `flush()` (after bytes are written, before fsync returns).
    //    Neither change-feed nor shipper may observe the event before fsync completes.
    arm_pause.store(true, Ordering::Release);
    let db_w = db.clone();
    let writer = std::thread::spawn(move || db_w.call(1, CREATE));

    let wait_enter = Instant::now() + Duration::from_secs(3);
    while !entered_flush.load(Ordering::Acquire) && Instant::now() < wait_enter {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(
        entered_flush.load(Ordering::Acquire),
        "expected WAL flush() to be reached"
    );

    assert!(
        feed.try_recv().is_err(),
        "change-feed must not emit before WAL fsync completes"
    );
    assert!(
        shipper.try_recv().is_err(),
        "shipper must not emit before WAL fsync completes"
    );

    release_flush.store(true, Ordering::Release);
    assert_eq!(writer.join().unwrap(), Ok(Outcome::Done(Reply::Ok)));

    let ev = feed
        .recv_timeout(Duration::from_secs(2))
        .expect("change-feed must emit after WAL fsync succeeds");
    assert_eq!(ev.seq, 1);
    let batch = shipper
        .recv_timeout(Duration::from_secs(2))
        .expect("shipper must emit after WAL fsync succeeds");
    assert_eq!(batch.first_seq, 1);

    // 2. Inject a WAL fsync failure: neither change-feed nor shipper may ever emit
    //    the uncommitted / failed write.
    arm_pause.store(false, Ordering::Release);
    fail_flush.store(true, Ordering::Release);
    let failed = db.call(
        2,
        Command::Credit {
            account: 1,
            amount: 50,
        },
    );
    assert!(
        !matches!(failed, Ok(Outcome::Done(_))),
        "WAL fsync failure must not report Outcome::Done, got {failed:?}"
    );
    assert!(
        feed.recv_timeout(Duration::from_millis(100)).is_err(),
        "change-feed must never observe a write whose WAL fsync failed"
    );
    assert!(
        shipper.recv_timeout(Duration::from_millis(100)).is_err(),
        "shipper must never observe a write whose WAL fsync failed"
    );
}

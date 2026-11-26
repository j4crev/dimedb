//! The engine and its files on a real disk, plus the cases worth pinning down.

mod common;

use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::process::{Command as Process, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use common::{FakeDir, Rng};
use dimedb::app::{App, Command, Reply};
use dimedb::core::{self, Faults, Limits, Opened};
use dimedb::log::{self, BLOCK, OpenError};
use dimedb::wire::Reader;
use dimedb::{Engine, Lookup, Options, Outcome, Program, SnapshotPolicy, Stopped, completions};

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

/// The name of the newest snapshot.
fn newest_snapshot(names: &[String]) -> &String {
    let snapshots = names.iter().filter(|n| n.starts_with("snapshot-"));
    snapshots.max().expect("a snapshot")
}

/// Waits until the housekeeper has nothing left to do.
fn tidy(dir: &Path) -> Vec<String> {
    for attempt in 0.. {
        let names = files(dir);
        // The newest snapshot, and any it builds on, up to the only log.
        let snapshots = count(&names, "snapshot-");
        if names.len() == 2 + snapshots
            && count(&names, "log-") == 1
            && snapshots >= 1
            && newest_snapshot(&names)["snapshot-".len()..]
                == *names.iter().find_map(|n| n.strip_prefix("log-")).unwrap()
            && count(&names, "spare") == 1
            && !names.iter().any(|n| n.ends_with(".tmp"))
        {
            return names;
        }
        assert!(attempt < 5000, "never tidied: {names:?}");
        std::thread::sleep(Duration::from_millis(2));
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
    tidy(&dir);
    let stats = db.stats();
    assert!(stats.snapshots > 0, "{stats:?}");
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

#[test]
fn snapshots_store_only_what_changed() {
    const ACCOUNTS: u64 = 2000;
    const DEBITS: u64 = 300;
    let create = |account| Command::CreateAccount {
        account,
        balance: 1_000_000,
    };
    for (name, retry_window_ms) in [("delta", None), ("delta-window", Some(600_000))] {
        let dir = dir(name);
        let mut options = Options {
            log_size: 16 * 1024,
            ..Options::default()
        };
        options.limits.retry_window_ms = retry_window_ms;
        // Whole snapshots while the accounts are made, so that the last of
        // them holds nearly all.
        let whole = Options {
            snapshots: SnapshotPolicy {
                max_deltas: 0,
                ..options.snapshots
            },
            ..options
        };
        let db: Engine<App> = Engine::open(&dir, whole).unwrap();
        let (to, from) = completions();
        let made: Vec<u128> = (0..ACCOUNTS).map(|n| id_made(0, u128::from(n))).collect();
        for (account, &id) in (0..).zip(&made) {
            db.submit(id, create(account), account, to.clone()).unwrap();
        }
        for _ in &made {
            assert!(matches!(from.recv(), Ok((_, Outcome::Done(_)))));
        }
        settled(&dir);
        drop(db);

        let db: Engine<App> = Engine::open(&dir, options).unwrap();
        let debit = id_made(0, 10_000);
        let first = db.call(debit, DEBIT).unwrap();
        assert_eq!(first, Outcome::Done(Reply::Balance(999_999)));
        for n in 1..DEBITS {
            db.call(id_made(0, 10_000 + u128::from(n)), DEBIT).unwrap();
        }
        settled(&dir);
        drop(db);

        let names = files(&dir);
        let size = |name: &String| fs::metadata(dir.join(name)).unwrap().len();
        let snapshots: Vec<&String> = names
            .iter()
            .filter(|n| n.starts_with("snapshot-"))
            .collect();
        let largest = snapshots.iter().map(|n| size(n)).max().unwrap();
        let newest = size(newest_snapshot(&names));
        println!("{name}: newest {newest} bytes, largest {largest}: {snapshots:?}");
        assert!(snapshots.len() >= 2, "no deltas: {names:?}");
        assert!(newest * 4 < largest, "{newest} bytes, of {largest}");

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

        // The oldest holds the whole state, which the others build on.
        let base = dir.join(snapshots[0]);
        let good = fs::read(&base).unwrap();
        fs::remove_file(&base).unwrap();
        match Engine::<App>::open(&dir, options) {
            Err(OpenError::Corrupt(why)) => assert!(why.contains("missing"), "{why}"),
            Err(e) => panic!("unexpected error: {e}"),
            Ok(_) => panic!("opened without the whole snapshot"),
        }
        fs::write(&base, &good).unwrap();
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
fn a_damaged_snapshot_refuses_to_open() {
    let dir = dir("snapshot");
    let options = Options {
        log_size: 16 * 1024,
        ..Options::default()
    };
    let db: Engine<App> = Engine::open(&dir, options).unwrap();
    db.call(1, CREATE).unwrap();
    for id in 2..20 {
        db.call(id, DEBIT).unwrap();
    }
    let names = tidy(&dir);
    drop(db);
    let path = dir.join(newest_snapshot(&names));
    let good = fs::read(&path).unwrap();
    for at in [0, 20, 45, 100] {
        let mut bad = good.clone();
        bad[at] ^= 1;
        fs::write(&path, &bad).unwrap();
        match Engine::<App>::open(&dir, options) {
            Err(OpenError::Corrupt(why)) => println!("{why}"),
            Err(e) => panic!("unexpected error: {e}"),
            Ok(_) => panic!("opened a damaged snapshot"),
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

/// Waits until the newest log has its snapshot and the files stop changing.
/// For databases that keep logs for their request IDs.
fn settled(dir: &Path) -> Vec<String> {
    let newest = |names: &[String], prefix: &str| {
        names
            .iter()
            .filter_map(|n| n.strip_prefix(prefix).map(String::from))
            .max()
    };
    let mut before = Vec::new();
    for attempt in 0.. {
        let names = files(dir);
        let snapshot = newest(&names, "snapshot-");
        if names == before
            && snapshot.is_some()
            && snapshot == newest(&names, "log-")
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
    assert!(count(&names, "log-") < 3, "logs kept: {names:?}");

    // Now a window of one minute.
    let db: Engine<App> = Engine::open(&dir, window(60)).unwrap();
    assert_eq!(db.call(old[0], DEBIT), Ok(Outcome::KeyExpired));
    assert_eq!(db.call(old[599], DEBIT), Ok(Outcome::KeyExpired));
    assert_eq!(db.call(id_made(-3600, 2), DEBIT), Ok(Outcome::KeyTooNew));
    let recent = id_made(0, 3);
    let first = db.call(recent, DEBIT).unwrap();
    assert_eq!(first, Outcome::Done(Reply::Balance(999_399)));
    // Enough new logs for a snapshot whose horizon is past the old IDs.
    for n in 0..50 {
        db.call(id_made(0, 1000 + n), DEBIT).unwrap();
    }
    settled(&dir);
    drop(db);
    let names = files(&dir);
    assert!(count(&names, "ids-") < 8, "old ID files remain: {names:?}");
    // The IDs are in ID files, not in the snapshot.
    let len = fs::metadata(dir.join(newest_snapshot(&names)))
        .unwrap()
        .len();
    assert!(len <= 8192, "a snapshot of {len} bytes");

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
    // The early ID is now only in a snapshot: its log is gone.
    tidy(&dir);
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

/// IDs from before a window was switched on are only in a snapshot, which drops
/// them once they expire. A lookup must not then say they were never applied.
#[test]
fn lookups_from_before_a_window_are_unknown_not_never() {
    let dir = dir("switch-lookup");
    let mut forever = window(600);
    forever.limits.retry_window_ms = None;
    let db: Engine<App> = Engine::open(&dir, forever).unwrap();
    db.call(id_made(900, 1), CREATE).unwrap();
    let early = id_made(900, 2);
    db.call(early, DEBIT).unwrap();
    for n in 0..120 {
        db.call(id_made(0, 100 + n), DEBIT).unwrap();
    }
    tidy(&dir);
    drop(db);

    let mut options = window(600);
    options.limits.lookup_window_ms = Some(3_600_000);
    let db: Engine<App> = Engine::open(&dir, options).unwrap();
    assert_eq!(db.call(early, DEBIT), Ok(Outcome::KeyExpired));
    assert_eq!(db.lookup(early).unwrap(), Lookup::Forgotten);
    // New snapshots, made with the window.
    for n in 0..120 {
        db.call(id_made(0, 1000 + n), DEBIT).unwrap();
    }
    settled(&dir);
    drop(db);
    let db: Engine<App> = Engine::open(&dir, options).unwrap();
    assert_eq!(db.lookup(early).unwrap(), Lookup::Forgotten);
    assert_eq!(balance(&db), 1_000_000 - 241);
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

    // The last ID file before the snapshot.
    let names = files(&dir);
    let snapshot = newest_snapshot(&names);
    let from = u64::from_str_radix(&snapshot["snapshot-".len()..], 16).unwrap();
    assert!(from >= 2, "{names:?}");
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

    // Kept only for the retry window: once a new snapshot is made, they are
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
    // A log and a spare in use, room for one more and a snapshot, and ten ID
    // files of a block each.
    options.disk_limit = Some((16 + 16 + 16 + 4 + 4 + 40) * 1024);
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
        let _ = App::decode_change(&mut Reader::new(&bytes));
        let _ = App::decode_reply(&mut Reader::new(&bytes));
        let _ = App::decode_state(&mut Reader::new(&bytes));
    }
    // A whole log of noise behind a good header, or in place of one, and
    // sometimes a snapshot of noise too.
    for seed in 0..300 {
        let mut rng = Rng(seed);
        let header = log::header(7, 0, 1, 64 * 1024, 16 * 1024);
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
        if rng.chance(20) {
            let len = rng.below(200) as usize;
            let mut snapshot: Vec<u8> = (0..len)
                .map(|_| {
                    let b = rng.next() as u8;
                    if rng.chance(70) { b % 3 } else { b }
                })
                .collect();
            if len >= 16 && rng.chance(80) {
                snapshot[..8].copy_from_slice(b"dimesna1");
                snapshot[8..16].fill(0);
            }
            // Often with a right length and checksum, to get past them.
            if len >= 92 && rng.chance(60) {
                let end = len - 4;
                // No ID files, and whole: it builds on nothing.
                snapshot[48..80].fill(0);
                snapshot[80..88].copy_from_slice(&((end - 88) as u64).to_le_bytes());
                let crc = crc32c::crc32c(&snapshot[..end]);
                snapshot[end..].copy_from_slice(&crc.to_le_bytes());
            }
            disk.plant("snapshot-0000000000000000", &snapshot);
        }
        let limits = Limits {
            retry_window_ms: rng.chance(50).then(|| rng.below(10_000)),
            ..Limits::default()
        };
        let _ = core::open::<App, (), _>(disk, 64 * 1024, limits, Faults::default());
    }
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

/// Small enough that kills land while logs are started and snapshots made.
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

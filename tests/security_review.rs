//! Proofs of concept from a security review. Each test passes while the weakness
//! it shows is still there: when one is fixed, turn its assertions round.
//!
//! They are ignored, so the normal suite is unaffected:
//!
//! ```text
//! cargo test --release --test security_review -- --ignored --nocapture --test-threads 1
//! ```

use std::fs;
use std::hint::black_box;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use dimedb::app::{App, Command, SEATS_PER_BUYER, State};
use dimedb::wire::Reader;
use dimedb::{Decode, Encode, Engine, Lookup, Options, Outcome, Program, Table, Tables, Verdict};

fn dir(name: &str) -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("security-{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    dir
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

/// A UUIDv7 made at `time`, with `n` (below 2^62) telling it apart.
fn uuid7(time: u64, n: u128) -> u128 {
    u128::from(time) << 80 | 7 << 76 | 0b10 << 62 | n
}

fn files_named(dir: &Path, prefix: &str) -> usize {
    fs::read_dir(dir)
        .unwrap()
        .filter(|e| {
            let name = e.as_ref().unwrap().file_name();
            name.to_string_lossy().starts_with(prefix)
        })
        .count()
}

const CREATE: Command = Command::CreateAccount {
    account: 1,
    balance: 1_000_000,
};
const DEBIT: Command = Command::Debit {
    account: 1,
    amount: 1,
};

/// Refused expired requests and read-only lookups must not bypass `disk_limit`
/// or write repeated WAL frames / rotate logs.
#[test]
fn refused_expired_keys_do_not_bypass_disk_limit_or_rotate_logs() {
    // 1. With `disk_limit` already exceeded (`full == true` on open), neither
    //    fixed nor sliding expired keys write any WAL batches or rotate logs.
    let dir = self::dir("expired-full");
    let mut options = Options {
        log_size: 64 << 10,
        disk_limit: Some(1),
        ..Options::default()
    };
    options.limits.retry_window_ms = Some(600_000);
    options.limits.max_rows = Some(1);
    options.limits.max_request_ids = Some(1);
    let db: Engine<App> = Engine::open(&dir, options).unwrap();
    assert!(
        db.stats().full,
        "the disk limit applies immediately on open"
    );

    let old = now_ms() - 3_600_000;
    let credit = Command::Credit {
        account: 1,
        amount: 1,
    };
    for n in 0..200 {
        let id = if n % 2 == 0 {
            uuid7(old, n)
        } else {
            uuid7(now_ms() - 600_001, n)
        };
        assert_eq!(db.call(id, credit), Ok(Outcome::DiskFull));
    }
    for n in 0..200 {
        let id = if n % 2 == 0 {
            uuid7(old, 10_000 + n)
        } else {
            uuid7(now_ms() - 600_001, 10_000 + n)
        };
        assert_eq!(db.lookup(id).unwrap(), Lookup::NotYet);
    }
    let full_stats = db.stats();
    assert_eq!(full_stats.changes, 0);
    assert_eq!(full_stats.batches, 0);
    assert_eq!(full_stats.rotations, 0);
    assert_eq!(full_stats.slices, 0);
    assert_eq!(files_named(&dir, "log-"), 1);
    assert_eq!(files_named(&dir, "ids-"), 0);
    drop(db);
    fs::remove_dir_all(&dir).unwrap();

    // 2. When not full, repeated expired keys older than `stored_ms - window`
    //    write at most one initial clock-barrier frame and zero log rotations.
    let dir = self::dir("expired-not-full");
    options.disk_limit = None;
    let db: Engine<App> = Engine::open(&dir, options).unwrap();
    for n in 0..200 {
        assert_eq!(db.call(uuid7(old, n), credit), Ok(Outcome::KeyExpired));
        thread::sleep(Duration::from_millis(1));
    }
    let after_calls = db.stats();
    assert_eq!(after_calls.changes, 0);
    assert_eq!(after_calls.rotations, 0);
    assert_eq!(after_calls.slices, 0);

    for n in 0..200 {
        let found = db.lookup(uuid7(old, 10_000 + n)).unwrap();
        assert!(matches!(found, Lookup::Never | Lookup::Forgotten));
        thread::sleep(Duration::from_millis(1));
    }
    let after_lookups = db.stats();
    assert_eq!(after_lookups.changes, 0);
    assert_eq!(after_lookups.rotations, 0);
    assert_eq!(after_lookups.slices, 0);
    assert_eq!(files_named(&dir, "log-"), 1);
    assert_eq!(files_named(&dir, "ids-"), 0);
    drop(db);
    fs::remove_dir_all(&dir).unwrap();
}

/// `lost+found`, as at the root of a mounted disk, or any other directory,
/// must not stop the database.
#[test]
fn a_subdirectory_in_the_data_directory_does_not_stop_the_database() {
    let dir = dir("subdirectory");
    fs::create_dir_all(dir.join("lost+found")).unwrap();
    let options = Options {
        log_size: 1 << 20,
        ..Options::default()
    };
    let db: Engine<App> = Engine::open(&dir, options).unwrap();
    assert!(!db.is_stopped());
    assert!(db.call(1, CREATE).is_ok());
    drop(db);
    fs::remove_dir_all(&dir).unwrap();
}

/// Database and backup directories/files are created owner-only (`0700`/`0600`).
#[test]
fn files_and_backups_are_owner_only() {
    let dir = dir("modes");
    let backup = self::dir("modes-backup");
    let options = Options {
        log_size: 1 << 20,
        ..Options::default()
    };
    let db: Engine<App> = Engine::open(&dir, options).unwrap();
    db.call(1, CREATE).unwrap();
    db.backup(&backup).unwrap();
    drop(db);

    for dir in [&dir, &backup] {
        let mode = |path: &Path| fs::metadata(path).unwrap().permissions().mode() & 0o777;
        assert_eq!(
            mode(dir) & 0o077,
            0,
            "dir {} is group/world accessible",
            dir.display()
        );
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            assert_eq!(
                mode(&path) & 0o077,
                0,
                "file {} is group/world accessible",
                path.display()
            );
        }
    }
    fs::remove_dir_all(&dir).unwrap();
    fs::remove_dir_all(&backup).unwrap();
}

/// Expired holds for a buyer are lazily cleaned up during `Reserve`, keeping
/// per-buyer index scans bounded at `O(SEATS_PER_BUYER)`.
#[test]
fn expired_holds_are_cleaned_up_so_reservations_stay_fast() {
    const SEATS: u64 = 8_000;
    let mut state = State::default();
    let mut now = 1_000;
    let make = |state: &mut State, command: Command, now: u64| {
        let Verdict::Accept(writes, _) = App::check(state, &command, now) else {
            panic!("refused: {command:?}");
        };
        for write in &writes {
            state.apply(write);
        }
    };
    make(&mut state, Command::CreateSeats { count: SEATS }, now);
    let reserve = |seat, buyer| Command::Reserve {
        seat,
        buyer,
        hold_ms: 1,
    };
    for seat in 0..SEATS {
        now += 2;
        make(&mut state, reserve(seat, 1), now);
    }
    now += 2;
    assert!(
        state.seats.find(&1).count() <= SEATS_PER_BUYER,
        "expired holds accumulated: {}",
        state.seats.find(&1).count()
    );
    assert_eq!(state.live_seats(1, now), 0);

    let time = |buyer| {
        let command = reserve(0, buyer);
        let begin = Instant::now();
        for _ in 0..200 {
            black_box(App::check(black_box(&state), black_box(&command), now));
        }
        begin.elapsed() / 200
    };
    let (heavy, light) = (time(1), time(2));
    assert!(
        heavy <= light * 8 + Duration::from_micros(5),
        "buyer 1 took {heavy:?} vs buyer 2 {light:?}"
    );
}

/// A body length near the largest number must be reported as `Corrupt`, not panic.
#[test]
fn a_checksummed_id_file_with_a_huge_length_returns_corrupt() {
    /// The body length: after the magic and four numbers.
    const LENGTH: usize = 40;
    /// The header, whose last four bytes are its checksum.
    const HEADER: usize = 60;
    let dir = dir("id-file");
    let options = Options {
        log_size: 64 << 10,
        ..Options::default()
    };
    let db: Engine<App> = Engine::open(&dir, options).unwrap();
    db.call(1, CREATE).unwrap();
    db.close().unwrap();

    let path = dir.join("ids-0000000000000000");
    let mut bytes = fs::read(&path).unwrap();
    // The end of the body comes to one less than the largest number.
    let huge = u64::MAX - HEADER as u64 - 1;
    bytes[LENGTH..LENGTH + 8].copy_from_slice(&huge.to_le_bytes());
    let crc = crc32c::crc32c(&bytes[..HEADER - 4]);
    bytes[HEADER - 4..HEADER].copy_from_slice(&crc.to_le_bytes());
    fs::write(&path, bytes).unwrap();

    let opened = Engine::<App>::open(&dir, options);
    assert!(matches!(opened, Err(dimedb::log::OpenError::Corrupt(_))));
    fs::remove_dir_all(&dir).unwrap();
}

/// A manifest with a valid checksum but a bad cursor table tag must be rejected
/// as `Corrupt` on open instead of panicking in the housekeeper later.
#[test]
fn a_checksummed_manifest_with_a_bad_cursor_returns_corrupt() {
    /// Header (16), version (4), eight numbers (64), the cursor's pass and
    /// first generation (16).
    const CURSOR_TABLE: usize = 100;
    let dir = dir("manifest");
    let options = Options {
        log_size: 64 << 10,
        ..Options::default()
    };
    let db: Engine<App> = Engine::open(&dir, options).unwrap();
    db.call(1, CREATE).unwrap();
    let mut id = 2;
    while db.stats().slices == 0 && id < 2_000 {
        db.call(id, DEBIT).unwrap();
        id += 1;
    }
    assert!(db.stats().slices > 0);
    // Lets the housekeeper catch up, so that the next step trusts the cursor.
    thread::sleep(Duration::from_millis(500));
    drop(db);

    let path = dir.join("manifest");
    let mut bytes = fs::read(&path).unwrap();
    let body = u64::from_le_bytes(bytes[8..16].try_into().unwrap()) as usize;
    let end = 16 + body;
    assert!(State::TAGS.contains(&bytes[CURSOR_TABLE]), "the offset");
    bytes[CURSOR_TABLE] = 200;
    let crc = crc32c::crc32c(&bytes[..end]);
    bytes[end..end + 4].copy_from_slice(&crc.to_le_bytes());
    fs::write(&path, bytes).unwrap();

    let opened = Engine::<App>::open(&dir, options);
    assert!(matches!(opened, Err(dimedb::log::OpenError::Corrupt(_))));
    fs::remove_dir_all(&dir).unwrap();
}

/// Zero-sized `Vec<()>` and `Table<(), Empty>` round-trip cleanly without
/// corrupting `close()` / `open()`, while unbounded ZST counts are rejected (M6).
#[test]
fn zero_sized_vec_and_unit_table_roundtrip_m6() {
    #[derive(Debug, Clone, Default, PartialEq, Eq, Encode, Decode)]
    struct Empty;

    let v = vec![(); 5];
    let mut buf = Vec::new();
    v.encode(&mut buf);
    let mut r = Reader::new(&buf);
    assert_eq!(Vec::<()>::decode(&mut r), Some(vec![(); 5]));
    assert!(r.is_empty());

    // Huge ZST count must not allocate gigabytes or hang.
    let mut bad = Vec::new();
    (u64::MAX / 2).encode(&mut bad);
    let mut r_bad = Reader::new(&bad);
    assert_eq!(Vec::<()>::decode(&mut r_bad), None);

    let mut tbl = Table::<(), Empty>::new();
    tbl.put((), Empty);
    let mut tbuf = Vec::new();
    tbl.encode(&mut tbuf);
    let mut tr = Reader::new(&tbuf);
    let decoded = Table::<(), Empty>::decode(&mut tr).expect("Table<(), Empty> must decode");
    assert_eq!(decoded.get(&()), Some(&Empty));
}

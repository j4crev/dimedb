//! redb inside this process: atomic one-unit transfers between two funded
//! accounts, on disk with their request IDs before confirmation, and a seat rush.
//!
//! ```text
//! redb run <dir> [seconds per measurement]
//! redb spread <dir> <accounts> [seconds per measurement]
//! ```
//!
//! `run` transfers on one hot pair; `spread` draws distinct random endpoints
//! (and optional hot-account contention via `CONTENTION`, plus `OUTSTANDING`)
//! as in `bench spread`. Neither rate counts the two legs as two transfers.
//!
//! `REDB_CACHE_MB` sets redb's in-memory read/write page cache in MiB (default:
//! redb's built-in 1 GiB). Every committed write transaction uses redb's
//! default `Durability::Immediate` (fsync on commit).
//!
//! Transfers are written in two ways:
//!
//! - `each`: every transfer is its own write transaction, made by as many
//!   threads as there are requests outstanding (serialized by redb's single-writer
//!   lock).
//! - `batch`: one thread puts whatever has queued, up to 1000 commands, in one
//!   write transaction, as dimeDB does with its log.
//!
//! Results are printed as `RESULT key=value ...` lines.

use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use dimedb::app::{Command, SEATS_PER_BUYER};
use dimedb::wire::{Encode, hash128};
use redb::{
    Database, ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition,
    WriteTransaction,
};

const START: u64 = 1_000_000_000_000;
const HOT: u64 = 1;
const DESTINATION: u64 = 2;
const NO_BUYER: u64 = u64::MAX;
const WARMUP: Duration = Duration::from_secs(1);
/// Commands in one transaction, at most.
const MAX_BATCH: usize = 1000;

/// account_id -> (balance, debited, credited)
const ACCOUNTS: TableDefinition<u64, (u64, u64, u64)> = TableDefinition::new("account");
/// seat_id -> (buyer or NO_BUYER, until_ms)
const SEATS: TableDefinition<u64, (u64, u64)> = TableDefinition::new("seat");
/// (buyer, seat_id) -> () secondary index for seat_buyer count
const SEAT_BUYERS: TableDefinition<(u64, u64), ()> = TableDefinition::new("seat_buyer");
/// request_id -> (command_hash, reply)
const REQUESTS: TableDefinition<u128, (u128, u64)> = TableDefinition::new("request");

type Error = Box<dyn std::error::Error + Send + Sync>;

fn main() -> Result<(), Error> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match args[..] {
        ["run", dir] => run(Path::new(dir), 5),
        ["run", dir, seconds] => run(Path::new(dir), seconds.parse().expect("seconds")),
        ["spread", dir, accounts] => spread(Path::new(dir), accounts.parse().expect("accounts"), 5),
        ["spread", dir, accounts, seconds] => spread(
            Path::new(dir),
            accounts.parse().expect("accounts"),
            seconds.parse().expect("seconds"),
        ),
        _ => {
            eprintln!("usage: redb run <dir> [seconds] | redb spread <dir> <accounts> [seconds]");
            std::process::exit(2);
        }
    }
}

fn setting(name: &str) -> Option<usize> {
    let value = std::env::var(name).ok().filter(|v| !v.is_empty())?;
    Some(
        value
            .parse()
            .unwrap_or_else(|_| panic!("{name} must be a number")),
    )
}

fn numbers(name: &str, default: &str) -> Vec<u64> {
    let raw = std::env::var(name).unwrap_or_else(|_| default.to_string());
    let text = if raw.trim().is_empty() { default } else { &raw };
    let list: Vec<u64> = text
        .split(|c: char| c.is_whitespace() || c == ',')
        .filter(|w| !w.is_empty())
        .map(|w| {
            w.parse()
                .unwrap_or_else(|_| panic!("{name}: bad number {w}"))
        })
        .collect();
    assert!(!list.is_empty(), "{name} must not be empty");
    list
}

fn open_db(dir: &Path) -> Result<Database, Error> {
    let mut builder = Database::builder();
    if let Some(mb) = setting("REDB_CACHE_MB") {
        builder.set_cache_size(mb * 1024 * 1024);
    }
    Ok(builder.create(dir.join("db.redb"))?)
}

/// An empty database with all tables initialized.
fn fresh(dir: &Path) -> Result<Database, Error> {
    let _ = fs::remove_dir_all(dir);
    fs::create_dir_all(dir)?;
    let db = open_db(dir)?;
    let tx = db.begin_write()?;
    {
        let _ = tx.open_table(ACCOUNTS)?;
        let _ = tx.open_table(SEATS)?;
        let _ = tx.open_table(SEAT_BUYERS)?;
        let _ = tx.open_table(REQUESTS)?;
    }
    tx.commit()?;
    // Let the disk settle, as for dimeDB and SQLite.
    thread::sleep(Duration::from_secs(1));
    Ok(db)
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("a clock")
        .as_millis() as u64
}

/// Does one command, inside a write transaction the caller commits. True if it
/// was accepted, now or before.
fn apply(tx: &WriteTransaction, request_id: u128, command: &Command) -> Result<bool, Error> {
    let mut encoded = Vec::new();
    command.encode(&mut encoded);
    let hash = hash128(&encoded);

    let mut requests = tx.open_table(REQUESTS)?;
    if let Some(stored) = requests.get(request_id)? {
        let (stored_hash, _) = stored.value();
        return Ok(stored_hash == hash);
    }

    let reply: Option<u64> = match *command {
        Command::Transfer { from, to, amount } => {
            if from == to || amount == 0 {
                return Ok(false);
            }
            let mut accounts = tx.open_table(ACCOUNTS)?;
            let Some(src) = accounts.get(from)?.map(|v| v.value()) else {
                return Ok(false);
            };
            if src.0 < amount {
                return Ok(false);
            }
            let Some(dst) = accounts.get(to)?.map(|v| v.value()) else {
                return Ok(false);
            };
            let new_dst_balance = match dst.0.checked_add(amount) {
                Some(v) => v,
                None => return Ok(false),
            };
            let new_src_debited = src.1.saturating_add(amount);
            let new_dst_credited = dst.2.saturating_add(amount);
            accounts.insert(from, (src.0 - amount, new_src_debited, src.2))?;
            accounts.insert(to, (new_dst_balance, dst.1, new_dst_credited))?;
            Some(1)
        }
        Command::Reserve {
            seat,
            buyer,
            hold_ms,
        } => {
            let now = now_ms();
            let mut seats = tx.open_table(SEATS)?;
            let mut seat_buyers = tx.open_table(SEAT_BUYERS)?;
            let Some((cur_buyer, cur_until)) = seats.get(seat)?.map(|v| v.value()) else {
                return Ok(false);
            };
            if cur_buyer != NO_BUYER && cur_until > now {
                return Ok(false);
            }
            // Count active holds for this buyer using the (buyer, seat) index.
            let mut held = 0usize;
            for entry in seat_buyers.range((buyer, 0)..=(buyer, u64::MAX))? {
                let (key_guard, _) = entry?;
                let (_, s) = key_guard.value();
                if let Some((_, until)) = seats.get(s)?.map(|v| v.value())
                    && until > now
                {
                    held += 1;
                    if held >= SEATS_PER_BUYER {
                        return Ok(false);
                    }
                }
            }
            if cur_buyer != NO_BUYER {
                seat_buyers.remove((cur_buyer, seat))?;
            }
            let until = now.saturating_add(hold_ms);
            seats.insert(seat, (buyer, until))?;
            seat_buyers.insert((buyer, seat), ())?;
            Some(until)
        }
        _ => unreachable!("not benchmarked"),
    };

    let Some(reply) = reply else {
        return Ok(false);
    };
    requests.insert(request_id, (hash, reply))?;
    Ok(true)
}

#[derive(Default)]
struct Written {
    batches: AtomicU64,
    commands: AtomicU64,
}

struct Request {
    slot: usize,
    id: u128,
    command: Command,
}

/// Puts whatever has arrived during the last transaction in the next.
fn writer(
    db: &Database,
    inbox: Receiver<Request>,
    outbox: Sender<(usize, bool)>,
    written: &Written,
) -> Result<(), Error> {
    let mut batch = Vec::with_capacity(MAX_BATCH);
    let mut answers = Vec::with_capacity(MAX_BATCH);
    while let Ok(first) = inbox.recv() {
        batch.push(first);
        batch.extend(inbox.try_iter().take(MAX_BATCH - 1));
        let tx = db.begin_write()?;
        for request in &batch {
            let accepted = apply(&tx, request.id, &request.command)?;
            answers.push((request.slot, accepted));
        }
        tx.commit()?;
        written.batches.fetch_add(1, Ordering::Relaxed);
        written
            .commands
            .fetch_add(batch.len() as u64, Ordering::Relaxed);
        batch.clear();
        for answer in answers.drain(..) {
            let _ = outbox.send(answer);
        }
    }
    Ok(())
}

/// The value `p` percent of the way up a sorted list.
fn percentile(sorted: &[u64], p: usize) -> u64 {
    sorted
        .get((sorted.len() * p / 100).min(sorted.len().saturating_sub(1)))
        .copied()
        .unwrap_or(0)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Each,
    Batch,
}

struct Load {
    /// Transfers confirmed, warm-up and tail included.
    confirmed: u64,
    /// Microseconds, for those confirmed while measuring.
    latencies: Vec<u64>,
    mean_batch: f64,
}

const HOT_TRANSFER: Command = Command::Transfer {
    from: HOT,
    to: DESTINATION,
    amount: 1,
};

/// `threads` threads, each making one write transaction after another.
fn each(db: Arc<Database>, threads: usize, seconds: u64) -> Result<Load, Error> {
    let next_id = AtomicU64::new(1000);
    let from = Instant::now() + WARMUP;
    let until = from + Duration::from_secs(seconds);
    let results: Vec<Result<(u64, Vec<u64>), Error>> = thread::scope(|scope| {
        let workers: Vec<_> = (0..threads)
            .map(|_| {
                let db = db.clone();
                let next_id = &next_id;
                scope.spawn(move || {
                    let (mut confirmed, mut latencies) = (0, Vec::new());
                    loop {
                        let sent = Instant::now();
                        if sent >= until {
                            return Ok((confirmed, latencies));
                        }
                        let id = next_id.fetch_add(1, Ordering::Relaxed);
                        let tx = db.begin_write()?;
                        assert!(apply(&tx, id.into(), &HOT_TRANSFER)?, "refused");
                        tx.commit()?;
                        confirmed += 1;
                        let now = Instant::now();
                        if now >= from && now < until {
                            latencies.push((now - sent).as_micros() as u64);
                        }
                    }
                })
            })
            .collect();
        workers
            .into_iter()
            .map(|w| w.join().expect("a worker failed"))
            .collect()
    });
    let mut load = Load {
        confirmed: 0,
        latencies: Vec::new(),
        mean_batch: 1.0,
    };
    for result in results {
        let (confirmed, latencies) = result?;
        load.confirmed += confirmed;
        load.latencies.extend(latencies);
    }
    Ok(load)
}

/// One writer, with `outstanding` requests in flight. `next` gives each its
/// request ID and command.
fn batched(
    db: &Database,
    outstanding: usize,
    seconds: u64,
    next: &mut dyn FnMut() -> (u128, Command),
) -> Result<Load, Error> {
    let written = Written::default();
    thread::scope(|scope| {
        let (to, inbox) = mpsc::channel();
        let (outbox, from) = mpsc::channel();
        let written = &written;
        let writing = scope.spawn(move || writer(db, inbox, outbox, written));
        let mut send = |slot: usize| {
            let (id, command) = next();
            let request = Request { slot, id, command };
            to.send(request).expect("a writer");
        };
        let counts = || {
            (
                written.batches.load(Ordering::Relaxed),
                written.commands.load(Ordering::Relaxed),
            )
        };
        let begin = Instant::now();
        let from_time = begin + WARMUP;
        let until = from_time + Duration::from_secs(seconds);
        let mut sent: Vec<Instant> = (0..outstanding)
            .map(|slot| {
                let at = Instant::now();
                send(slot);
                at
            })
            .collect();
        let mut in_flight = outstanding;
        let mut confirmed = 0;
        let mut latencies = Vec::new();
        let (mut first, mut last) = (None, None);
        while in_flight > 0 {
            let (slot, accepted) = from.recv_timeout(Duration::from_secs(30)).expect("a reply");
            assert!(accepted, "refused");
            confirmed += 1;
            let now = Instant::now();
            if now >= from_time && now < until {
                first.get_or_insert_with(counts);
                latencies.push((now - sent[slot]).as_micros() as u64);
            }
            if now < until {
                sent[slot] = now;
                send(slot);
            } else {
                last.get_or_insert_with(counts);
                in_flight -= 1;
            }
        }
        drop(to);
        writing.join().expect("the writer failed")?;
        let (first, last) = (first.expect("no replies"), last.expect("no replies"));
        Ok(Load {
            confirmed,
            latencies,
            mean_batch: (last.1 - first.1) as f64 / (last.0 - first.0).max(1) as f64,
        })
    })
}

fn run(dir: &Path, seconds: u64) -> Result<(), Error> {
    assert!(seconds > 0, "seconds must be positive");
    println!(
        "# redb durability=Immediate cache_mb={}",
        setting("REDB_CACHE_MB").map_or_else(|| "default".to_string(), |m| m.to_string())
    );
    for outstanding in [1, 16, 64, 256] {
        hot(&dir.join("hot"), Mode::Each, outstanding, seconds)?;
    }
    for outstanding in [1, 16, 64, 256, 1000, 10_000] {
        hot(&dir.join("hot"), Mode::Batch, outstanding, seconds)?;
    }
    for outstanding in [10_000, 250] {
        rush(&dir.join("rush"), outstanding)?;
    }
    Ok(())
}

/// Experiment A: every request pays the same destination from the same source.
fn hot(dir: &Path, mode: Mode, outstanding: usize, seconds: u64) -> Result<(), Error> {
    let db = Arc::new(fresh(dir)?);
    {
        let tx = db.begin_write()?;
        {
            let mut accounts = tx.open_table(ACCOUNTS)?;
            accounts.insert(HOT, (START, 0, 0))?;
            accounts.insert(DESTINATION, (START, 0, 0))?;
        }
        tx.commit()?;
    }
    let mut load = match mode {
        Mode::Each => each(db.clone(), outstanding, seconds)?,
        Mode::Batch => {
            let mut next_id = 1000;
            batched(&db, outstanding, seconds, &mut || {
                next_id += 1;
                (next_id, HOT_TRANSFER)
            })?
        }
    };
    drop(db);

    // Reopen fresh to verify durability on disk.
    let db = open_db(dir)?;
    let rtx = db.begin_read()?;
    let accounts = rtx.open_table(ACCOUNTS)?;
    let requests = rtx.open_table(REQUESTS)?;
    let confirmed = load.confirmed;
    assert_eq!(
        accounts.get(HOT)?.map(|v| v.value()),
        Some((START - confirmed, confirmed, 0))
    );
    assert_eq!(
        accounts.get(DESTINATION)?.map(|v| v.value()),
        Some((START + confirmed, 0, confirmed))
    );
    assert_eq!(requests.len()?, confirmed);
    drop(rtx);
    drop(db);
    fs::remove_dir_all(dir)?;

    load.latencies.sort_unstable();
    println!(
        "RESULT system=redb scenario=hot-transfer mode={} outstanding={outstanding} transfers_s={} p50_us={} p99_us={} batch={:.1} verified=yes",
        match mode {
            Mode::Each => "each",
            Mode::Batch => "batch",
        },
        load.latencies.len() as u64 / seconds,
        percentile(&load.latencies, 50),
        percentile(&load.latencies, 99),
        load.mean_batch
    );
    Ok(())
}

/// Experiment B: 10,000 buyers each ask once for one of 500 seats.
fn rush(dir: &Path, outstanding: usize) -> Result<(), Error> {
    const BUYERS: u64 = 10_000;
    const SEATS_COUNT: u64 = 500;
    let db = fresh(dir)?;
    {
        let tx = db.begin_write()?;
        {
            let mut seats = tx.open_table(SEATS)?;
            for seat in 0..SEATS_COUNT {
                seats.insert(seat, (NO_BUYER, 0))?;
            }
        }
        tx.commit()?;
    }
    let written = Written::default();
    let rushed: Result<_, Error> = thread::scope(|scope| {
        let (to, inbox) = mpsc::channel();
        let (outbox, from) = mpsc::channel();
        let written = &written;
        let writer_db = &db;
        let writing = scope.spawn(move || writer(writer_db, inbox, outbox, written));
        let mut random = 0x2545f4914f6cdd1du64;
        let begin = Instant::now();
        let mut sent = Vec::with_capacity(BUYERS as usize);
        let mut send = |sent: &mut Vec<Instant>| {
            let buyer = sent.len() as u64;
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            let command = Command::Reserve {
                seat: random % SEATS_COUNT,
                buyer,
                hold_ms: 600_000,
            };
            sent.push(Instant::now());
            let request = Request {
                slot: buyer as usize,
                id: u128::from(100 + buyer),
                command,
            };
            to.send(request).expect("a writer");
        };
        for _ in 0..outstanding.min(BUYERS as usize) {
            send(&mut sent);
        }
        let mut winners = 0;
        let mut latencies = Vec::new();
        while latencies.len() < BUYERS as usize {
            let (buyer, accepted) = from.recv_timeout(Duration::from_secs(30)).expect("a reply");
            latencies.push(sent[buyer].elapsed().as_micros() as u64);
            winners += u64::from(accepted);
            if sent.len() < BUYERS as usize {
                send(&mut sent);
            }
        }
        let total = begin.elapsed();
        drop(to);
        writing.join().expect("the writer failed")?;
        Ok((winners, total, latencies))
    });
    let (winners, total, mut latencies) = rushed?;
    drop(db);

    let db = open_db(dir)?;
    let rtx = db.begin_read()?;
    let seats = rtx.open_table(SEATS)?;
    let requests = rtx.open_table(REQUESTS)?;
    assert!(winners <= SEATS_COUNT);
    let mut held = 0u64;
    let mut buyers = std::collections::HashSet::new();
    for entry in seats.iter()? {
        let (_, val) = entry?;
        let (buyer, _) = val.value();
        if buyer != NO_BUYER {
            held += 1;
            buyers.insert(buyer);
        }
    }
    assert_eq!(held, winners);
    assert_eq!(buyers.len() as u64, winners);
    assert_eq!(requests.len()?, winners);
    drop(rtx);
    drop(db);
    fs::remove_dir_all(dir)?;

    latencies.sort_unstable();
    println!(
        "RESULT system=redb scenario=rush outstanding={outstanding} total_ms={:.1} winners={winners} p50_us={} p99_us={} verified=yes",
        total.as_secs_f64() * 1000.0,
        percentile(&latencies, 50),
        percentile(&latencies, 99)
    );
    Ok(())
}

/// Experiment E: payments between distinct random accounts among many.
fn spread(dir: &Path, accounts: u64, seconds: u64) -> Result<(), Error> {
    assert!(accounts >= 2, "spread needs at least two accounts");
    assert!(seconds > 0, "seconds must be positive");
    let levels = numbers("OUTSTANDING", "1 16 256 1000 10000");
    let contentions = numbers("CONTENTION", "0");
    assert!(
        levels.iter().all(|&n| n > 0),
        "OUTSTANDING must be positive"
    );
    assert!(
        contentions.iter().all(|&c| c <= 100),
        "CONTENTION is a percentage, 0 to 100"
    );

    let db = fresh(dir)?;
    let filling = Instant::now();
    // Seed in chunks of 100k to keep peak memory reasonable during initial load.
    const SEED_CHUNK: u64 = 100_000;
    let mut start = 0;
    while start < accounts {
        let end = (start + SEED_CHUNK).min(accounts);
        let tx = db.begin_write()?;
        {
            let mut table = tx.open_table(ACCOUNTS)?;
            for account in start..end {
                table.insert(account, (START, 0, 0))?;
            }
        }
        tx.commit()?;
        start = end;
    }
    let fill_s = filling.elapsed().as_secs();
    thread::sleep(Duration::from_secs(1));

    let mut random = 0x9e3779b97f4a7c15u64;
    let mut draw = || {
        random ^= random << 13;
        random ^= random >> 7;
        random ^= random << 17;
        random
    };
    let mut next_id: u128 = 1000;
    let mut loads = Vec::new();
    for &contention in &contentions {
        for &outstanding in &levels {
            let load = batched(&db, outstanding as usize, seconds, &mut || {
                let (from, to) = if draw() % 100 < contention {
                    (1 + draw() % (accounts - 1), 0)
                } else {
                    let from = draw() % accounts;
                    let other = draw() % (accounts - 1);
                    (from, other + u64::from(other >= from))
                };
                next_id += 1;
                let command = Command::Transfer {
                    from,
                    to,
                    amount: 1,
                };
                (next_id, command)
            })?;
            loads.push((contention, outstanding, load));
        }
    }
    drop(db);

    let begin = Instant::now();
    let db = open_db(dir)?;
    {
        let rtx = db.begin_read()?;
        let table = rtx.open_table(ACCOUNTS)?;
        let _ = table.get(0)?.expect("account 0");
    }
    let reopen_ms = begin.elapsed().as_millis();

    let confirmed: u64 = loads.iter().map(|(_, _, load)| load.confirmed).sum();
    let rtx = db.begin_read()?;
    let table = rtx.open_table(ACCOUNTS)?;
    let requests = rtx.open_table(REQUESTS)?;
    let (mut rows, mut sent, mut received, mut inconsistent) = (0u64, 0u128, 0u128, 0u64);
    for entry in table.iter()? {
        let (_, val) = entry?;
        let (balance, debited, credited) = val.value();
        rows += 1;
        sent += u128::from(debited);
        received += u128::from(credited);
        if u128::from(balance) + u128::from(debited) != u128::from(START) + u128::from(credited) {
            inconsistent += 1;
        }
    }
    assert_eq!(
        (rows, sent, received, inconsistent),
        (accounts, u128::from(confirmed), u128::from(confirmed), 0)
    );
    assert_eq!(requests.len()?, confirmed);
    drop(rtx);
    drop(db);
    fs::remove_dir_all(dir)?;

    let cache_mb = setting("REDB_CACHE_MB").unwrap_or(1024);
    for (contention, outstanding, mut load) in loads {
        load.latencies.sort_unstable();
        println!(
            "RESULT system=redb scenario=spread-transfer accounts={accounts} contention={contention} mode=batch outstanding={outstanding} transfers_s={} p50_us={} p99_us={} batch={:.1} reopen_ms={reopen_ms} fill_s={fill_s} cache_mb={cache_mb} verified=yes",
            load.latencies.len() as u64 / seconds,
            percentile(&load.latencies, 50),
            percentile(&load.latencies, 99),
            load.mean_batch
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn both_legs_and_request_commit_or_roll_back_together() -> Result<(), Error> {
        let dir = std::env::temp_dir().join(format!("dimedb-redb-test-{}", std::process::id()));
        let db = fresh(&dir)?;
        {
            let tx = db.begin_write()?;
            {
                let mut accounts = tx.open_table(ACCOUNTS)?;
                accounts.insert(1, (1, 0, 0))?;
                accounts.insert(2, (1, 0, 0))?;
            }
            tx.commit()?;
        }
        let balances = |db: &Database| -> Result<(u64, u64, u64), Error> {
            let rtx = db.begin_read()?;
            let accounts = rtx.open_table(ACCOUNTS)?;
            let requests = rtx.open_table(REQUESTS)?;
            Ok((
                accounts.get(1)?.unwrap().value().0,
                accounts.get(2)?.unwrap().value().0,
                requests.len()?,
            ))
        };

        // Uncommitted write transaction rolls back on drop.
        {
            let tx = db.begin_write()?;
            assert!(apply(&tx, 7, &HOT_TRANSFER)?);
            drop(tx);
        }
        assert_eq!(balances(&db)?, (1, 1, 0));

        let tx = db.begin_write()?;
        let missing = Command::Transfer {
            from: 1,
            to: 3,
            amount: 1,
        };
        assert!(!apply(&tx, 6, &missing)?);
        assert!(apply(&tx, 7, &HOT_TRANSFER)?);
        assert!(apply(&tx, 7, &HOT_TRANSFER)?); // replay, not another payment
        assert!(!apply(&tx, 8, &HOT_TRANSFER)?); // insufficient funds
        tx.commit()?;
        assert_eq!(balances(&db)?, (0, 2, 1));

        drop(db);
        let _ = fs::remove_dir_all(&dir);
        Ok(())
    }
}

//! SQLite inside this process: atomic one-unit transfers between two funded
//! accounts, on disk with their request IDs before confirmation, and a seat rush.
//!
//! ```text
//! sqlite run <dir> [seconds per measurement]
//! sqlite spread <dir> <accounts> [seconds per measurement]
//! ```
//!
//! `run` transfers on one hot pair; `spread` draws distinct random endpoints
//! as in `bench spread`. Neither rate counts the two legs as two transfers.
//!
//! `SQLITE_CACHE_MB` sets the page cache (SQLite's default is 2 MB), and
//! `SQLITE_CHECKPOINT_PAGES` how long the write-ahead log grows before it is
//! copied into the database (1000 pages).
//!
//! The journal is a write-ahead log with `synchronous=FULL`, so every commit is
//! flushed. Transfers are written in two ways:
//!
//! - `each`: every transfer is its own transaction, made by as many threads as
//!   there are requests outstanding, each with its own connection.
//! - `batch`: one thread puts whatever has queued, up to 1000 commands, in one
//!   transaction, as dimeDB does with its log.
//!
//! Results are printed as `RESULT key=value ...` lines.

use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use dimedb::app::{Command, SEATS_PER_BUYER};
use dimedb::wire::{Encode, hash128};
use rusqlite::{Connection, OptionalExtension, params};

const START: i64 = 1_000_000_000_000;
const HOT: u64 = 1;
const DESTINATION: u64 = 2;
const WARMUP: Duration = Duration::from_secs(1);
/// Commands in one transaction, at most.
const MAX_BATCH: usize = 1000;

const SCHEMA: &str = "
    create table account (
        id      integer primary key,
        balance integer not null check (balance >= 0),
        debited integer not null default 0,
        credited integer not null default 0
    );
    create table seat (id integer primary key, buyer integer, until_ms integer);
    create index seat_buyer on seat (buyer);
    create table request (
        id    blob primary key,
        hash  blob not null,
        reply integer not null
    ) without rowid;";

fn main() -> rusqlite::Result<()> {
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
            eprintln!(
                "usage: sqlite run <dir> [seconds] | sqlite spread <dir> <accounts> [seconds]"
            );
            std::process::exit(2);
        }
    }
}

fn run(dir: &Path, seconds: u64) -> rusqlite::Result<()> {
    assert!(seconds > 0, "seconds must be positive");
    let db = fresh(&dir.join("settings"))?;
    let journal: String = db.query_row("pragma journal_mode", [], |r| r.get(0))?;
    let synchronous: i64 = db.query_row("pragma synchronous", [], |r| r.get(0))?;
    // 2 is FULL.
    assert_eq!((journal.as_str(), synchronous), ("wal", 2));
    println!(
        "# sqlite {} journal_mode={journal} synchronous=FULL",
        rusqlite::version()
    );
    drop(db);
    fs::remove_dir_all(dir.join("settings")).expect("remove");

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

fn connect(dir: &Path) -> rusqlite::Result<Connection> {
    let db = Connection::open(dir.join("db"))?;
    db.busy_timeout(Duration::from_secs(60))?;
    db.query_row("pragma journal_mode = wal", [], |_| Ok(()))?;
    db.pragma_update(None, "synchronous", "full")?;
    if let Some(mb) = setting("SQLITE_CACHE_MB") {
        // A negative size is in KiB.
        db.pragma_update(None, "cache_size", -mb * 1024)?;
    }
    if let Some(pages) = setting("SQLITE_CHECKPOINT_PAGES") {
        db.query_row(&format!("pragma wal_autocheckpoint = {pages}"), [], |_| {
            Ok(())
        })?;
    }
    Ok(db)
}

fn setting(name: &str) -> Option<i64> {
    let value = std::env::var(name).ok().filter(|v| !v.is_empty())?;
    Some(
        value
            .parse()
            .unwrap_or_else(|_| panic!("{name} must be a number")),
    )
}

/// An empty database.
fn fresh(dir: &Path) -> rusqlite::Result<Connection> {
    let _ = fs::remove_dir_all(dir);
    fs::create_dir_all(dir).expect("create");
    let db = connect(dir)?;
    db.execute_batch(SCHEMA)?;
    // Let the disk settle, as for dimeDB.
    thread::sleep(Duration::from_secs(1));
    Ok(db)
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("a clock")
        .as_millis() as u64
}

fn run_cached(db: &Connection, sql: &str) -> rusqlite::Result<()> {
    db.prepare_cached(sql)?.execute([])?;
    Ok(())
}

/// Does one command, inside a transaction the caller commits. True if it was
/// accepted, now or before.
fn apply(db: &Connection, request_id: u128, command: &Command) -> rusqlite::Result<bool> {
    let id = request_id.to_be_bytes();
    let mut encoded = Vec::new();
    command.encode(&mut encoded);
    let hash = hash128(&encoded).to_be_bytes();
    let seen: Option<[u8; 16]> = db
        .prepare_cached("select hash from request where id = ?1")?
        .query_row([id], |r| r.get(0))
        .optional()?;
    if let Some(stored) = seen {
        return Ok(stored == hash);
    }
    // SQLite's numbers are signed; every one here is small enough.
    let signed = |n: u64| n as i64;
    let reply: Option<i64> = match *command {
        Command::Transfer { from, to, amount } => {
            // Check all refusal conditions before changing either account. The
            // caller's write transaction also covers the credit and request ID.
            if from == to
                || amount == 0
                || db
                    .prepare_cached(
                        "update account set balance = balance - ?2, debited = debited + ?2
                 where id = ?1 and balance >= ?2 and exists (select 1 from account where id = ?3)",
                    )?
                    .execute(params![signed(from), signed(amount), signed(to)])?
                    == 0
            {
                return Ok(false);
            }
            let changed = db.prepare_cached(
                "update account set balance = balance + ?2, credited = credited + ?2 where id = ?1",
            )?.execute(params![signed(to), signed(amount)])?;
            assert_eq!(changed, 1, "destination disappeared inside the transaction");
            Some(1) // Reply::Ok; no extra balance read.
        }
        Command::Reserve {
            seat,
            buyer,
            hold_ms,
        } => {
            let now = signed(now_ms());
            db.prepare_cached(
                "update seat set buyer = ?2, until_ms = ?3
                 where id = ?1 and (buyer is null or until_ms <= ?4)
                   and (select count(*) from seat where buyer = ?2 and until_ms > ?4) < ?5
                 returning until_ms",
            )?
            .query_row(
                params![
                    signed(seat),
                    signed(buyer),
                    now + signed(hold_ms),
                    now,
                    SEATS_PER_BUYER as i64
                ],
                |r| r.get(0),
            )
            .optional()?
        }
        _ => unreachable!("not benchmarked"),
    };
    let Some(reply) = reply else {
        return Ok(false);
    };
    db.prepare_cached("insert into request (id, hash, reply) values (?1, ?2, ?3)")?
        .execute(params![id, hash, reply])?;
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
    db: &mut Connection,
    inbox: Receiver<Request>,
    outbox: Sender<(usize, bool)>,
    written: &Written,
) -> rusqlite::Result<()> {
    let mut batch = Vec::with_capacity(MAX_BATCH);
    let mut answers = Vec::with_capacity(MAX_BATCH);
    while let Ok(first) = inbox.recv() {
        batch.push(first);
        batch.extend(inbox.try_iter().take(MAX_BATCH - 1));
        run_cached(db, "begin immediate")?;
        for request in &batch {
            let accepted = apply(db, request.id, &request.command)?;
            answers.push((request.slot, accepted));
        }
        run_cached(db, "commit")?;
        written.batches.fetch_add(1, Ordering::Relaxed);
        written
            .commands
            .fetch_add(batch.len() as u64, Ordering::Relaxed);
        batch.clear();
        for answer in answers.drain(..) {
            // Fails only when nobody is left to tell.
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

/// `threads` connections, each making one transaction after another.
fn each(dir: &Path, threads: usize, seconds: u64) -> rusqlite::Result<Load> {
    let connections = (0..threads)
        .map(|_| connect(dir))
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let next_id = AtomicU64::new(1000);
    let from = Instant::now() + WARMUP;
    let until = from + Duration::from_secs(seconds);
    let results: Vec<rusqlite::Result<(u64, Vec<u64>)>> = thread::scope(|scope| {
        let workers: Vec<_> = connections
            .into_iter()
            .map(|db| {
                let next_id = &next_id;
                scope.spawn(move || {
                    let (mut confirmed, mut latencies) = (0, Vec::new());
                    loop {
                        let sent = Instant::now();
                        if sent >= until {
                            return Ok((confirmed, latencies));
                        }
                        let id = next_id.fetch_add(1, Ordering::Relaxed);
                        run_cached(&db, "begin immediate")?;
                        assert!(apply(&db, id.into(), &HOT_TRANSFER)?, "refused");
                        run_cached(&db, "commit")?;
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
    db: &mut Connection,
    outstanding: usize,
    seconds: u64,
    next: &mut dyn FnMut() -> (u128, Command),
) -> rusqlite::Result<Load> {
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

fn one(db: &Connection, sql: &str) -> rusqlite::Result<i64> {
    db.query_row(sql, [], |r| r.get(0))
}

/// Experiment A: every request pays the same destination from the same source.
fn hot(dir: &Path, mode: Mode, outstanding: usize, seconds: u64) -> rusqlite::Result<()> {
    let db = fresh(dir)?;
    db.execute(
        "insert into account (id, balance) values (?1, ?3), (?2, ?3)",
        params![HOT as i64, DESTINATION as i64, START],
    )?;
    let mut load = match mode {
        Mode::Each => {
            drop(db);
            each(dir, outstanding, seconds)?
        }
        Mode::Batch => {
            let mut db = db;
            let mut next_id = 1000;
            batched(&mut db, outstanding, seconds, &mut || {
                next_id += 1;
                (next_id, HOT_TRANSFER)
            })?
        }
    };
    // Checked by a new connection, once all the others are closed.
    let db = connect(dir)?;
    let confirmed = load.confirmed as i64;
    let account = |id: u64| -> rusqlite::Result<(i64, i64, i64)> {
        db.query_row(
            "select balance, debited, credited from account where id = ?1",
            [id as i64],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
    };
    assert_eq!(account(HOT)?, (START - confirmed, confirmed, 0));
    assert_eq!(account(DESTINATION)?, (START + confirmed, 0, confirmed));
    assert_eq!(one(&db, "select count(*) from request")?, confirmed);
    drop(db);
    fs::remove_dir_all(dir).expect("remove");
    load.latencies.sort_unstable();
    println!(
        "RESULT system=sqlite scenario=hot-transfer mode={} outstanding={outstanding} transfers_s={} p50_us={} p99_us={} batch={:.1} verified=yes",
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
fn rush(dir: &Path, outstanding: usize) -> rusqlite::Result<()> {
    const BUYERS: u64 = 10_000;
    const SEATS: u64 = 500;
    let mut db = fresh(dir)?;
    run_cached(&db, "begin")?;
    for seat in 0..SEATS {
        db.execute("insert into seat (id) values (?1)", [seat as i64])?;
    }
    run_cached(&db, "commit")?;
    let written = Written::default();
    let rushed: rusqlite::Result<_> = thread::scope(|scope| {
        let (to, inbox) = mpsc::channel();
        let (outbox, from) = mpsc::channel();
        let written = &written;
        let writer_db = &mut db;
        let writing = scope.spawn(move || writer(writer_db, inbox, outbox, written));
        // The same seats in the same order as for dimeDB.
        let mut random = 0x2545f4914f6cdd1du64;
        let begin = Instant::now();
        let mut sent = Vec::with_capacity(BUYERS as usize);
        let mut send = |sent: &mut Vec<Instant>| {
            let buyer = sent.len() as u64;
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            let command = Command::Reserve {
                seat: random % SEATS,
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
    let db = connect(dir)?;
    assert!(winners <= SEATS);
    let want = winners as i64;
    let held = "select count(*) from seat where buyer is not null";
    assert_eq!(one(&db, held)?, want);
    let buyers = "select count(distinct buyer) from seat";
    assert_eq!(one(&db, buyers)?, want);
    assert_eq!(one(&db, "select count(*) from request")?, want);
    drop(db);
    fs::remove_dir_all(dir).expect("remove");
    latencies.sort_unstable();
    println!(
        "RESULT system=sqlite scenario=rush outstanding={outstanding} total_ms={:.1} winners={winners} p50_us={} p99_us={} verified=yes",
        total.as_secs_f64() * 1000.0,
        percentile(&latencies, 50),
        percentile(&latencies, 99)
    );
    Ok(())
}

/// Experiment E: payments between distinct random accounts among many.
fn spread(dir: &Path, accounts: u64, seconds: u64) -> rusqlite::Result<()> {
    assert!(accounts >= 2, "spread needs at least two accounts");
    assert!(seconds > 0, "seconds must be positive");
    let mut db = fresh(dir)?;
    let filling = Instant::now();
    run_cached(&db, "begin")?;
    {
        let mut insert = db.prepare("insert into account (id, balance) values (?1, ?2)")?;
        for account in 0..accounts {
            insert.execute(params![account as i64, START])?;
        }
    }
    run_cached(&db, "commit")?;
    let fill_s = filling.elapsed().as_secs();
    thread::sleep(Duration::from_secs(1));
    // As SQLite has them, whatever was asked for.
    let cache: i64 = one(&db, "pragma cache_size")?;
    let cache_kb = if cache < 0 {
        -cache
    } else {
        cache * one(&db, "pragma page_size")? / 1024
    };
    let checkpoint_pages = one(&db, "pragma wal_autocheckpoint")?;

    let mut random = 0x9e3779b97f4a7c15u64;
    let mut draw = || {
        random ^= random << 13;
        random ^= random >> 7;
        random ^= random << 17;
        random
    };
    let mut next_id: u128 = 1000;
    let mut loads = Vec::new();
    for outstanding in [1, 16, 256, 1000, 10_000] {
        let load = batched(&mut db, outstanding, seconds, &mut || {
            let from = draw() % accounts;
            let other = draw() % (accounts - 1);
            next_id += 1;
            let command = Command::Transfer {
                from,
                to: other + u64::from(other >= from),
                amount: 1,
            };
            (next_id, command)
        })?;
        loads.push((outstanding, load));
    }
    drop(db);

    let begin = Instant::now();
    let db = connect(dir)?;
    one(&db, "select balance from account where id = 0")?;
    let reopen_ms = begin.elapsed().as_millis();
    let confirmed: u64 = loads.iter().map(|(_, load)| load.confirmed).sum();
    // Sum only movements, never all opening funds (which may overflow i64).
    let (rows, sent, received, inconsistent): (i64, i64, i64, i64) = db.query_row(
        "select count(*), sum(debited), sum(credited),
                sum(balance != ?1 + credited - debited) from account",
        [START],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
    )?;
    assert_eq!(
        (rows, sent, received, inconsistent),
        (accounts as i64, confirmed as i64, confirmed as i64, 0)
    );
    assert_eq!(one(&db, "select count(*) from request")?, confirmed as i64);
    drop(db);
    fs::remove_dir_all(dir).expect("remove");
    for (outstanding, mut load) in loads {
        load.latencies.sort_unstable();
        println!(
            "RESULT system=sqlite scenario=spread-transfer accounts={accounts} mode=batch outstanding={outstanding} transfers_s={} p50_us={} p99_us={} batch={:.1} reopen_ms={reopen_ms} fill_s={fill_s} cache_kb={cache_kb} checkpoint_pages={checkpoint_pages} verified=yes",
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
    fn both_legs_and_request_commit_or_roll_back_together() -> rusqlite::Result<()> {
        let mut db = Connection::open_in_memory()?;
        db.execute_batch(SCHEMA)?;
        db.execute_batch("insert into account (id, balance) values (1, 1), (2, 1)")?;
        let balances = |db: &Connection| -> rusqlite::Result<(i64, i64, i64)> {
            Ok((
                one(db, "select balance from account where id=1")?,
                one(db, "select balance from account where id=2")?,
                one(db, "select count(*) from request")?,
            ))
        };
        let tx = db.transaction()?;
        assert!(apply(&tx, 7, &HOT_TRANSFER)?);
        tx.rollback()?;
        assert_eq!(balances(&db)?, (1, 1, 0));

        let tx = db.transaction()?;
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
        Ok(())
    }
}

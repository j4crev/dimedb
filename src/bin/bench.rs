//! Load for the engine, in-process: no protocol, no network.
//!
//! ```text
//! bench flush <dir>              time fdatasync on this disk
//! bench run <dir> [seconds]      transfers on a hot pair, seat rush, and reads under transfer load
//! bench recover <dir>            how long opening takes, and what saving the state costs
//! bench slice-cost [accounts]    in memory: copying the state in chunks, loading
//!                                it back, and replaying one log of transfers
//! bench spread <dir> <accounts> [seconds]
//!                                transfers between distinct random accounts
//! bench run-debit / spread-debit single-account debits for comparisons with rivals
//! ```
//!
//! For `spread`, `OUTSTANDING` lists how many requests to keep in flight
//! ("1 16 256 1000 10000"), and `CONTENTION` what share of transfers, in percent,
//! go from account 0 to account 1 instead of between random accounts ("0").
//! `MAX_PENDING_LOGS` sets [`Options::max_pending_logs`] (a number, or `none`).
//! `SAMPLE=1` prints what the database is doing four times a second.
//! `PASS_LOGS` sets [`dimedb::SnapshotPolicy::pass_logs`], also for `recover`.
//!
//! Each `spread` result also says what happened during that load, warm-up and
//! drain included: logs started, shares of the state saved, waits for the
//! housekeeper
//! and their time (counted when a wait ends), major page faults of this process,
//! and pages the machine swapped in and out.
//!
//! Results are printed as `RESULT key=value ...` lines.

use std::collections::HashMap;
use std::fs::{self, File};
use std::hint::black_box;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use dimedb::app::{Account, App, Command, Reply, Seat, State, Write};
use dimedb::engine::Stats;
use dimedb::log::{self, Entry};
use dimedb::wire::Reader;
use dimedb::{Decode, Encode, Engine, Limits, Options, Outcome, Row, Tables, completions};

const START: u64 = 1_000_000_000_000;
const HOT: u64 = 1;
const DESTINATION: u64 = 2;
const WARMUP: Duration = Duration::from_secs(1);

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match args.as_slice() {
        ["flush", dir] => flush(Path::new(dir)),
        [mode @ ("run" | "run-debit"), dir, seconds @ ..] if seconds.len() <= 1 => {
            run(Path::new(dir), duration(seconds), Workload::for_mode(mode));
        }
        ["recover", dir] => recover(Path::new(dir)),
        ["slice-cost"] => slice_cost(10_000_000),
        ["slice-cost", accounts] => slice_cost(accounts.parse().expect("accounts")),
        [
            mode @ ("spread" | "spread-debit"),
            dir,
            accounts,
            seconds @ ..,
        ] if seconds.len() <= 1 => {
            let workload = Workload::for_mode(mode);
            let accounts = accounts.parse().expect("accounts");
            if accounts < if workload.is_transfer() { 2 } else { 1 } {
                eprintln!("spread needs at least two accounts (spread-debit needs one)");
                std::process::exit(2);
            }
            spread(Path::new(dir), accounts, duration(seconds), workload);
        }
        _ => {
            eprintln!(
                "usage: bench flush <dir> | bench run|run-debit <dir> [seconds] \
                 | bench recover <dir> | bench slice-cost [accounts] | bench spread|spread-debit <dir> <accounts> [seconds] \
                 (spread reads OUTSTANDING and CONTENTION, see the top of bench.rs)"
            );
            std::process::exit(2);
        }
    }
}

fn duration(seconds: &[&str]) -> u64 {
    let seconds = seconds.first().map_or(5, |v| v.parse().expect("seconds"));
    assert!(seconds > 0, "seconds must be positive");
    seconds
}

#[derive(Clone, Copy)]
enum Workload {
    Debit,
    Transfer,
}

impl Workload {
    fn for_mode(mode: &str) -> Self {
        if mode.ends_with("-debit") {
            Self::Debit
        } else {
            Self::Transfer
        }
    }

    fn is_transfer(self) -> bool {
        matches!(self, Self::Transfer)
    }

    fn command(self, from: u64, to: u64) -> Command {
        match self {
            Self::Debit => Command::Debit {
                account: from,
                amount: 1,
            },
            Self::Transfer => Command::Transfer {
                from,
                to,
                amount: 1,
            },
        }
    }

    fn expect_reply(self, outcome: Outcome<Reply>) {
        assert!(
            matches!(
                (self, &outcome),
                (Self::Debit, Outcome::Done(Reply::Balance(_)))
                    | (Self::Transfer, Outcome::Done(Reply::Ok))
            ),
            "{outcome:?}"
        );
    }

    fn suffix(self) -> &'static str {
        if self.is_transfer() { "-transfer" } else { "" }
    }

    fn rate(self, debit_field: &'static str) -> &'static str {
        if self.is_transfer() {
            "transfers_s"
        } else {
            debit_field
        }
    }
}

fn run(dir: &Path, seconds: u64, workload: Workload) {
    for (mode, max_batch_ops) in [("group", usize::MAX), ("single", 1)] {
        for outstanding in [1, 16, 64, 256, 1000, 10_000] {
            hot(
                &dir.join("hot"),
                mode,
                max_batch_ops,
                outstanding,
                seconds,
                workload,
            );
        }
    }
    for outstanding in [10_000, 250] {
        rush(&dir.join("rush"), outstanding);
    }
    reads(&dir.join("reads"), seconds, workload);
}

/// The value `p` percent of the way up a sorted list.
fn percentile(sorted: &[u64], p: usize) -> u64 {
    sorted
        .get((sorted.len() * p / 100).min(sorted.len().saturating_sub(1)))
        .copied()
        .unwrap_or(0)
}

fn flush(dir: &Path) {
    fs::create_dir_all(dir).unwrap();
    let path = dir.join("flush-probe");
    let file = File::create(&path).unwrap();
    file.write_all_at(&vec![0; 16 << 20], 0).unwrap();
    file.sync_all().unwrap();
    let block = [7u8; 4096];
    let mut times: Vec<u64> = (0..3000u64)
        .map(|i| {
            let start = Instant::now();
            file.write_all_at(&block, i % 4096 * 4096).unwrap();
            file.sync_data().unwrap();
            start.elapsed().as_micros() as u64
        })
        .collect();
    times.sort_unstable();
    println!(
        "RESULT system=disk scenario=flush4k p50_us={} p99_us={}",
        percentile(&times, 50),
        percentile(&times, 99)
    );
    fs::remove_file(path).unwrap();
}

fn fresh(dir: &Path, options: Options) -> Engine<App> {
    let _ = fs::remove_dir_all(dir);
    let db = Engine::open(dir, options).expect("open");
    // Let the disk settle after creating the log.
    thread::sleep(Duration::from_secs(1));
    db
}

fn done(db: &Engine<App>, id: u128, command: Command) {
    let outcome = db.call(id, command).expect("running");
    assert!(matches!(outcome, Outcome::Done(_)), "{outcome:?}");
}

struct Load {
    /// Requests confirmed, warm-up and tail included.
    confirmed: u64,
    per_second: u64,
    p50_us: u64,
    p99_us: u64,
    mean_batch: f64,
}

/// Keeps `outstanding` requests in flight, all with the same source and destination.
fn hot_load(db: &Engine<App>, outstanding: usize, seconds: u64, workload: Workload) -> Load {
    let mut next_id: u128 = 1000;
    measure(db, outstanding, seconds, workload, || {
        next_id += 1;
        (next_id, HOT, DESTINATION)
    })
}

/// Measures requests after warm-up. `next` gives each its ID and two accounts
/// (a debit ignores the destination). Drains all the replies before returning.
fn measure(
    db: &Engine<App>,
    outstanding: usize,
    seconds: u64,
    workload: Workload,
    mut next: impl FnMut() -> (u128, u64, u64),
) -> Load {
    let (to, from) = completions();
    let mut send = |slot: usize| {
        let (id, source, destination) = next();
        let command = workload.command(source, destination);
        db.submit(id, command, slot as u64, to.clone())
            .expect("running");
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
    let mut first = None;
    let mut last = None;
    while in_flight > 0 {
        let (slot, outcome) = from.recv_timeout(Duration::from_secs(30)).expect("a reply");
        workload.expect_reply(outcome);
        confirmed += 1;
        let slot = slot as usize;
        let now = Instant::now();
        if now >= from_time && now < until {
            first.get_or_insert_with(|| db.stats());
            latencies.push((now - sent[slot]).as_micros() as u64);
        }
        if now < until {
            sent[slot] = now;
            send(slot);
        } else {
            last.get_or_insert_with(|| db.stats());
            in_flight -= 1;
        }
    }
    latencies.sort_unstable();
    let (first, last) = (first.expect("no replies"), last.expect("no replies"));
    Load {
        confirmed,
        per_second: latencies.len() as u64 / seconds,
        p50_us: percentile(&latencies, 50),
        p99_us: percentile(&latencies, 99),
        mean_batch: (last.changes - first.changes) as f64
            / (last.batches - first.batches).max(1) as f64,
    }
}

fn verify_hot(db: &Engine<App>, load: &Load, workload: Workload) {
    db.read(|s| {
        let source = s.accounts[&HOT];
        assert_eq!(
            (source.balance, source.credited, source.debited),
            (START - load.confirmed, START, load.confirmed)
        );
        if workload.is_transfer() {
            let destination = s.accounts[&DESTINATION];
            let want = START + load.confirmed;
            assert_eq!(
                (
                    destination.balance,
                    destination.credited,
                    destination.debited
                ),
                (want, want, 0)
            );
        }
    });
}

/// Experiment A: every request hits the same source (and the same destination for transfers).
fn hot(
    dir: &Path,
    mode: &str,
    max_batch_ops: usize,
    outstanding: usize,
    seconds: u64,
    workload: Workload,
) {
    let options = Options {
        limits: Limits {
            max_batch_ops,
            ..Limits::default()
        },
        ..Options::default()
    };
    let db = fresh(dir, options);
    let create = Command::CreateAccount {
        account: HOT,
        balance: START,
    };
    done(&db, 1, create);
    if workload.is_transfer() {
        done(
            &db,
            2,
            Command::CreateAccount {
                account: DESTINATION,
                balance: START,
            },
        );
    }
    let load = hot_load(&db, outstanding, seconds, workload);
    verify_hot(&db, &load, workload);
    drop(db);
    let db: Engine<App> = Engine::open(dir, options).expect("reopen");
    verify_hot(&db, &load, workload);
    drop(db);
    fs::remove_dir_all(dir).unwrap();
    println!(
        "RESULT system=dimedb scenario=hot{} mode={mode} outstanding={outstanding} {}={} p50_us={} p99_us={} batch={:.1} verified=yes",
        workload.suffix(),
        workload.rate("ops_s"),
        load.per_second,
        load.p50_us,
        load.p99_us,
        load.mean_batch
    );
}

/// Experiment B: 10,000 buyers each ask once for one of 500 seats.
fn rush(dir: &Path, outstanding: usize) {
    const BUYERS: u64 = 10_000;
    const SEATS: u64 = 500;
    let options = Options::default();
    let db = fresh(dir, options);
    done(&db, 1, Command::CreateSeats { count: SEATS });
    let mut random = 0x2545f4914f6cdd1du64;
    let (to, from) = completions();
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
        db.submit(u128::from(100 + buyer), command, buyer, to.clone())
            .expect("running");
    };
    for _ in 0..outstanding.min(BUYERS as usize) {
        send(&mut sent);
    }
    let mut winners = 0;
    let mut latencies = Vec::new();
    while latencies.len() < BUYERS as usize {
        let (buyer, outcome) = from.recv_timeout(Duration::from_secs(30)).expect("a reply");
        latencies.push(sent[buyer as usize].elapsed().as_micros() as u64);
        match outcome {
            Outcome::Done(Reply::Held { .. }) => winners += 1,
            Outcome::Rejected(Reply::Taken) => {}
            other => panic!("{other:?}"),
        }
        if sent.len() < BUYERS as usize {
            send(&mut sent);
        }
    }
    let total = begin.elapsed();
    latencies.sort_unstable();
    let held = |db: &Engine<App>| {
        db.read(|s| {
            let held = s
                .seats
                .values()
                .filter(|seat| matches!(seat, Seat::Held { .. }))
                .count();
            // One seat each.
            let buyers: std::collections::BTreeSet<u64> =
                s.seats.values().map(Seat::buyer).collect();
            assert_eq!(buyers.len(), held);
            held
        })
    };
    assert!(winners <= SEATS as usize);
    assert_eq!(held(&db), winners);
    drop(db);
    let db: Engine<App> = Engine::open(dir, options).expect("reopen");
    assert_eq!(held(&db), winners, "after reopen");
    drop(db);
    fs::remove_dir_all(dir).unwrap();
    println!(
        "RESULT system=dimedb scenario=rush outstanding={outstanding} total_ms={:.1} winners={winners} p50_us={} p99_us={} verified=yes",
        total.as_secs_f64() * 1000.0,
        percentile(&latencies, 50),
        percentile(&latencies, 99)
    );
}

/// Experiment C: indexed reads among a million accounts under hot write load.
fn reads(dir: &Path, seconds: u64, workload: Workload) {
    const ACCOUNTS: u64 = 1_000_000;
    const BLOCK: u64 = 100;
    let options = Options::default();
    let db = fresh(dir, options);
    let (to, from) = completions();
    for account in 0..ACCOUNTS {
        if account >= 5000 {
            from.recv().expect("a reply");
        }
        let command = Command::CreateAccount {
            account,
            balance: START,
        };
        db.submit(1_000_000_000 + u128::from(account), command, 0, to.clone())
            .expect("running");
    }
    for _ in 0..5000 {
        from.recv().expect("a reply");
    }
    let stop = AtomicBool::new(false);
    let (load, mut samples) = thread::scope(|scope| {
        let reader = scope.spawn(|| {
            let mut samples = Vec::new();
            let mut random = 0x9e3779b97f4a7c15u64;
            while !stop.load(Ordering::Relaxed) {
                let start = Instant::now();
                for _ in 0..BLOCK {
                    random ^= random << 13;
                    random ^= random >> 7;
                    random ^= random << 17;
                    let account = random % ACCOUNTS;
                    black_box(db.read(|s| s.accounts[&account].balance));
                }
                samples.push(start.elapsed().as_nanos() as u64 / BLOCK);
            }
            samples
        });
        let load = hot_load(&db, 256, seconds, workload);
        stop.store(true, Ordering::Relaxed);
        (load, reader.join().expect("reader"))
    });
    samples.sort_unstable();
    verify_hot(&db, &load, workload);
    // Legacy output keeps the same fields as the old debit comparison.
    let write_latency = if workload.is_transfer() {
        format!(
            " p50_us={} p99_us={} verified=yes",
            load.p50_us, load.p99_us
        )
    } else {
        String::new()
    };
    println!(
        "RESULT system=dimedb scenario=reads{} accounts={ACCOUNTS} read_p50_ns={} read_p99_block_ns={} {}={}{write_latency}",
        workload.suffix(),
        percentile(&samples, 50),
        percentile(&samples, 99),
        workload.rate("writes_s"),
        load.per_second
    );
    drop(db);
    fs::remove_dir_all(dir).unwrap();
}

/// A request ID made now, told apart by `n`, as a retry window requires.
fn timed_id(n: u64) -> u128 {
    let made = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("a clock")
        .as_millis();
    made << 80 | u128::from(n)
}

/// Waits until the files have not changed for 3 s, and none is unfinished.
fn settle(dir: &Path) {
    let mut before = Vec::new();
    let mut since = Instant::now();
    while since.elapsed() < Duration::from_secs(3) {
        thread::sleep(Duration::from_millis(100));
        let now = files(dir);
        if now != before || now.iter().any(|(name, _)| name.ends_with(".tmp")) {
            before = now;
            since = Instant::now();
        }
    }
}

/// The most memory this process has had resident, in MiB.
fn peak_rss_mb() -> u64 {
    status_mb("VmHWM:")
}

/// A size from `/proc/self/status`, in MiB.
fn status_mb(field: &str) -> u64 {
    let status = fs::read_to_string("/proc/self/status").expect("/proc/self/status");
    let kib: u64 = status
        .lines()
        .find_map(|l| l.strip_prefix(field))
        .and_then(|l| l.split_whitespace().next())
        .and_then(|n| n.parse().ok())
        .expect("a size");
    kib >> 10
}

/// Signs of too little memory: pages this process waited for the disk for, and
/// pages the whole machine swapped in and out. 0 where they cannot be read.
#[derive(Clone, Copy)]
struct Pressure {
    majflt: u64,
    pswpin: u64,
    pswpout: u64,
}

impl Pressure {
    fn now() -> Pressure {
        let stat = fs::read_to_string("/proc/self/stat").unwrap_or_default();
        // The 12th field. The 2nd is the name, which may hold spaces.
        let majflt = stat
            .rsplit_once(')')
            .and_then(|(_, rest)| rest.split_whitespace().nth(9))
            .and_then(|n| n.parse().ok())
            .unwrap_or(0);
        let vmstat = fs::read_to_string("/proc/vmstat").unwrap_or_default();
        let pages = |name: &str| {
            vmstat
                .lines()
                .find_map(|l| l.strip_prefix(name))
                .and_then(|n| n.trim().parse().ok())
                .unwrap_or(0)
        };
        Pressure {
            majflt,
            pswpin: pages("pswpin "),
            pswpout: pages("pswpout "),
        }
    }

    fn since(self, before: Pressure) -> Pressure {
        Pressure {
            majflt: self.majflt.saturating_sub(before.majflt),
            pswpin: self.pswpin.saturating_sub(before.pswpin),
            pswpout: self.pswpout.saturating_sub(before.pswpout),
        }
    }
}

/// Prints a `SAMPLE` line four times a second, until `sampling` is false.
fn sample(db: &Engine<App>, begin: Instant, sampling: &AtomicBool) {
    while sampling.load(Ordering::Relaxed) {
        let s = db.stats();
        println!(
            "SAMPLE t_ms={} changes={} rotations={} slices={} passes={} replay_logs={} stalls={} stalled_ms={} rss_mb={}",
            begin.elapsed().as_millis(),
            s.changes,
            s.rotations,
            s.slices,
            s.passes,
            s.replay_logs,
            s.stalls,
            s.stalled_ms,
            status_mb("VmRSS:"),
        );
        thread::sleep(Duration::from_millis(250));
    }
}

/// Stops the sampler, even if a load panics.
struct StopSampling<'a>(&'a AtomicBool);

impl Drop for StopSampling<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Relaxed);
    }
}

/// One load of `spread`, and the database before and after it.
struct Measured {
    contention: u64,
    outstanding: u64,
    load: Load,
    before: Stats,
    after: Stats,
    pressure: Pressure,
}

/// `PASS_LOGS`, or the default.
fn pass_logs(default: u64) -> u64 {
    std::env::var("PASS_LOGS").map_or(default, |v| v.parse().expect("PASS_LOGS is a number"))
}

/// `MAX_PENDING_LOGS`: a number, `none`, or unset for the default.
fn max_pending_logs(default: Option<u64>) -> Option<u64> {
    match std::env::var("MAX_PENDING_LOGS").ok().as_deref() {
        None | Some("") => default,
        Some("none") => None,
        Some(n) => Some(n.parse().expect("MAX_PENDING_LOGS is a number or none")),
    }
}

/// The numbers in an environment variable, split on spaces or commas.
fn numbers(name: &str, default: &str) -> Vec<u64> {
    let value = std::env::var(name).unwrap_or_else(|_| default.to_string());
    let numbers: Vec<u64> = value
        .split([' ', ','])
        .filter(|word| !word.is_empty())
        .map(|word| {
            word.parse()
                .unwrap_or_else(|_| panic!("{name} must be a list of numbers"))
        })
        .collect();
    assert!(!numbers.is_empty(), "{name} is empty");
    numbers
}

/// Experiment E: writes spread across many accounts, with request IDs that expire.
fn spread(dir: &Path, accounts: u64, seconds: u64, workload: Workload) {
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
    assert!(
        workload.is_transfer() || contentions.iter().all(|&c| c == 0),
        "CONTENTION is for transfers, not spread-debit"
    );
    let mut options = Options::default();
    options.limits.retry_window_ms = Some(600_000);
    options.max_pending_logs = max_pending_logs(options.max_pending_logs);
    options.snapshots.pass_logs = pass_logs(options.snapshots.pass_logs);
    let sampled = std::env::var("SAMPLE").is_ok_and(|v| v == "1");
    let db = fresh(dir, options);
    let (to, from) = completions();
    let filling = Instant::now();
    let mut made = 0;
    for account in 0..accounts {
        if account >= 5000 {
            let (_, outcome) = from.recv().expect("a reply");
            assert!(matches!(outcome, Outcome::Done(_)), "{outcome:?}");
        }
        let command = Command::CreateAccount {
            account,
            balance: START,
        };
        made += 1;
        db.submit(timed_id(made), command, 0, to.clone())
            .expect("running");
    }
    for _ in 0..accounts.min(5000) {
        let (_, outcome) = from.recv().expect("a reply");
        assert!(matches!(outcome, Outcome::Done(_)), "{outcome:?}");
    }
    let fill_s = filling.elapsed().as_secs();
    settle(dir);

    let mut random = 0x9e3779b97f4a7c15u64;
    let mut draw = || {
        random ^= random << 13;
        random ^= random >> 7;
        random ^= random << 17;
        random
    };
    let mut confirmed = 0;
    let mut loads = Vec::new();
    let sampling = AtomicBool::new(sampled);
    let begin = Instant::now();
    thread::scope(|scope| {
        let _stop = StopSampling(&sampling);
        if sampled {
            scope.spawn(|| sample(&db, begin, &sampling));
        }
        for &contention in &contentions {
            for &outstanding in &levels {
                if sampled {
                    println!(
                        "LOAD t_ms={} contention={contention} outstanding={outstanding}",
                        begin.elapsed().as_millis()
                    );
                }
                let (before, pressure) = (db.stats(), Pressure::now());
                let load = measure(&db, outstanding as usize, seconds, workload, || {
                    made += 1;
                    if workload.is_transfer() && draw() % 100 < contention {
                        return (timed_id(made), 0, 1);
                    }
                    let source = draw() % accounts;
                    let destination = if workload.is_transfer() {
                        let other = draw() % (accounts - 1);
                        other + u64::from(other >= source)
                    } else {
                        0
                    };
                    (timed_id(made), source, destination)
                });
                confirmed += load.confirmed;
                loads.push(Measured {
                    contention,
                    outstanding,
                    load,
                    before,
                    after: db.stats(),
                    pressure: Pressure::now().since(pressure),
                });
            }
        }
    });
    let initial = u128::from(accounts) * u128::from(START);
    let moved = u128::from(confirmed);
    let verify = |db: &Engine<App>| {
        db.read(|s| {
            assert_eq!(s.accounts.len() as u64, accounts);
            let (mut balance, mut credited, mut debited) = (0u128, 0u128, 0u128);
            for a in s.accounts.values() {
                assert_eq!(a.credited.checked_sub(a.debited), Some(a.balance));
                balance += u128::from(a.balance);
                credited += u128::from(a.credited);
                debited += u128::from(a.debited);
            }
            assert_eq!(debited, moved);
            if workload.is_transfer() {
                assert_eq!(credited, initial + moved);
                assert_eq!(balance, initial);
            } else {
                assert_eq!(credited, initial);
                assert_eq!(balance, initial - moved);
            }
        });
    };
    verify(&db);
    let rss = peak_rss_mb();
    drop(db);
    let state_mb = files(dir)
        .iter()
        .filter(|(name, _)| name.starts_with("slice-") || name.starts_with("whole-"))
        .map(|(_, bytes)| bytes)
        .sum::<u64>()
        >> 20;
    let begin = Instant::now();
    let db: Engine<App> = Engine::open(dir, options).expect("reopen");
    let reopen_ms = begin.elapsed().as_millis();
    verify(&db);
    drop(db);
    fs::remove_dir_all(dir).unwrap();
    for measured in loads {
        let Measured {
            contention,
            outstanding,
            load,
            before,
            after: stats,
            pressure,
        } = measured;
        println!(
            "RESULT system=dimedb scenario=spread{} accounts={accounts} contention={contention} mode=group outstanding={outstanding} {}={} p50_us={} p99_us={} batch={:.1} reopen_ms={reopen_ms} fill_s={fill_s} peak_rss_mb={rss} slice_ms={} slice_mb={} slices={} passes={} max_chunk_us={} replay_logs={} state_total_mb={state_mb} rotations={} slices_in_load={} stalls={} stalled_ms={} majflt={} pswpin={} pswpout={} verified=yes",
            workload.suffix(),
            workload.rate("ops_s"),
            load.per_second,
            load.p50_us,
            load.p99_us,
            load.mean_batch,
            stats.slice_ms,
            stats.slice_bytes >> 20,
            stats.slices,
            stats.passes,
            stats.max_chunk_us,
            stats.replay_logs,
            stats.rotations - before.rotations,
            stats.slices - before.slices,
            stats.stalls - before.stalls,
            stats.stalled_ms - before.stalled_ms,
            pressure.majflt,
            pressure.pswpin,
            pressure.pswpout,
        );
    }
}

/// What making and loading snapshots in slices costs, with no files: copying
/// the state a chunk at a time, loading those chunks, loading the same state
/// whole, and making the writes of one full log of random transfers again.
fn slice_cost(accounts: u64) {
    let mut state = State::default();
    for account in 0..accounts {
        let opened = Account {
            balance: START,
            credited: START,
            debited: 0,
        };
        state.accounts.put(account, opened);
    }
    // Scattered over the heap, as a state that has been written to for a while.
    let mut random = 0x9e3779b97f4a7c15u64;
    let mut draw = move || {
        random ^= random << 13;
        random ^= random >> 7;
        random ^= random << 17;
        random
    };

    let mut whole = Vec::new();
    let at = Instant::now();
    state.encode(&mut whole);
    let encode_ms = at.elapsed().as_millis();
    let at = Instant::now();
    let read = State::decode(&mut Reader::new(&whole)).expect("the state");
    let decode_ms = at.elapsed().as_millis();
    drop(read);
    println!(
        "RESULT system=dimedb scenario=slice-cost part=whole accounts={accounts} mb={} encode_ms={encode_ms} decode_ms={decode_ms}",
        whole.len() >> 20
    );
    drop(whole);

    for chunk_rows in [1024, 4096, 16_384, 65_536] {
        let mut copies_us = Vec::new();
        let mut chunks = Vec::new();
        for &table in State::TAGS {
            let mut after: Option<Vec<u8>> = None;
            loop {
                let at = Instant::now();
                let mut bytes = Vec::new();
                let chunk = state
                    .copy_rows(table, after.as_deref(), chunk_rows, &mut bytes)
                    .expect("a table");
                copies_us.push(at.elapsed().as_micros() as u64);
                after = chunk.last.clone().or(after);
                let end = chunk.end;
                chunks.push((table, chunk.rows as u64, bytes));
                if end {
                    break;
                }
            }
        }
        let total_ms = copies_us.iter().sum::<u64>() / 1000;
        let at = Instant::now();
        let mut loaded = State::default();
        for (table, rows, bytes) in &chunks {
            loaded
                .load_rows(*table, *rows, &mut Reader::new(bytes))
                .expect("rows");
        }
        let load_ms = at.elapsed().as_millis();
        assert!(loaded == state);
        copies_us.sort_unstable();
        println!(
            "RESULT system=dimedb scenario=slice-cost part=chunks accounts={accounts} chunk_rows={chunk_rows} chunks={} copy_p50_us={} copy_p99_us={} copy_max_us={} pass_copy_ms={total_ms} load_ms={load_ms}",
            copies_us.len(),
            percentile(&copies_us, 50),
            percentile(&copies_us, 99),
            copies_us.last().expect("a chunk"),
        );
    }

    // One 64 MiB log of transfers between random accounts.
    let mut log = Vec::new();
    let mut entries = 0u64;
    let mut changed = state.clone();
    while log.len() < 64 << 20 {
        let from = draw() % accounts;
        let to = (from + 1 + draw() % (accounts - 1)) % accounts;
        entries += 1;
        let writes = [(from, u64::MAX), (to, 1)].map(|(id, step)| {
            let mut now = changed.accounts[&id];
            now.balance = now.balance.wrapping_add(step);
            Write::Accounts(Row::Put(id, now))
        });
        for write in &writes {
            changed.apply(write);
        }
        let entry = Entry::<App> {
            seq: entries,
            now_ms: 0,
            request_id: u128::from(draw()) << 64 | u128::from(entries),
            command_hash: 0,
            changes: writes.to_vec(),
            reply: Reply::Ok,
        };
        log::encode_entry(&entry, &mut log);
    }
    for sorted in [false, true] {
        let mut replayed = state.clone();
        let mut ids: HashMap<u128, (u128, u64, Reply)> = HashMap::new();
        let at = Instant::now();
        let mut input = Reader::new(&log);
        let mut held = Vec::new();
        for _ in 0..entries {
            let entry = log::decode_entry::<App>(&mut input).expect("an entry");
            ids.insert(
                entry.request_id,
                (entry.command_hash, entry.seq, entry.reply),
            );
            if sorted {
                held.extend(entry.changes);
            } else {
                for write in &entry.changes {
                    replayed.apply(write);
                }
            }
        }
        if sorted {
            // Only the last write to a row matters, so they can be made in the
            // order of the rows, which is quicker on the memory.
            held.sort_by_key(|write| match write {
                Write::Accounts(row) => *row.key(),
                _ => 0,
            });
            for write in &held {
                replayed.apply(write);
            }
        }
        let replay_ms = at.elapsed().as_millis();
        assert!(replayed == changed);
        println!(
            "RESULT system=dimedb scenario=slice-cost part=replay accounts={accounts} sorted={sorted} log_mb=64 entries={entries} replay_ms={replay_ms}"
        );
    }
}

/// The names and sizes of the files in a directory that is being changed.
fn files(dir: &Path) -> Vec<(String, u64)> {
    let mut files: Vec<(String, u64)> = fs::read_dir(dir)
        .unwrap()
        .filter_map(|entry| {
            let entry = entry.unwrap();
            // It may be gone by now.
            let len = entry.metadata().ok()?.len();
            Some((entry.file_name().to_string_lossy().into_owned(), len))
        })
        .collect();
    files.sort();
    files
}

/// Experiment D: a million accounts and a million debits, then how long it
/// takes to open: with everything in one log, with the state saved in slices,
/// and so with request IDs that expire. The last two again, closed with
/// [`Engine::close`] instead of dropped.
fn recover(dir: &Path) {
    // `ACCOUNTS` sets how many, and as many debits are made.
    let accounts: u64 = std::env::var("ACCOUNTS")
        .map_or(1_000_000, |v| v.parse().expect("ACCOUNTS must be a number"));
    let debits = accounts;
    for (mode, log_size, retry_window_ms, close) in [
        ("one-log", 1u64 << 30, None, false),
        ("slices", 64 << 20, None, false),
        ("window", 64 << 20, Some(600_000), false),
        ("closed", 64 << 20, None, true),
        ("window-closed", 64 << 20, Some(600_000), true),
    ] {
        let mut options = Options {
            log_size,
            ..Options::default()
        };
        options.limits.retry_window_ms = retry_window_ms;
        options.snapshots.pass_logs = pass_logs(options.snapshots.pass_logs);
        let db = fresh(dir, options);
        let (to, from) = completions();
        for n in 0..accounts + debits {
            if n >= 1000 {
                from.recv().expect("a reply");
            }
            let command = if n < accounts {
                Command::CreateAccount {
                    account: n,
                    balance: START,
                }
            } else {
                Command::Debit {
                    account: n % accounts,
                    amount: 1,
                }
            };
            // With a window, an ID says when it was made.
            let made = retry_window_ms.map_or(0, |_| {
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .expect("a clock")
                    .as_millis()
            });
            db.submit(made << 80 | u128::from(1 + n), command, 0, to.clone())
                .expect("running");
        }
        for _ in 0..1000 {
            from.recv().expect("a reply");
        }
        // Wait for the housekeeper to catch up: until the files stop changing.
        let mut before = Vec::new();
        let mut since = Instant::now();
        while since.elapsed() < Duration::from_secs(3) {
            thread::sleep(Duration::from_millis(100));
            let now = files(dir);
            if now != before || now.iter().any(|(name, _)| name.ends_with(".tmp")) {
                before = now;
                since = Instant::now();
            }
        }
        let stats = db.stats();
        let begin = Instant::now();
        if close {
            db.close().expect("closed");
        } else {
            drop(db);
        }
        let stop_ms = begin.elapsed().as_millis();
        let bytes: u64 = fs::read_dir(dir)
            .unwrap()
            .map(|f| f.unwrap().metadata().unwrap().len())
            .sum();
        let mut times = Vec::new();
        for _ in 0..3 {
            let begin = Instant::now();
            let db: Engine<App> = Engine::open(dir, options).expect("reopen");
            times.push((begin.elapsed().as_millis() as u64, db.stats().open));
            db.read(|s| {
                assert_eq!(s.accounts.len() as u64, accounts);
                let total: u64 = s.accounts.values().map(|a| a.debited).sum();
                assert_eq!(total, debits);
            });
        }
        times.sort_unstable_by_key(|&(ms, _)| ms);
        // Where the time went in the median one.
        let (open_ms, parts) = times[1];
        println!(
            "RESULT system=dimedb scenario=recover accounts={accounts} mode={mode} open_ms={open_ms} files_ms={} state_ms={} id_files_ms={} logs_ms={} newest_log_ms={} copy_ms={} stop_ms={stop_ms} disk_mb={} rotations={} inline_logs={} slices={} last_slice_ms={} last_slice_mb={} replay_logs={} verified=yes",
            parts.files_us / 1000,
            parts.state_us / 1000,
            parts.id_files_us / 1000,
            parts.logs_us / 1000,
            parts.newest_log_us / 1000,
            parts.copy_us / 1000,
            bytes >> 20,
            stats.rotations,
            stats.inline_logs,
            stats.slices,
            stats.slice_ms,
            stats.slice_bytes >> 20,
            stats.replay_logs,
        );
        fs::remove_dir_all(dir).unwrap();
    }
}

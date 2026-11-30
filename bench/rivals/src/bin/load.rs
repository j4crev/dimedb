//! HTTP load, with every reply checked.
//!
//! ```text
//! load setup <addr> <accounts>
//! load run   <addr> <accounts> <scenario> <connections> <seconds> <rate> <server cpus>
//!            [contention]
//! ```
//!
//! Scenarios: `health`, `read`, `mixed` (9 reads to 1 debit), `spread` (debits
//! of random accounts), `hot` (debits of one account), `fee` and `fee-hot`
//! (fees of a millionth of the balance, from random accounts or from one).
//!
//! Transfers debit one account and credit another in one request, of one unit:
//! `hot-transfer` (account 0 to 1), `spread-transfer` (distinct random
//! accounts), `mixed-transfer` (9 reads to 1 spread transfer), and
//! `write-heavy-transfer` (9 spread transfers to 1 read). They report
//! `transfers_s`, the transfers confirmed per second. `mixed-transfer` and
//! `write-heavy-transfer` also report `ops_s`, and their latencies cover reads
//! and transfers alike.
//! `contention` is the share of `spread-transfer` transfers, in percent, that go
//! from a random account to one hot account (0) instead (0).
//!
//! `rate` 0 is a closed loop: each connection sends its next request when the
//! last is answered. Otherwise requests are due at fixed times, and latency is
//! counted from when one was due, so a slow server cannot hide its queue.
//!
//! After a run with debits or fees, every account that was changed is read, and
//! must be at the lowest balance it was answered with. The answers to debits of
//! one account must count down by one, and add up to the number of successes.
//! With up to 100,000 accounts every balance is also read before the run, so the
//! first answer must follow on from it, and no other account may have changed.
//!
//! After a run with transfers, what was debited, what was credited and the
//! transfers confirmed must be equal, and each of the first 100,000 accounts
//! must hold what it did before, plus what it was sent, less what it sent. Above
//! that many, other accounts are not read: their transfers are checked by their
//! replies only. `checked_accounts` says how many were read.

use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::net::SocketAddr;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use mio::net::TcpStream;
use mio::{Events, Interest, Poll, Token};

const START: u64 = 1_000_000_000_000;
const THREADS: usize = 2;
/// Connections used to create accounts, or to read their balances.
const SETUP_CONNECTIONS: usize = 256;
/// Up to this many accounts, a run that writes reads every balance first.
const FULL_CHECK: u64 = 100_000;
const WARMUP: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, PartialEq, Eq)]
enum Scenario {
    Health,
    Read,
    Mixed,
    Spread,
    Hot,
    Fee,
    FeeHot,
    HotTransfer,
    SpreadTransfer,
    MixedTransfer,
    WriteHeavyTransfer,
}

impl Scenario {
    fn charges(self) -> bool {
        matches!(self, Scenario::Fee | Scenario::FeeHot)
    }

    fn transfers(self) -> bool {
        matches!(
            self,
            Scenario::HotTransfer
                | Scenario::SpreadTransfer
                | Scenario::MixedTransfer
                | Scenario::WriteHeavyTransfer
        )
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match args[..] {
        ["setup", addr, accounts] => {
            let accounts = accounts.parse().expect("accounts");
            create_accounts(addr.parse().expect("address"), accounts);
        }
        [
            "run",
            addr,
            accounts,
            scenario,
            connections,
            seconds,
            rate,
            cpus,
            ref contention @ ..,
        ] if contention.len() <= 1 => run(
            addr.parse().expect("address"),
            accounts.parse().expect("accounts"),
            scenario,
            connections.parse().expect("connections"),
            Duration::from_secs(seconds.parse().expect("seconds")),
            rate.parse().expect("rate"),
            cpus.split(',').map(|c| c.parse().expect("cpu")).collect(),
            contention
                .first()
                .map_or(0, |c| c.parse().expect("contention")),
        ),
        _ => {
            eprintln!("usage: see the top of load.rs");
            std::process::exit(2);
        }
    }
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
        z ^ (z >> 31)
    }
}

fn seed() -> u64 {
    let mut bytes = [0; 8];
    std::fs::File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut bytes))
        .expect("urandom");
    u64::from_le_bytes(bytes)
}

fn get_account(out: &mut Vec<u8>, id: u64) {
    let _ = write!(out, "GET /accounts/{id} HTTP/1.1\r\nHost: bench\r\n\r\n");
}

/// A UUIDv7 made now. `random` fills 42 bits, and `counter` the last 32.
fn uuid7(random: u64, counter: u32) -> u128 {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("a clock")
        .as_millis();
    now << 80
        | 7 << 76
        | u128::from(random >> 52) << 64
        | 0b10 << 62
        | u128::from(random & 0x3fff_ffff) << 32
        | u128::from(counter)
}

fn post(out: &mut Vec<u8>, path: std::fmt::Arguments<'_>, key: u128, body: &str) {
    let _ = write!(
        out,
        "POST {path} HTTP/1.1\r\nHost: bench\r\nIdempotency-Key: {key:032x}\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
}

struct Connection {
    stream: TcpStream,
    input: Vec<u8>,
    /// Still to be sent.
    output: Vec<u8>,
    /// When the request in progress was sent, or was due.
    begun: Option<Instant>,
    debit: bool,
    transfer: bool,
    /// The account asked about, or transferred from.
    account: u64,
    /// The account transferred to.
    to: u64,
    /// Which request of a setup this is.
    request: usize,
}

impl Connection {
    fn open(address: SocketAddr, poll: &Poll, token: usize) -> Connection {
        let stream = std::net::TcpStream::connect(address).expect("connect");
        stream.set_nodelay(true).expect("nodelay");
        stream.set_nonblocking(true).expect("nonblocking");
        let mut stream = TcpStream::from_std(stream);
        poll.registry()
            .register(
                &mut stream,
                Token(token),
                Interest::READABLE | Interest::WRITABLE,
            )
            .expect("register");
        Connection {
            stream,
            input: Vec::new(),
            output: Vec::new(),
            begun: None,
            debit: false,
            transfer: false,
            account: 0,
            to: 0,
            request: 0,
        }
    }

    fn flush(&mut self) {
        while !self.output.is_empty() {
            match self.stream.write(&self.output) {
                Ok(n) => drop(self.output.drain(..n)),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => return,
                Err(e) => panic!("send: {e}"),
            }
        }
    }

    /// Reads what there is. The status and body, once they are all here.
    fn receive(&mut self, scratch: &mut [u8]) -> Option<(u16, String)> {
        loop {
            match self.stream.read(scratch) {
                Ok(0) => panic!("the server closed a connection"),
                Ok(n) => {
                    self.input.extend_from_slice(&scratch[..n]);
                    if n < scratch.len() {
                        break;
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) => panic!("receive: {e}"),
            }
        }
        let end = self.input.windows(4).position(|w| w == b"\r\n\r\n")? + 4;
        let head = std::str::from_utf8(&self.input[..end]).expect("text");
        let length: usize = head
            .lines()
            .find_map(|l| l.strip_prefix("Content-Length: "))
            .expect("a length")
            .parse()
            .expect("a length");
        let status: u16 = head[9..12].parse().expect("a status");
        if self.input.len() < end + length {
            return None;
        }
        assert_eq!(self.input.len(), end + length, "more than was asked for");
        let body = String::from_utf8(self.input[end..].to_vec()).expect("text");
        self.input.clear();
        Some((status, body))
    }
}

fn balance(body: &str) -> Option<u64> {
    body.strip_prefix("{\"balance\":")?
        .strip_suffix('}')?
        .parse()
        .ok()
}

/// Sends `count` requests, several at a time. `ask` writes request `n`, and
/// `answered` gets the body of its reply, which must be a success.
fn exchange(
    address: SocketAddr,
    count: usize,
    mut ask: impl FnMut(&mut Vec<u8>, usize),
    mut answered: impl FnMut(usize, &str),
) {
    let mut poll = Poll::new().expect("poll");
    let mut events = Events::with_capacity(SETUP_CONNECTIONS);
    let mut scratch = vec![0; 16 * 1024];
    let mut next = 0;
    let mut done = 0;
    let mut begin = |c: &mut Connection| {
        if next == count {
            return;
        }
        ask(&mut c.output, next);
        c.request = next;
        next += 1;
        c.flush();
    };
    let mut connections: Vec<Connection> = (0..SETUP_CONNECTIONS.min(count))
        .map(|n| Connection::open(address, &poll, n))
        .collect();
    connections.iter_mut().for_each(&mut begin);
    while done < count {
        poll.poll(&mut events, Some(Duration::from_secs(30)))
            .expect("poll");
        assert!(!events.is_empty(), "no replies for 30 s");
        for event in &events {
            let c = &mut connections[event.token().0];
            c.flush();
            if let Some((status, body)) = c.receive(&mut scratch) {
                assert_eq!(status, 200, "{body}");
                answered(c.request, &body);
                done += 1;
                begin(c);
            }
        }
    }
}

fn create_accounts(address: SocketAddr, accounts: u64) {
    let random = seed();
    let ask = |out: &mut Vec<u8>, id: usize| {
        let body = format!("{{\"id\":{id},\"balance\":{START}}}");
        let key = uuid7(random, id as u32);
        post(out, format_args!("/accounts"), key, &body);
    };
    exchange(address, accounts as usize, ask, |_, _| {});
}

/// The balances of these accounts, in the same order.
fn read_accounts(address: SocketAddr, ids: &[u64]) -> Vec<u64> {
    let mut balances = vec![0; ids.len()];
    exchange(
        address,
        ids.len(),
        |out, n| get_account(out, ids[n]),
        |n, body| balances[n] = balance(body).expect("a balance"),
    );
    balances
}

#[derive(Default)]
struct Outcome {
    /// Nanoseconds, for requests answered while measuring.
    latencies: Vec<u32>,
    /// Debits answered with success, at any time.
    debits: u64,
    /// The balances that debits or fees were answered with, by account,
    /// likewise.
    left: HashMap<u64, Vec<u64>>,
    /// Transfers answered with success, at any time.
    transfers: u64,
    /// Those answered while measuring.
    measured_transfers: u64,
    /// What those transfers debited and credited, by account.
    moved: HashMap<u64, (u64, u64)>,
}

#[derive(Clone, Copy)]
struct Plan {
    address: SocketAddr,
    accounts: u64,
    scenario: Scenario,
    /// Percent of spread transfers that go from a random account to hot account 0.
    contention: u64,
    connections: usize,
    /// Nanoseconds between requests of one thread, or 0 for a closed loop.
    gap: u64,
    from: Instant,
    until: Instant,
}

fn generate(plan: Plan, mut connections: Vec<Connection>, mut poll: Poll) -> Outcome {
    let mut outcome = Outcome::default();
    let mut events = Events::with_capacity(1024);
    let mut scratch = vec![0; 16 * 1024];
    let mut rng = Rng(seed());
    let random = seed();
    let mut sent = 0u32;
    let mut in_flight = 0usize;
    let mut idle: Vec<usize> = (0..connections.len()).collect();
    let mut begin = |c: &mut Connection, at: Instant| {
        c.debit = match plan.scenario {
            Scenario::Mixed => rng.next().is_multiple_of(10),
            Scenario::Spread | Scenario::Hot => true,
            _ => false,
        };
        c.transfer = match plan.scenario {
            Scenario::MixedTransfer => rng.next().is_multiple_of(10),
            Scenario::WriteHeavyTransfer => !rng.next().is_multiple_of(10),
            Scenario::HotTransfer | Scenario::SpreadTransfer => true,
            _ => false,
        };
        let contended = matches!(
            plan.scenario,
            Scenario::SpreadTransfer | Scenario::WriteHeavyTransfer
        ) && rng.next() % 100 < plan.contention;
        let account = match plan.scenario {
            Scenario::Hot | Scenario::FeeHot | Scenario::HotTransfer => 0,
            _ if contended => 1 + rng.next() % (plan.accounts - 1),
            _ => rng.next() % plan.accounts,
        };
        c.account = account;
        if c.transfer {
            c.to = if plan.scenario == Scenario::HotTransfer {
                1
            } else if contended {
                0
            } else {
                let other = rng.next() % (plan.accounts - 1);
                other + u64::from(other >= account)
            };
            sent += 1;
            let path = format_args!("/accounts/{account}/transfer");
            let body = format!("{{\"to\":{},\"amount\":1}}", c.to);
            post(&mut c.output, path, uuid7(random, sent), &body);
        } else if plan.scenario.charges() {
            sent += 1;
            let path = format_args!("/accounts/{account}/fee");
            let key = uuid7(random, sent);
            post(&mut c.output, path, key, "{\"per_million\":1}");
        } else if c.debit {
            sent += 1;
            let path = format_args!("/accounts/{account}/debit");
            post(&mut c.output, path, uuid7(random, sent), "{\"amount\":1}");
        } else if plan.scenario == Scenario::Health {
            c.output
                .extend_from_slice(b"GET /health HTTP/1.1\r\nHost: bench\r\n\r\n");
        } else {
            get_account(&mut c.output, account);
        }
        c.begun = Some(at);
        c.flush();
    };
    let mut due = Instant::now();
    let mut last_reply = due;
    loop {
        let now = Instant::now();
        if plan.gap == 0 {
            if now < plan.until {
                for n in idle.drain(..) {
                    begin(&mut connections[n], now);
                    in_flight += 1;
                }
            }
        } else {
            while due <= now && due < plan.until {
                let Some(n) = idle.pop() else { break };
                begin(&mut connections[n], due);
                in_flight += 1;
                due += Duration::from_nanos(plan.gap);
            }
        }
        // With a schedule, requests still due are sent even if they are late.
        let finished = if plan.gap == 0 {
            now >= plan.until
        } else {
            due >= plan.until
        };
        if finished && in_flight == 0 {
            break;
        }
        // Waiting for a due time spins, since timers here are too coarse.
        let wait = if plan.gap == 0 { 1000 } else { 0 };
        match poll.poll(&mut events, Some(Duration::from_millis(wait))) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => panic!("poll: {e}"),
        }
        for event in &events {
            let n = event.token().0;
            let c = &mut connections[n];
            c.flush();
            let Some((status, body)) = c.receive(&mut scratch) else {
                continue;
            };
            let now = Instant::now();
            last_reply = now;
            let begun = c.begun.take().expect("an unasked reply");
            assert_eq!(status, 200, "{body}");
            let counted = if plan.gap == 0 { now } else { begun };
            let measured = counted >= plan.from && counted < plan.until;
            if c.transfer {
                assert_eq!(body, "{\"ok\":true}");
                outcome.moved.entry(c.account).or_default().0 += 1;
                outcome.moved.entry(c.to).or_default().1 += 1;
                outcome.transfers += 1;
                outcome.measured_transfers += u64::from(measured);
            } else if plan.scenario != Scenario::Health {
                let left = balance(&body).unwrap_or_else(|| panic!("{body}"));
                if c.debit || plan.scenario.charges() {
                    outcome.left.entry(c.account).or_default().push(left);
                }
            }
            outcome.debits += u64::from(c.debit);
            if measured {
                let ns = now.saturating_duration_since(begun).as_nanos();
                outcome.latencies.push(ns.min(u32::MAX.into()) as u32);
            }
            if plan.gap == 0 && now < plan.until {
                begin(c, now);
            } else {
                in_flight -= 1;
                idle.push(n);
            }
        }
        assert!(
            in_flight == 0 || last_reply.elapsed() < Duration::from_secs(30),
            "no replies for 30 s"
        );
    }
    outcome
}

/// Checks the balances against what was answered. `before` holds every balance
/// as it was, if they were read.
fn verify(
    address: SocketAddr,
    scenario: Scenario,
    before: Option<Vec<u64>>,
    debits: u64,
    mut answered: HashMap<u64, Vec<u64>>,
) {
    let mut changed: Vec<u64> = answered.keys().copied().collect();
    changed.sort_unstable();
    let after = read_accounts(address, &changed);
    let mut taken = 0;
    for (&account, &after) in changed.iter().zip(&after) {
        let left = answered.get_mut(&account).expect("changed");
        left.sort_unstable();
        assert_eq!(left.first(), Some(&after), "account {account}");
        let highest = *left.last().expect("an answer");
        let was = before.as_ref().map(|b| b[account as usize]);
        if scenario.charges() {
            assert!(was.is_none_or(|w| after < w), "account {account}");
        } else {
            // Every debit takes 1, so no two leave the same balance, and none
            // is skipped.
            assert!(
                left.windows(2).all(|pair| pair[0] + 1 == pair[1]),
                "account {account}: the answers do not count down by one"
            );
            assert!(was.is_none_or(|w| highest + 1 == w), "account {account}");
            taken += left.len() as u64;
        }
    }
    if !scenario.charges() {
        assert_eq!(taken, debits, "the balances do not add up");
    }
    if let Some(before) = before {
        // The rest must be as they were.
        let rest: Vec<u64> = (0..before.len() as u64)
            .filter(|account| !answered.contains_key(account))
            .collect();
        for (&account, now) in rest.iter().zip(read_accounts(address, &rest)) {
            assert_eq!(now, before[account as usize], "account {account}");
        }
    }
}

/// Checks that transfers took from one account what they gave another. `before`
/// holds the first accounts' balances as they were.
fn verify_transfers(
    address: SocketAddr,
    before: &[u64],
    transfers: u64,
    moved: &HashMap<u64, (u64, u64)>,
) {
    let debited: u64 = moved.values().map(|m| m.0).sum();
    let credited: u64 = moved.values().map(|m| m.1).sum();
    assert_eq!((debited, credited), (transfers, transfers));
    let ids: Vec<u64> = (0..before.len() as u64).collect();
    let after = read_accounts(address, &ids);
    for ((account, &was), now) in ids.into_iter().zip(before).zip(after) {
        let (debited, credited) = moved.get(&account).copied().unwrap_or_default();
        assert_eq!(now, was + credited - debited, "account {account}");
    }
}

/// Seconds that some CPUs, and all the others, have spent working.
fn busy(cpus: &[usize]) -> (f64, f64) {
    let stat = std::fs::read_to_string("/proc/stat").expect("/proc/stat");
    let (mut chosen, mut others) = (0, 0);
    for line in stat.lines() {
        let Some(rest) = line.strip_prefix("cpu") else {
            continue;
        };
        let mut words = rest.split_ascii_whitespace();
        let Some(Ok(cpu)) = words.next().map(str::parse::<usize>) else {
            continue;
        };
        if rest.starts_with(' ') {
            continue; // The total.
        }
        let t: Vec<u64> = words.map_while(|w| w.parse().ok()).collect();
        // user, nice, system, irq, softirq
        let ticks = t[0] + t[1] + t[2] + t[5] + t[6];
        if cpus.contains(&cpu) {
            chosen += ticks;
        } else {
            others += ticks;
        }
    }
    (chosen as f64 / 100.0, others as f64 / 100.0)
}

#[allow(clippy::too_many_arguments)] // As given on the command line.
fn run(
    address: SocketAddr,
    accounts: u64,
    name: &str,
    connections: usize,
    seconds: Duration,
    rate: u64,
    cpus: Vec<usize>,
    contention: u64,
) {
    let scenario = match name {
        "health" => Scenario::Health,
        "read" => Scenario::Read,
        "mixed" => Scenario::Mixed,
        "spread" => Scenario::Spread,
        "hot" => Scenario::Hot,
        "fee" => Scenario::Fee,
        "fee-hot" => Scenario::FeeHot,
        "hot-transfer" => Scenario::HotTransfer,
        "spread-transfer" => Scenario::SpreadTransfer,
        "mixed-transfer" => Scenario::MixedTransfer,
        "write-heavy-transfer" => Scenario::WriteHeavyTransfer,
        _ => panic!("unknown scenario {name}"),
    };
    assert!(
        contention == 0
            || (contention <= 100
                && matches!(
                    scenario,
                    Scenario::SpreadTransfer | Scenario::WriteHeavyTransfer
                )),
        "contention is 0 to 100, for spread-transfer or write-heavy-transfer only"
    );
    assert!(
        !scenario.transfers() || accounts >= 2,
        "a transfer needs two accounts"
    );
    let writes = !matches!(scenario, Scenario::Health | Scenario::Read);
    // Transfers always have some accounts read, to check them against.
    let read_first = writes && (scenario.transfers() || accounts <= FULL_CHECK);
    let before = read_first.then(|| {
        let first: Vec<u64> = (0..accounts.min(FULL_CHECK)).collect();
        read_accounts(address, &first)
    });

    let threads = THREADS.min(connections);
    let mut opened = Vec::new();
    for t in 0..threads {
        let poll = Poll::new().expect("poll");
        let share = connections / threads + usize::from(t < connections % threads);
        let list: Vec<Connection> = (0..share)
            .map(|n| Connection::open(address, &poll, n))
            .collect();
        opened.push((list, poll));
    }
    let from = Instant::now() + WARMUP;
    let plan = Plan {
        address,
        accounts,
        scenario,
        contention,
        connections,
        gap: (1_000_000_000 * threads as u64)
            .checked_div(rate)
            .unwrap_or(0),
        from,
        until: from + seconds,
    };
    let workers: Vec<_> = opened
        .into_iter()
        .map(|(list, poll)| thread::spawn(move || generate(plan, list, poll)))
        .collect();
    thread::sleep(plan.from - Instant::now());
    let busy_before = busy(&cpus);
    thread::sleep(plan.until - Instant::now());
    let busy_after = busy(&cpus);
    let mut all = Outcome::default();
    for worker in workers {
        let outcome = worker.join().expect("a load thread failed");
        all.latencies.extend(outcome.latencies);
        all.debits += outcome.debits;
        for (account, left) in outcome.left {
            all.left.entry(account).or_default().extend(left);
        }
        all.transfers += outcome.transfers;
        all.measured_transfers += outcome.measured_transfers;
        for (account, (debited, credited)) in outcome.moved {
            let moved = all.moved.entry(account).or_default();
            moved.0 += debited;
            moved.1 += credited;
        }
    }
    let mut checked = String::new();
    if scenario.transfers() {
        let before = before.expect("read before a run with transfers");
        verify_transfers(plan.address, &before, all.transfers, &all.moved);
        checked = format!(" checked_accounts={}", before.len());
    } else if writes {
        verify(plan.address, scenario, before, all.debits, all.left);
    }
    let mut l = all.latencies;
    l.sort_unstable();
    assert!(!l.is_empty(), "nothing was answered");
    let at =
        |per_mille: usize| f64::from(l[(l.len() * per_mille / 1000).min(l.len() - 1)]) / 1000.0;
    let n = l.len() as f64;
    let per_second = |count: f64| count / seconds.as_secs_f64();
    let ops = format!("ops_s={:.0}", per_second(n));
    let transfers = format!(
        "transfers_s={:.0}",
        per_second(all.measured_transfers as f64)
    );
    let rates = match scenario {
        Scenario::HotTransfer | Scenario::SpreadTransfer => transfers,
        Scenario::MixedTransfer | Scenario::WriteHeavyTransfer => format!("{ops} {transfers}"),
        _ => ops,
    };
    let contention = if scenario.transfers() {
        format!(" contention={contention}")
    } else {
        String::new()
    };
    println!(
        "scenario={name} connections={} rate={rate}{contention} {rates} p50_us={:.0} p99_us={:.0} p999_us={:.0} max_us={:.0} \
         cpu_us={:.2} server_cores={:.2} load_cores={:.2}{checked} verified=yes",
        plan.connections,
        at(500),
        at(990),
        at(999),
        at(1000),
        (busy_after.0 - busy_before.0) * 1e6 / n,
        (busy_after.0 - busy_before.0) / seconds.as_secs_f64(),
        (busy_after.1 - busy_before.1) / seconds.as_secs_f64(),
    );
}

//! HTTP load, with every reply checked.
//!
//! ```text
//! load setup <addr> <accounts>
//! load run   <addr> <accounts> <scenario> <connections> <seconds> <rate> <server cpus>
//! ```
//!
//! Scenarios: `health`, `read`, `mixed` (9 reads to 1 debit), `spread` (debits
//! of random accounts), `hot` (debits of one account), `fee` and `fee-hot`
//! (fees of a millionth of the balance, from random accounts or from one).
//!
//! `rate` 0 is a closed loop: each connection sends its next request when the
//! last is answered. Otherwise requests are due at fixed times, and latency is
//! counted from when one was due, so a slow server cannot hide its queue.
//!
//! A run with debits reads every balance before and after, and fails unless
//! they went down by exactly the number of debits answered with success. A run
//! with fees fails unless each account ended at the lowest balance any fee on
//! it was answered with, or unchanged if it had none.

use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::net::SocketAddr;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use mio::net::TcpStream;
use mio::{Events, Interest, Poll, Token};

const START: u64 = 1_000_000_000_000;
const THREADS: usize = 2;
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
}

impl Scenario {
    fn charges(self) -> bool {
        matches!(self, Scenario::Fee | Scenario::FeeHot)
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match args[..] {
        ["setup", addr, accounts] => {
            let accounts = accounts.parse().expect("accounts");
            each_account(addr.parse().expect("address"), accounts, true);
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
        ] => run(
            addr.parse().expect("address"),
            accounts.parse().expect("accounts"),
            scenario,
            connections.parse().expect("connections"),
            Duration::from_secs(seconds.parse().expect("seconds")),
            rate.parse().expect("rate"),
            cpus.split(',').map(|c| c.parse().expect("cpu")).collect(),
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
    /// The account asked about.
    account: u64,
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
            account: 0,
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

/// Creates every account, or reads every balance.
fn each_account(address: SocketAddr, accounts: u64, create: bool) -> Vec<u64> {
    let mut poll = Poll::new().expect("poll");
    let mut events = Events::with_capacity(256);
    let mut scratch = vec![0; 16 * 1024];
    let mut next = 0;
    let random = seed();
    let mut balances = vec![0; accounts as usize];
    let mut done = 0;
    let mut begin = |c: &mut Connection| {
        if next == accounts {
            return;
        }
        if create {
            let body = format!("{{\"id\":{next},\"balance\":{START}}}");
            let key = uuid7(random, next as u32);
            post(&mut c.output, format_args!("/accounts"), key, &body);
        } else {
            get_account(&mut c.output, next);
        }
        c.account = next;
        next += 1;
        c.flush();
    };
    let mut connections: Vec<Connection> = (0..64)
        .map(|n| Connection::open(address, &poll, n))
        .collect();
    connections.iter_mut().for_each(&mut begin);
    while done < accounts {
        poll.poll(&mut events, Some(Duration::from_secs(30)))
            .expect("poll");
        assert!(!events.is_empty(), "no replies for 30 s");
        for event in &events {
            let c = &mut connections[event.token().0];
            c.flush();
            if let Some((status, body)) = c.receive(&mut scratch) {
                assert_eq!(status, 200, "{body}");
                if !create {
                    balances[c.account as usize] = balance(&body).expect("a balance");
                }
                done += 1;
                begin(c);
            }
        }
    }
    balances
}

#[derive(Default)]
struct Outcome {
    /// Nanoseconds, for requests answered while measuring.
    latencies: Vec<u32>,
    /// Debits answered with success, at any time.
    debits: u64,
    /// The lowest balance a fee on each account was answered with, likewise.
    lowest: HashMap<u64, u64>,
}

impl Outcome {
    fn charged(&mut self, account: u64, left: u64) {
        let lowest = self.lowest.entry(account).or_insert(left);
        *lowest = left.min(*lowest);
    }
}

#[derive(Clone, Copy)]
struct Plan {
    address: SocketAddr,
    accounts: u64,
    scenario: Scenario,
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
            Scenario::Health | Scenario::Read | Scenario::Fee | Scenario::FeeHot => false,
            Scenario::Mixed => rng.next().is_multiple_of(10),
            Scenario::Spread | Scenario::Hot => true,
        };
        let account = match plan.scenario {
            Scenario::Hot | Scenario::FeeHot => 0,
            _ => rng.next() % plan.accounts,
        };
        c.account = account;
        if plan.scenario.charges() {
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
            if plan.scenario != Scenario::Health {
                let left = balance(&body).unwrap_or_else(|| panic!("{body}"));
                if plan.scenario.charges() {
                    outcome.charged(c.account, left);
                }
            }
            outcome.debits += u64::from(c.debit);
            let counted = if plan.gap == 0 { now } else { begun };
            if counted >= plan.from && counted < plan.until {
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

fn run(
    address: SocketAddr,
    accounts: u64,
    name: &str,
    connections: usize,
    seconds: Duration,
    rate: u64,
    cpus: Vec<usize>,
) {
    let scenario = match name {
        "health" => Scenario::Health,
        "read" => Scenario::Read,
        "mixed" => Scenario::Mixed,
        "spread" => Scenario::Spread,
        "hot" => Scenario::Hot,
        "fee" => Scenario::Fee,
        "fee-hot" => Scenario::FeeHot,
        _ => panic!("unknown scenario {name}"),
    };
    let writes = !matches!(scenario, Scenario::Health | Scenario::Read);
    let before = if writes {
        each_account(address, accounts, false)
    } else {
        Vec::new()
    };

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
        for (account, left) in outcome.lowest {
            all.charged(account, left);
        }
    }
    if writes {
        let after = each_account(plan.address, accounts, false);
        if scenario.charges() {
            for (account, (&before, &after)) in before.iter().zip(&after).enumerate() {
                let want = all.lowest.get(&(account as u64)).copied();
                assert_eq!(after, want.unwrap_or(before), "account {account}");
                assert!(want.is_none_or(|w| w < before), "account {account}");
            }
        } else {
            let (before, after): (u64, u64) = (before.iter().sum(), after.iter().sum());
            assert_eq!(before - after, all.debits, "the balances do not add up");
        }
    }
    let mut l = all.latencies;
    l.sort_unstable();
    assert!(!l.is_empty(), "nothing was answered");
    let at =
        |per_mille: usize| f64::from(l[(l.len() * per_mille / 1000).min(l.len() - 1)]) / 1000.0;
    let n = l.len() as f64;
    println!(
        "scenario={name} connections={} rate={rate} ops_s={:.0} p50_us={:.0} p99_us={:.0} p999_us={:.0} max_us={:.0} \
         cpu_us={:.2} server_cores={:.2} load_cores={:.2} verified=yes",
        plan.connections,
        n / seconds.as_secs_f64(),
        at(500),
        at(990),
        at(999),
        at(1000),
        (busy_after.0 - busy_before.0) * 1e6 / n,
        (busy_after.0 - busy_before.0) / seconds.as_secs_f64(),
        (busy_after.1 - busy_before.1) / seconds.as_secs_f64(),
    );
}

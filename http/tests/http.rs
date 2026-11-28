//! The HTTP server and API over real sockets.

#[path = "../../tests/common/mod.rs"]
mod common;

use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use common::{FakeDir, Rng};
use dimedb::{Engine, Options};
use dimedb_http::api::Api;
use dimedb_http::http::{Config, MAX_BODY, Server};

fn dir(name: &str) -> PathBuf {
    let dir =
        Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("http-{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    dir
}

fn serve(api: Api) -> Server {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let config = Config {
        workers: 2,
        ..Config::default()
    };
    Server::start(listener, Arc::new(api), config).unwrap()
}

/// A server on a disk made of memory.
fn server() -> Server {
    server_on(&disk())
}

fn disk() -> FakeDir {
    FakeDir::new(1)
}

/// Small logs: each one is made of memory, and zeroed. Keys expire, as they
/// do in the server.
fn options() -> Options {
    let mut options = Options {
        log_size: 1 << 20,
        ..Options::default()
    };
    options.limits.retry_window_ms = Some(600_000);
    options
}

fn server_on(disk: &FakeDir) -> Server {
    serve(Api::new(Engine::start(disk.clone(), options()).unwrap()))
}

struct Client {
    stream: BufReader<TcpStream>,
}

#[derive(Debug, PartialEq, Eq)]
struct Reply {
    status: u16,
    head: String,
    body: String,
}

impl Client {
    fn new(address: SocketAddr) -> Client {
        let stream = TcpStream::connect(address).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        stream.set_nodelay(true).unwrap();
        Client {
            stream: BufReader::new(stream),
        }
    }

    fn send(&mut self, bytes: &[u8]) {
        self.stream.get_mut().write_all(bytes).unwrap();
    }

    fn reply_to(&mut self, head_only: bool) -> Option<Reply> {
        let mut head = String::new();
        loop {
            let mut line = String::new();
            if self.stream.read_line(&mut line).ok()? == 0 {
                return None;
            }
            if line == "\r\n" {
                break;
            }
            head.push_str(&line);
        }
        let length = head
            .lines()
            .find_map(|l| l.strip_prefix("Content-Length: "))
            .unwrap()
            .parse()
            .unwrap();
        let mut body = vec![0; if head_only { 0 } else { length }];
        self.stream.read_exact(&mut body).ok()?;
        Some(Reply {
            status: head.split(' ').nth(1).unwrap().parse().unwrap(),
            head,
            body: String::from_utf8(body).unwrap(),
        })
    }

    fn reply(&mut self) -> Reply {
        self.reply_to(false).expect("a reply")
    }

    /// The server has closed its side.
    fn closed(&mut self) -> bool {
        matches!(self.stream.read(&mut [0; 1]), Ok(0))
    }

    fn get(&mut self, path: &str) -> (u16, String) {
        self.send(format!("GET {path} HTTP/1.1\r\nHost: x\r\n\r\n").as_bytes());
        let r = self.reply();
        (r.status, r.body)
    }

    fn post(&mut self, path: &str, key: u128, body: &str) -> (u16, String) {
        self.send(&post(path, key, body));
        let r = self.reply();
        (r.status, r.body)
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

/// A UUIDv7 made at `time`, with `n` (below 2^62) telling it apart.
fn uuid7(time: u64, n: u128) -> u128 {
    assert!(n < 1 << 62);
    u128::from(time) << 80 | 7 << 76 | 0b10 << 62 | n
}

/// The key numbered `n`: a UUIDv7 made when the tests started, so that asking
/// again gives the same one.
fn key(n: u128) -> u128 {
    static STARTED: OnceLock<u64> = OnceLock::new();
    uuid7(*STARTED.get_or_init(now_ms), n)
}

/// A request to change something, with the key numbered `n`.
fn post(path: &str, n: u128, body: &str) -> Vec<u8> {
    post_as(path, &format!("{:032x}", key(n)), body)
}

fn post_as(path: &str, key: &str, body: &str) -> Vec<u8> {
    format!(
        "POST {path} HTTP/1.1\r\nHost: x\r\nIdempotency-Key: {key}\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

fn ok(balance: u64) -> (u16, String) {
    (200, format!("{{\"balance\":{balance}}}"))
}

fn error(status: u16, code: &str) -> (u16, String) {
    (status, format!("{{\"error\":\"{code}\"}}"))
}

#[test]
fn accounts() {
    let server = server();
    let mut c = Client::new(server.address());
    assert_eq!(c.get("/health").0, 200);
    assert_eq!(c.get("/accounts/7"), error(404, "no_such_account"));
    let new = "{\"id\":7,\"balance\":100}";
    assert_eq!(c.post("/accounts", 1, new).0, 200);
    assert_eq!(c.post("/accounts", 2, new), error(409, "exists"));
    let debit = "{\"amount\":30}";
    assert_eq!(c.post("/accounts/7/debit", 3, debit), ok(70));
    // A retry gets the first answer, and changes nothing.
    assert_eq!(c.post("/accounts/7/debit", 4, debit), ok(40));
    assert_eq!(c.post("/accounts/7/debit", 3, debit), ok(70));
    assert_eq!(c.get("/accounts/7"), ok(40));
    let conflict = error(422, "idempotency_key_reused");
    assert_eq!(c.post("/accounts/7/credit", 3, debit), conflict);
    assert_eq!(
        c.post("/accounts/7/debit", 5, "{\"amount\":41}"),
        (409, "{\"error\":\"insufficient\",\"balance\":40}".into())
    );
    assert_eq!(c.post("/accounts/7/credit", 6, "{\"amount\":2}"), ok(42));
    assert_eq!(c.get("/accounts/7?x=1"), ok(42));
    assert_eq!(c.get("http://x/accounts/7"), ok(42));
}

#[test]
fn transfers() {
    let server = server();
    let mut c = Client::new(server.address());
    for (key, new) in [
        (1, "{\"id\":7,\"balance\":100}"),
        (2, "{\"id\":8,\"balance\":0}"),
    ] {
        assert_eq!(c.post("/accounts", key, new).0, 200);
    }
    let made = (200, "{\"ok\":true}".to_string());
    let path = "/accounts/7/transfer";
    let thirty = "{\"to\":8,\"amount\":30}";
    assert_eq!(c.post(path, 3, thirty), made);
    // A retry gets the first answer, and moves nothing more.
    assert_eq!(c.post(path, 3, thirty), made);
    assert_eq!(c.get("/accounts/7"), ok(70));
    assert_eq!(c.get("/accounts/8"), ok(30));
    let more = "{\"to\":8,\"amount\":31}";
    assert_eq!(c.post(path, 3, more), error(422, "idempotency_key_reused"));
    assert_eq!(
        c.post(path, 4, "{\"to\":8,\"amount\":71}"),
        (409, "{\"error\":\"insufficient\",\"balance\":70}".into())
    );
    assert_eq!(
        c.post(path, 5, "{\"to\":9,\"amount\":1}"),
        error(404, "no_such_account")
    );
    let invalid = error(422, "invalid");
    assert_eq!(c.post(path, 6, "{\"to\":7,\"amount\":1}"), invalid);
    assert_eq!(c.post(path, 7, "{\"to\":8,\"amount\":0}"), invalid);
    assert_eq!(c.get("/accounts/7"), ok(70));
    assert_eq!(c.get("/accounts/8"), ok(30));
}

#[test]
fn fees() {
    let server = server();
    let mut c = Client::new(server.address());
    let new = "{\"id\":7,\"balance\":1000000}";
    assert_eq!(c.post("/accounts", 1, new).0, 200);
    let tenth = "{\"per_million\":100000}";
    assert_eq!(c.post("/accounts/7/fee", 2, tenth), ok(900_000));
    assert_eq!(
        c.post("/accounts/7/debit", 3, "{\"amount\":1}"),
        ok(899_999)
    );
    // The first answer, though the fee would now be another.
    assert_eq!(c.post("/accounts/7/fee", 2, tenth), ok(900_000));
    assert_eq!(c.get("/accounts/7"), ok(899_999));
    let other = "{\"per_million\":100001}";
    let reused = error(422, "idempotency_key_reused");
    assert_eq!(c.post("/accounts/7/fee", 2, other), reused);
    // Less than 1 is taken as 1.
    let least = "{\"per_million\":1}";
    assert_eq!(c.post("/accounts/7/fee", 4, least), ok(899_998));
    for (n, rate) in [(5, 0), (6, 1_000_001)] {
        let body = format!("{{\"per_million\":{rate}}}");
        let invalid = error(422, "invalid");
        assert_eq!(c.post("/accounts/7/fee", n, &body), invalid);
    }
    let missing = error(404, "no_such_account");
    assert_eq!(c.post("/accounts/8/fee", 7, tenth), missing);
    let all = "{\"per_million\":1000000}";
    assert_eq!(c.post("/accounts/7/fee", 8, all), ok(0));
    assert_eq!(
        c.post("/accounts/7/fee", 9, all),
        (409, "{\"error\":\"insufficient\",\"balance\":0}".into())
    );
    let bad = error(400, "bad_body");
    assert_eq!(c.post("/accounts/7/fee", 10, "{\"amount\":1}"), bad);
}

#[test]
fn requests_can_be_looked_up() {
    let server = server();
    let mut c = Client::new(server.address());
    let dashed = |key: u128| {
        let hex = format!("{key:032x}");
        format!(
            "{}-{}-{}-{}-{}",
            &hex[..8],
            &hex[8..12],
            &hex[12..16],
            &hex[16..20],
            &hex[20..]
        )
    };
    assert_eq!(c.post("/accounts", 1, "{\"id\":7,\"balance\":100}").0, 200);
    assert_eq!(c.post("/accounts/7/debit", 2, "{\"amount\":30}"), ok(70));
    let applied = (
        200,
        "{\"state\":\"applied\",\"status\":200,\"response\":{\"balance\":70}}".into(),
    );
    assert_eq!(c.get(&format!("/requests/{}", dashed(key(2)))), applied);
    assert_eq!(c.get(&format!("/requests/{:032x}", key(2))), applied);
    let not_yet = (200, "{\"state\":\"not_applied\",\"retryable\":true}".into());
    assert_eq!(c.get(&format!("/requests/{}", dashed(key(3)))), not_yet);
    // Made an hour ago: too old to retry, and never applied.
    let old = uuid7(now_ms() - 3_600_000, 4);
    let never = (
        200,
        "{\"state\":\"not_applied\",\"retryable\":false}".into(),
    );
    assert_eq!(c.get(&format!("/requests/{}", dashed(old))), never);
    assert_eq!(c.get("/requests/7"), error(404, "not_found"));
}

#[test]
fn seats() {
    let server = server();
    let mut c = Client::new(server.address());
    assert_eq!(c.post("/seats", 1, "{\"count\":10}").0, 200);
    let hold = "{\"buyer\":1,\"hold_ms\":600000}";
    assert_eq!(c.post("/seats/3/hold", 2, hold).0, 200);
    let other = "{\"buyer\":2,\"hold_ms\":600000}";
    assert_eq!(c.post("/seats/3/hold", 3, other), error(409, "taken"));
    assert!(c.get("/seats/3").1.contains("held"));
    let buyer = "{\"buyer\":1}";
    assert_eq!(c.post("/seats/3/confirm", 4, buyer).0, 200);
    assert_eq!(
        c.get("/seats/3"),
        (200, "{\"state\":\"sold\",\"buyer\":1}".into())
    );
    assert_eq!(
        c.post("/seats/3/cancel", 5, buyer),
        error(409, "not_holder")
    );
    assert_eq!(c.get("/seats/10"), error(404, "no_such_seat"));
}

#[test]
fn bad_calls_are_refused_and_the_connection_goes_on() {
    let server = server();
    let mut c = Client::new(server.address());
    assert_eq!(c.get("/nope").0, 404);
    assert_eq!(c.get("/accounts/+7").0, 404);
    assert_eq!(c.get("/accounts/99999999999999999999").0, 404);
    assert_eq!(c.get("/accounts/7/debit").0, 405);
    for body in [
        "",
        "{}",
        "{\"amount\":-1}",
        "{\"amount\":1.5}",
        "{\"amount\":1,\"x\":2}",
        "{\"amount\":1,\"amount\":2}",
        "{\"amount\":18446744073709551616}",
        "[1]",
        "{\"amount\":1}x",
    ] {
        assert_eq!(
            c.post("/accounts/7/debit", 1, body),
            error(400, "bad_body"),
            "{body}"
        );
    }
    let good = format!("{:032x}", key(1));
    for lines in [
        String::new(),
        "Idempotency-Key: 1\r\n".into(),
        format!("Idempotency-Key: {}g\r\n", &good[..31]),
        format!("Idempotency-Key: \"{good}\r\n"),
        format!("Idempotency-Key: {good}\r\nIdempotency-Key: {good}\r\n"),
    ] {
        c.send(format!("POST /accounts/7/debit HTTP/1.1\r\nHost: x\r\n{lines}Content-Length: 12\r\n\r\n{{\"amount\":1}}").as_bytes());
        assert_eq!(c.reply().status, 400, "{lines}");
    }
    // Dashes and quotes are allowed.
    let dashed = format!(
        "\"{}-{}-{}-{}-{}\"",
        &good[..8],
        &good[8..12],
        &good[12..16],
        &good[16..20],
        &good[20..]
    );
    c.send(&post_as("/accounts/7/debit", &dashed, "{\"amount\":1}"));
    assert_eq!(c.reply().status, 404);
    c.send(b"HEAD /health HTTP/1.1\r\nHost: x\r\n\r\n");
    let head = c.reply_to(true).unwrap();
    assert!(head.head.contains("Content-Length: 11"));
    assert_eq!(c.get("/health").0, 200);
}

#[test]
fn keys_must_say_when_they_were_made_and_be_recent() {
    let server = server();
    let mut c = Client::new(server.address());
    c.post("/accounts", 1, "{\"id\":7,\"balance\":100}");
    let mut debit = |key: u128| {
        let request = post_as(
            "/accounts/7/debit",
            &format!("{key:032x}"),
            "{\"amount\":1}",
        );
        c.send(&request);
        let reply = c.reply();
        (reply.status, reply.body)
    };
    let minutes = 60_000;
    assert_eq!(debit(uuid7(now_ms() - 9 * minutes, 2)), ok(99));
    assert_eq!(
        debit(uuid7(now_ms() - 11 * minutes, 3)),
        error(422, "idempotency_key_expired")
    );
    assert_eq!(debit(uuid7(now_ms() + 4 * minutes, 4)), ok(98));
    assert_eq!(
        debit(uuid7(now_ms() + 6 * minutes, 5)),
        error(422, "idempotency_key_from_future")
    );
    // A random UUID (version 4), and version 7 in the wrong variant.
    let not_v7 = error(400, "idempotency_key_must_be_uuidv7");
    assert_eq!(debit(key(6) ^ (3 << 76)), not_v7);
    assert_eq!(debit(key(6) ^ (1 << 62)), not_v7);
    assert_eq!(c.get("/accounts/7"), ok(98));
}

/// Requests that could be read two ways, or should not be read at all.
#[test]
fn malformed_requests_get_an_error_and_a_closed_connection() {
    let server = server();
    let host = "Host: x\r\n";
    let long = "a".repeat(9000);
    let many = "a: b\r\n".repeat(100);
    let smuggled = "GET /accounts/1 HTTP/1.1\r\nHost: x\r\n\r\n";
    let cases: Vec<(u16, String)> = vec![
        (400, "nonsense\r\n\r\n".into()),
        (400, "\0\0\0\0\r\n\r\n".into()),
        (400, "GET / HTTP/1.1\r\n\r\n".into()),
        (400, format!("GET / HTTP/1.1\r\n{host}{host}\r\n")),
        (400, format!("GET x HTTP/1.1\r\n{host}\r\n")),
        (505, format!("GET /a b HTTP/1.1\r\n{host}\r\n")),
        (400, format!("GET / HTTP/1.1\r\n{host}Bad Name: x\r\n\r\n")),
        (
            400,
            format!("GET / HTTP/1.1\r\n{host}Content-Length : 5\r\n\r\n{smuggled}"),
        ),
        (
            400,
            format!("GET / HTTP/1.1\r\n{host}X: y\r\n folded\r\n\r\n"),
        ),
        (
            400,
            format!("POST / HTTP/1.1\r\n{host}Content-Length: 3\r\nContent-Length: 3\r\n\r\nabc"),
        ),
        (
            400,
            format!("POST / HTTP/1.1\r\n{host}Content-Length: +3\r\n\r\nabc"),
        ),
        (
            400,
            format!("POST / HTTP/1.1\r\n{host}Content-Length: 3, 3\r\n\r\nabc"),
        ),
        (
            400,
            format!("POST / HTTP/1.1\r\n{host}Content-Length: -1\r\n\r\n"),
        ),
        (
            400,
            format!("POST / HTTP/1.1\r\n{host}Content-Length: 99999999999999999999999\r\n\r\n"),
        ),
        (
            400,
            format!(
                "POST / HTTP/1.1\r\n{host}Content-Length: 0\r\nTransfer-Encoding: chunked\r\n\r\n{smuggled}"
            ),
        ),
        (
            411,
            format!(
                "POST / HTTP/1.1\r\n{host}Transfer-Encoding: chunked\r\n\r\n0\r\n\r\n{smuggled}"
            ),
        ),
        (
            413,
            format!(
                "POST / HTTP/1.1\r\n{host}Content-Length: {}\r\n\r\n",
                MAX_BODY + 1
            ),
        ),
        (
            417,
            format!("POST / HTTP/1.1\r\n{host}Content-Length: 3\r\nExpect: 100-continue\r\n\r\n"),
        ),
        (431, format!("GET / HTTP/1.1\r\n{host}X: {long}\r\n\r\n")),
        (431, format!("GET /{long}")),
        (431, format!("GET / HTTP/1.1\r\n{host}{many}\r\n")),
    ];
    for (status, text) in cases {
        let mut c = Client::new(server.address());
        c.send(text.as_bytes());
        let reply = c.reply();
        assert_eq!(reply.status, status, "{text}");
        assert!(reply.head.contains("Connection: close"), "{text}");
        assert!(c.closed(), "more than one reply to {text}");
    }
    assert_eq!(Client::new(server.address()).get("/health").0, 200);
}

#[test]
fn requests_may_arrive_in_pieces_or_all_at_once() {
    let server = server();
    let mut c = Client::new(server.address());
    for byte in post("/accounts", 1, "{\"id\":1,\"balance\":1000}") {
        c.send(&[byte]);
    }
    assert_eq!(c.reply().status, 200);
    // Pipelined writes and reads are answered in order, and a read sees the
    // write before it.
    let mut all = Vec::new();
    for i in 0..200 {
        all.extend(post("/accounts/1/debit", 10 + i, "{\"amount\":1}"));
        all.extend_from_slice(b"GET /accounts/1 HTTP/1.1\r\nHost: x\r\n\r\n");
    }
    c.send(&all);
    for i in 0..200 {
        for _ in 0..2 {
            let r = c.reply();
            assert_eq!((r.status, r.body), ok(999 - i));
        }
    }
    // More pipelined reads than there is buffer for unsent replies, from a
    // client that does not read until it has sent them all.
    let mut writer = c.stream.get_ref().try_clone().unwrap();
    let reads = b"GET /accounts/1 HTTP/1.1\r\nHost: x\r\n\r\n".repeat(20_000);
    let sender = std::thread::spawn(move || writer.write_all(&reads).unwrap());
    for _ in 0..20_000 {
        let r = c.reply();
        assert_eq!((r.status, r.body), ok(800));
    }
    sender.join().unwrap();
}

#[test]
fn connections_end_when_they_should() {
    let server = server();
    let mut c = Client::new(server.address());
    c.send(b"GET /health HTTP/1.1\r\nHost: x\r\nConnection: foo, Close\r\n\r\n");
    assert!(c.reply().head.contains("Connection: close"));
    assert!(c.closed());

    let mut c = Client::new(server.address());
    c.send(b"GET /health HTTP/1.0\r\n\r\n");
    assert_eq!(c.reply().status, 200);
    assert!(c.closed());

    // A client that has finished sending still gets its reply.
    let mut c = Client::new(server.address());
    c.send(&post("/accounts", 1, "{\"id\":1,\"balance\":1}"));
    c.stream.get_ref().shutdown(Shutdown::Write).unwrap();
    assert_eq!(c.reply().status, 200);
    assert!(c.closed());

    // One that left is not answered, but its request happened.
    let mut c = Client::new(server.address());
    c.send(&post("/accounts", 2, "{\"id\":2,\"balance\":5}"));
    drop(c);
    let mut c = Client::new(server.address());
    for attempt in 0.. {
        if c.get("/accounts/2") == ok(5) {
            break;
        }
        assert!(attempt < 1000);
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn connections_over_the_limit_are_closed() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let db = Engine::start(disk(), options()).unwrap();
    let config = Config {
        workers: 2,
        max_connections: 3,
    };
    let server = Server::start(listener, Arc::new(Api::new(db)), config).unwrap();
    let mut kept: Vec<Client> = (0..3).map(|_| Client::new(server.address())).collect();
    for c in &mut kept {
        assert_eq!(c.get("/health").0, 200);
    }
    assert!(Client::new(server.address()).closed());
    drop(kept);
    for attempt in 0.. {
        let mut c = Client::new(server.address());
        // Refused connections may be reset rather than closed.
        if c.stream
            .get_mut()
            .write_all(b"GET /health HTTP/1.1\r\nHost: x\r\n\r\n")
            .is_ok()
            && c.reply_to(false).is_some()
        {
            break;
        }
        assert!(attempt < 1000, "closed connections still count");
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn noise_does_no_harm() {
    let server = server();
    let mut rng = Rng(5);
    let valid = post("/accounts", 1, "{\"id\":1,\"balance\":1000}");
    for _ in 0..2000 {
        let mut bytes = valid.repeat(1 + rng.below(3) as usize);
        for _ in 0..1 + rng.below(6) {
            let at = rng.below(bytes.len() as u64) as usize;
            match rng.below(3) {
                0 => bytes[at] = rng.next() as u8,
                1 if bytes.len() > 1 => drop(bytes.remove(at)),
                _ => bytes.truncate(at + 1),
            }
        }
        let mut c = Client::new(server.address());
        // The server may close before it has read everything.
        let _ = c.stream.get_mut().write_all(&bytes);
        let _ = c.stream.get_ref().shutdown(Shutdown::Write);
        while c.reply_to(false).is_some() {}
    }
    assert_eq!(Client::new(server.address()).get("/health").0, 200);
}

#[test]
fn a_disk_failure_is_reported_and_reads_go_on() {
    let disk = disk();
    let server = server_on(&disk);
    let mut c = Client::new(server.address());
    c.post("/accounts", 1, "{\"id\":1,\"balance\":10}");
    // Wait for the spare, so that the housekeeper is idle.
    while !dimedb::disk::Dir::list(&disk)
        .unwrap()
        .contains(&"spare".to_string())
    {
        std::thread::sleep(Duration::from_millis(1));
    }
    disk.machine().fail_per_mille = 1000;
    let debit = "{\"amount\":1}";
    let unknown = error(503, "outcome_unknown");
    assert_eq!(c.post("/accounts/1/debit", 2, debit), unknown);
    disk.machine().fail_per_mille = 0;
    let stopped = error(503, "stopped");
    assert_eq!(c.post("/accounts/1/debit", 3, debit), stopped);
    assert_eq!(c.get("/accounts/1"), ok(10));
}

/// Many clients debit one account. Everything adds up, and no two replies
/// carry the same balance.
#[test]
fn concurrent_clients_share_one_balance() {
    let dir = dir("shared");
    let server = serve(Api::new(Engine::open(&dir, Options::default()).unwrap()));
    let address = server.address();
    Client::new(address).post("/accounts", 1, "{\"id\":1,\"balance\":5000}");
    let threads: Vec<_> = (0..32u128)
        .map(|t| {
            std::thread::spawn(move || {
                let mut c = Client::new(address);
                (0..100u128)
                    .map(|i| {
                        let key = (t + 1) << 32 | i;
                        let first = c.post("/accounts/1/debit", key, "{\"amount\":1}");
                        if i % 10 == 0 {
                            // From another connection, so another worker.
                            let mut other = Client::new(address);
                            let again = other.post("/accounts/1/debit", key, "{\"amount\":1}");
                            assert_eq!(first, again);
                        }
                        assert_eq!(first.0, 200);
                        first.1
                    })
                    .collect::<Vec<_>>()
            })
        })
        .collect();
    let mut seen: Vec<String> = threads
        .into_iter()
        .flat_map(|t| t.join().unwrap())
        .collect();
    seen.sort();
    seen.dedup();
    assert_eq!(seen.len(), 3200);
    assert_eq!(Client::new(address).get("/accounts/1"), ok(1800));
}

struct Process(Child, SocketAddr);

impl Process {
    fn start(dir: &Path) -> Process {
        let mut child = Command::new(env!("CARGO_BIN_EXE_dimedb-server"))
            .arg(dir)
            // Small logs, so that kills land while snapshots are made.
            .args(["--listen", "127.0.0.1:0", "--log-mb", "1"])
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut line = String::new();
        BufReader::new(child.stderr.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        let address = line.trim().rsplit("http://").next().unwrap();
        Process(child, address.parse().expect(&line))
    }

    fn kill(mut self) {
        // SIGKILL.
        self.0.kill().unwrap();
        self.0.wait().unwrap();
    }
}

/// A killed process, not a power cut: the operating system keeps its memory.
#[test]
fn answered_requests_survive_kill_9() {
    let dir = dir("kill");
    let mut acked = 0;
    let mut sent = 0;
    for round in 0..3u128 {
        let server = Process::start(&dir);
        let address = server.1;
        if round == 0 {
            let new = "{\"id\":1,\"balance\":1000000}";
            assert_eq!(Client::new(address).post("/accounts", 1, new).0, 200);
        }
        let stop = Arc::new(AtomicBool::new(false));
        let done_count = Arc::new(AtomicUsize::new(0));
        let threads: Vec<_> = (0..16u128)
            .map(|t| {
                let stop = stop.clone();
                let done_count = done_count.clone();
                std::thread::spawn(move || {
                    let mut c = Client::new(address);
                    let mut replies = Vec::new();
                    for i in 0u128.. {
                        let key = (round + 1) << 48 | t << 32 | i;
                        if stop.load(Ordering::Relaxed) {
                            return (i, replies);
                        }
                        let request = post("/accounts/1/debit", key, "{\"amount\":1}");
                        if c.stream.get_mut().write_all(&request).is_err() {
                            return (i + 1, replies);
                        }
                        match c.reply_to(false) {
                            Some(r) => {
                                assert_eq!(r.status, 200);
                                done_count.fetch_add(1, Ordering::Relaxed);
                                replies.push((key, r.body));
                            }
                            None => return (i + 1, replies),
                        }
                    }
                    unreachable!()
                })
            })
            .collect();
        let min_end = Instant::now() + Duration::from_millis(200);
        let deadline = Instant::now() + Duration::from_secs(10);
        while (Instant::now() < min_end || done_count.load(Ordering::Relaxed) <= 100)
            && Instant::now() < deadline
        {
            std::thread::sleep(Duration::from_millis(10));
        }
        server.kill();
        stop.store(true, Ordering::Relaxed);
        let mut replies = Vec::new();
        for thread in threads {
            let (n, r) = thread.join().unwrap();
            sent += n as u64;
            acked += r.len() as u64;
            replies.extend(r);
        }
        assert!(replies.len() > 100, "only {} replies", replies.len());

        let server = Process::start(&dir);
        let mut c = Client::new(server.1);
        let before = c.get("/accounts/1");
        for (key, body) in &replies {
            let again = c.post("/accounts/1/debit", *key, "{\"amount\":1}");
            assert_eq!(again, (200, body.clone()));
        }
        assert_eq!(c.get("/accounts/1"), before, "a retry was applied");
        let balance: u64 = before.1["{\"balance\":".len()..before.1.len() - 1]
            .parse()
            .unwrap();
        let applied = 1_000_000 - balance;
        assert!((acked..=sent).contains(&applied));
        println!("round {round}: {acked} answered, {applied} applied, {sent} sent");
        server.kill();
    }
}

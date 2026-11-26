//! A small HTTP/1.1 server for short JSON exchanges.
//!
//! One thread accepts and deals connections out in turn to the workers, each
//! of which runs its own event loop. A worker does not wait for answers: a
//! service either answers at once or sends its answer to the worker's
//! [`Mailbox`] later. It can be held up handing work over, when the database
//! has a full batch waiting for the disk.
//!
//! A connection has one request in progress at a time. Pipelined requests wait
//! in its buffer (and then in the kernel's), so replies cannot get out of order
//! and a client cannot queue up more work than it can read answers to.
//!
//! Chunked request bodies are refused rather than supported, and so is
//! anything else that two parsers could read differently.

use std::io::{self, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener};
use std::ops::ControlFlow;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use mio::net::TcpStream;
use mio::{Events, Interest, Poll, Token, Waker};

use somedb::{Outcome, Sink};

pub const MAX_HEAD: usize = 8 * 1024;
pub const MAX_BODY: usize = 16 * 1024;
const MAX_HEADERS: usize = 64;
/// Replies that may pile up unsent before pipelined requests have to wait.
const MAX_OUTPUT: usize = 64 * 1024;
const READ_SIZE: usize = 16 * 1024;
/// Events handled before what they asked for is submitted.
const SUBMIT_EVERY: usize = 64;
/// Reads from one connection before the others get a turn.
const TURN: usize = 8;
/// What a closing connection may still send before it is cut off.
const MAX_DRAIN: usize = 256 * 1024;

/// From a request's first byte to its last.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
/// Between requests.
const IDLE_TIMEOUT: Duration = Duration::from_secs(75);
/// For a client that stops reading its replies.
const SEND_TIMEOUT: Duration = Duration::from_secs(30);
/// For a client to notice that we are closing.
const LINGER: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, Copy)]
pub struct Config {
    pub workers: usize,
    /// Connections beyond this are closed as they arrive.
    pub max_connections: usize,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            workers: thread::available_parallelism().map_or(1, |n| n.get()),
            max_connections: 10_000,
        }
    }
}

pub struct Request<'a> {
    /// `HEAD` arrives as `GET`.
    pub method: &'a str,
    /// Without the query string.
    pub path: &'a str,
    pub body: &'a [u8],
    headers: &'a [httparse::Header<'a>],
}

impl Request<'_> {
    /// The value of a header that must not be repeated.
    pub fn header(&self, name: &str) -> Result<Option<&[u8]>, Repeated> {
        single(self.headers, name)
    }
}

#[derive(Debug)]
pub struct Repeated;

fn single<'a>(headers: &[httparse::Header<'a>], name: &str) -> Result<Option<&'a [u8]>, Repeated> {
    let mut values = headers
        .iter()
        .filter(|h| h.name.eq_ignore_ascii_case(name))
        .map(|h| h.value);
    let first = values.next();
    match values.next() {
        Some(_) => Err(Repeated),
        None => Ok(first),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Response {
    pub status: u16,
    /// JSON.
    pub body: Vec<u8>,
    /// The `Allow` header, for status 405.
    pub allow: Option<&'static str>,
}

impl Response {
    pub fn new(status: u16, body: impl Into<Vec<u8>>) -> Response {
        Response {
            status,
            body: body.into(),
            allow: None,
        }
    }

    pub fn error(status: u16, code: &str) -> Response {
        Response::new(status, format!("{{\"error\":\"{code}\"}}"))
    }
}

pub trait Service: Send + Sync + 'static {
    /// An answer that comes later.
    type Late: Send + 'static;

    /// What a worker has gathered since it last called [`Service::submit`].
    type Gathered: Default + Send + 'static;

    /// Answers at once, or returns `None` and makes sure that exactly one
    /// answer is sent to `later`, after the next `submit` at the latest.
    fn call(
        &self,
        request: &Request<'_>,
        later: Later<'_, Self::Late>,
        gathered: &mut Self::Gathered,
    ) -> Option<Response>;

    /// Called after every few requests.
    fn submit(&self, gathered: &mut Self::Gathered);

    /// Turns a late answer into a response, back on the worker's thread.
    fn finish(&self, late: Self::Late) -> Response;
}

/// Where the answer to one request goes.
pub struct Later<'a, T> {
    mailbox: &'a Arc<Mailbox<T>>,
    pub token: u64,
}

impl<T> Later<'_, T> {
    pub fn mailbox(&self) -> Arc<Mailbox<T>> {
        self.mailbox.clone()
    }
}

/// What other threads want a worker to know.
pub struct Mailbox<T> {
    late: Mutex<Vec<(u64, T)>>,
    streams: Mutex<Vec<TcpStream>>,
    stop: AtomicBool,
    /// A wake-up is on its way, so no other is needed.
    signalled: AtomicBool,
    waker: Waker,
}

impl<T> Mailbox<T> {
    /// Adds an answer. The worker sees it once someone calls [`Self::wake`].
    pub fn send(&self, token: u64, late: T) {
        self.late.lock().expect("mailbox").push((token, late));
    }

    pub fn wake(&self) {
        if !self.signalled.swap(true, Ordering::SeqCst) {
            // Fails only when the worker is gone.
            let _ = self.waker.wake();
        }
    }
}

impl<R: Send> Sink<R> for Mailbox<Outcome<R>> {
    fn send(&self, tag: u64, outcome: Outcome<R>) {
        Mailbox::send(self, tag, outcome);
    }

    fn wake(&self) {
        Mailbox::wake(self);
    }
}

/// A running server. Dropping it closes every connection; requests already
/// handed to the service still happen, but their replies are lost.
pub struct Server {
    address: SocketAddr,
    stop: Arc<AtomicBool>,
    stop_workers: Vec<Box<dyn Fn() + Send + Sync>>,
    threads: Vec<JoinHandle<()>>,
}

impl Server {
    pub fn start<S: Service>(
        listener: TcpListener,
        service: Arc<S>,
        config: Config,
    ) -> io::Result<Server> {
        listener.set_nonblocking(false)?;
        let mut server = Server {
            address: listener.local_addr()?,
            stop: Arc::new(AtomicBool::new(false)),
            stop_workers: Vec::new(),
            threads: Vec::new(),
        };
        let open = Arc::new(AtomicUsize::new(0));
        let mut mailboxes = Vec::new();
        for n in 0..config.workers.max(1) {
            let poll = Poll::new()?;
            let mailbox = Arc::new(Mailbox {
                late: Mutex::new(Vec::new()),
                streams: Mutex::new(Vec::new()),
                stop: AtomicBool::new(false),
                signalled: AtomicBool::new(false),
                waker: Waker::new(poll.registry(), WAKE)?,
            });
            mailboxes.push(mailbox.clone());
            server.stop_workers.push({
                let mailbox = mailbox.clone();
                Box::new(move || {
                    mailbox.stop.store(true, Ordering::SeqCst);
                    mailbox.wake();
                })
            });
            let worker = Worker {
                poll,
                mailbox,
                service: service.clone(),
                open: open.clone(),
                connections: Vec::new(),
                free: Vec::new(),
                next_request: 0,
                again: Vec::new(),
                gathered: S::Gathered::default(),
                scratch: vec![0; READ_SIZE],
                now: Instant::now(),
                date: Date::default(),
            };
            server.threads.push(
                thread::Builder::new()
                    .name(format!("somedb-http-{n}"))
                    .spawn(move || worker.run())?,
            );
        }
        let stop = server.stop.clone();
        server.threads.push(
            thread::Builder::new()
                .name("somedb-accept".into())
                .spawn(move || accept_loop(listener, mailboxes, open, stop, config))?,
        );
        Ok(server)
    }

    pub fn address(&self) -> SocketAddr {
        self.address
    }

    /// Waits for the server to stop, which it never does by itself.
    pub fn join(mut self) {
        for thread in self.threads.drain(..) {
            let _ = thread.join();
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        for stop in &self.stop_workers {
            stop();
        }
        // Gets the acceptor out of `accept`.
        let _ = std::net::TcpStream::connect_timeout(&self.address, Duration::from_secs(1));
        for thread in self.threads.drain(..) {
            let _ = thread.join();
        }
    }
}

fn accept_loop<T>(
    listener: TcpListener,
    mailboxes: Vec<Arc<Mailbox<T>>>,
    open: Arc<AtomicUsize>,
    stop: Arc<AtomicBool>,
    config: Config,
) {
    let mut turn = 0;
    loop {
        let accepted = listener.accept();
        if stop.load(Ordering::SeqCst) {
            return;
        }
        let Ok((stream, _)) = accepted else {
            // Out of file descriptors, most likely.
            thread::sleep(Duration::from_millis(10));
            continue;
        };
        if open.load(Ordering::Relaxed) >= config.max_connections
            || stream.set_nonblocking(true).is_err()
            || stream.set_nodelay(true).is_err()
        {
            continue;
        }
        open.fetch_add(1, Ordering::Relaxed);
        let mailbox = &mailboxes[turn % mailboxes.len()];
        turn += 1;
        mailbox
            .streams
            .lock()
            .expect("mailbox")
            .push(TcpStream::from_std(stream));
        mailbox.wake();
    }
}

const WAKE: Token = Token(usize::MAX);
/// Bits of a token that number the request. The rest is the connection's slot.
const REQUEST_BITS: u32 = 40;

struct Worker<S: Service> {
    poll: Poll,
    mailbox: Arc<Mailbox<S::Late>>,
    service: Arc<S>,
    /// Connections in all workers.
    open: Arc<AtomicUsize>,
    connections: Vec<Option<Connection>>,
    free: Vec<usize>,
    next_request: u64,
    /// Connections that have had their turn but are not finished.
    again: Vec<usize>,
    gathered: S::Gathered,
    scratch: Vec<u8>,
    now: Instant,
    date: Date,
}

/// What a connection's timeout is counted from, and how long it is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Idle,
    Receiving,
    Waiting,
    Sending,
    Closing,
}

struct Connection {
    stream: TcpStream,
    input: Vec<u8>,
    /// How much of `input` has been dealt with.
    used: usize,
    output: Vec<u8>,
    sent: usize,
    /// The request the service is working on.
    waiting: Option<Pending>,
    /// There may be something to read.
    readable: bool,
    /// The client may have finished sending.
    hangup: bool,
    /// The client has finished sending.
    eof: bool,
    /// Close once the output is sent.
    last: bool,
    /// Our side is shut down; what still arrives is thrown away.
    draining: bool,
    drained: usize,
    phase: Phase,
    since: Instant,
}

#[derive(Clone, Copy)]
struct Pending {
    token: u64,
    head_only: bool,
    keep_alive: bool,
}

/// Close the connection.
type Verdict = ControlFlow<()>;
const CLOSE: Verdict = ControlFlow::Break(());
const KEEP: Verdict = ControlFlow::Continue(());

impl<S: Service> Worker<S> {
    fn run(mut self) {
        let mut events = Events::with_capacity(1024);
        let mut swept = Instant::now();
        loop {
            let wait = if self.again.is_empty() { 1 } else { 0 };
            match self.poll.poll(&mut events, Some(Duration::from_secs(wait))) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => panic!("epoll: {e}"),
            }
            self.now = Instant::now();
            for slot in std::mem::take(&mut self.again) {
                self.drive(slot);
            }
            let mut woken = false;
            for (n, event) in events.iter().enumerate() {
                if n % SUBMIT_EVERY == SUBMIT_EVERY - 1 {
                    self.service.submit(&mut self.gathered);
                }
                if event.token() == WAKE {
                    woken = true;
                    continue;
                }
                let slot = event.token().0;
                if let Some(Some(c)) = self.connections.get_mut(slot) {
                    if event.is_readable() || event.is_read_closed() || event.is_error() {
                        c.readable = true;
                        c.hangup |= event.is_read_closed() || event.is_error();
                    }
                    self.drive(slot);
                }
            }
            self.service.submit(&mut self.gathered);
            if woken {
                // Cleared first: whatever is added from here on wakes us again.
                self.mailbox.signalled.store(false, Ordering::SeqCst);
                if self.mailbox.stop.load(Ordering::SeqCst) {
                    return;
                }
                let streams = std::mem::take(&mut *self.mailbox.streams.lock().expect("mailbox"));
                for stream in streams {
                    self.adopt(stream);
                }
                let late = std::mem::take(&mut *self.mailbox.late.lock().expect("mailbox"));
                for (token, late) in late {
                    self.deliver(token, late);
                }
                self.service.submit(&mut self.gathered);
            }
            if self.now - swept >= Duration::from_secs(1) {
                swept = self.now;
                self.sweep();
            }
        }
    }

    fn adopt(&mut self, mut stream: TcpStream) {
        let slot = self.free.pop().unwrap_or_else(|| {
            self.connections.push(None);
            self.connections.len() - 1
        });
        let interest = Interest::READABLE | Interest::WRITABLE;
        if self
            .poll
            .registry()
            .register(&mut stream, Token(slot), interest)
            .is_err()
        {
            self.free.push(slot);
            self.open.fetch_sub(1, Ordering::Relaxed);
            return;
        }
        self.connections[slot] = Some(Connection {
            stream,
            input: Vec::new(),
            used: 0,
            output: Vec::new(),
            sent: 0,
            waiting: None,
            readable: false,
            hangup: false,
            eof: false,
            last: false,
            draining: false,
            drained: 0,
            phase: Phase::Idle,
            since: self.now,
        });
    }

    fn deliver(&mut self, token: u64, late: S::Late) {
        let slot = (token >> REQUEST_BITS) as usize;
        // The connection may be gone, and its slot reused.
        let Some(Some(c)) = self.connections.get_mut(slot) else {
            return;
        };
        let Some(pending) = c.waiting.filter(|p| p.token == token) else {
            return;
        };
        c.waiting = None;
        let response = self.service.finish(late);
        let date = self.date.at(self.now);
        c.put(&response, pending.head_only, pending.keep_alive, date);
        self.drive(slot);
    }

    fn drive(&mut self, slot: usize) {
        if self.advance(slot) == CLOSE {
            self.close(slot);
        }
    }

    fn close(&mut self, slot: usize) {
        if let Some(mut c) = self.connections[slot].take() {
            let _ = self.poll.registry().deregister(&mut c.stream);
            self.free.push(slot);
            self.open.fetch_sub(1, Ordering::Relaxed);
        }
    }

    /// Does everything that can be done on a connection without waiting.
    fn advance(&mut self, slot: usize) -> Verdict {
        let Some(c) = self.connections[slot].as_mut() else {
            return KEEP;
        };
        let mut reads = 0;
        loop {
            if c.draining {
                return c.drain(&mut self.scratch);
            }
            // Answer everything already received.
            let mut more = false;
            while c.waiting.is_none() && !c.last {
                if c.output.len() - c.sent >= MAX_OUTPUT {
                    more = true;
                    break;
                }
                let date = self.date.at(self.now);
                match parse(&c.input[c.used..]) {
                    Parsed::Partial => break,
                    Parsed::Bad(status, code) => {
                        c.put(&Response::error(status, code), false, false, date);
                    }
                    Parsed::Request(head) => {
                        // Parsed again, so that the headers can borrow from
                        // the buffer without holding up the rest of `c`.
                        let mut headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
                        let mut raw = httparse::Request::new(&mut headers);
                        let bytes = &c.input[c.used..];
                        let _ = raw.parse(bytes);
                        let method = raw.method.unwrap_or_default();
                        let head_only = method == "HEAD";
                        let request = Request {
                            method: if head_only { "GET" } else { method },
                            path: path_of(raw.path.unwrap_or_default()),
                            body: &bytes[head.length..head.length + head.body],
                            headers: raw.headers,
                        };
                        self.next_request += 1;
                        let token = (slot as u64) << REQUEST_BITS
                            | self.next_request & ((1 << REQUEST_BITS) - 1);
                        let later = Later {
                            mailbox: &self.mailbox,
                            token,
                        };
                        let answer = self.service.call(&request, later, &mut self.gathered);
                        c.used += head.length + head.body;
                        match answer {
                            Some(r) => c.put(&r, head_only, head.keep_alive, date),
                            None => {
                                c.waiting = Some(Pending {
                                    token,
                                    head_only,
                                    keep_alive: head.keep_alive,
                                });
                            }
                        }
                    }
                }
            }
            c.tidy_input();

            match c.flush(self.now) {
                Ok(true) => {}
                Ok(false) => {
                    c.enter(Phase::Sending, self.now);
                    return KEEP;
                }
                Err(_) => return CLOSE,
            }
            if c.last {
                // Closing outright while the client is still sending could
                // destroy the reply before it is read.
                if c.stream.shutdown(Shutdown::Write).is_err() {
                    return CLOSE;
                }
                c.draining = true;
                c.readable = true;
                c.enter(Phase::Closing, self.now);
                continue;
            }
            if c.waiting.is_some() {
                c.enter(Phase::Waiting, self.now);
                return KEEP;
            }
            if more {
                continue;
            }
            if c.eof {
                return CLOSE;
            }
            if c.input.is_empty() {
                c.enter(Phase::Idle, self.now);
            }
            if !c.readable {
                return KEEP;
            }
            if reads == TURN {
                // Nothing more will announce what is already here.
                self.again.push(slot);
                return KEEP;
            }
            reads += 1;
            match c.stream.read(&mut self.scratch) {
                Ok(0) => c.eof = true,
                Ok(n) => {
                    // Not restarted by later bytes, so a client cannot hold a
                    // connection by trickling.
                    c.enter(Phase::Receiving, self.now);
                    c.input.extend_from_slice(&self.scratch[..n]);
                    // Less than was asked for means there is no more for now.
                    // News of more, or of the end, will be a new event.
                    if n < self.scratch.len() && !c.hangup {
                        c.readable = false;
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => c.readable = false,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(_) => return CLOSE,
            }
        }
    }

    fn sweep(&mut self) {
        for slot in 0..self.connections.len() {
            let Some(c) = &self.connections[slot] else {
                continue;
            };
            let limit = match c.phase {
                Phase::Idle => IDLE_TIMEOUT,
                Phase::Receiving => REQUEST_TIMEOUT,
                // The service always answers.
                Phase::Waiting => continue,
                Phase::Sending => SEND_TIMEOUT,
                Phase::Closing => LINGER,
            };
            if self.now.saturating_duration_since(c.since) > limit {
                self.close(slot);
            }
        }
    }
}

impl Connection {
    fn enter(&mut self, phase: Phase, now: Instant) {
        if self.phase != phase {
            self.phase = phase;
            self.since = now;
        }
    }

    fn put(&mut self, response: &Response, head_only: bool, keep_alive: bool, date: &[u8]) {
        let out = &mut self.output;
        // Writing to a Vec cannot fail.
        let _ = write!(out, "HTTP/1.1 {} ", response.status);
        out.extend_from_slice(reason(response.status).as_bytes());
        out.extend_from_slice(b"\r\nDate: ");
        out.extend_from_slice(date);
        out.extend_from_slice(b"\r\nContent-Type: application/json\r\nCache-Control: no-store\r\n");
        if let Some(allow) = response.allow {
            let _ = write!(out, "Allow: {allow}\r\n");
        }
        if !keep_alive {
            out.extend_from_slice(b"Connection: close\r\n");
        }
        let _ = write!(out, "Content-Length: {}\r\n\r\n", response.body.len());
        if !head_only {
            out.extend_from_slice(&response.body);
        }
        self.last |= !keep_alive;
        // A request left in the buffer gets its own time to arrive.
        self.phase = Phase::Idle;
    }

    fn tidy_input(&mut self) {
        if self.used > 0 {
            self.input.drain(..self.used);
            self.used = 0;
        }
    }

    /// True once everything is sent.
    fn flush(&mut self, now: Instant) -> io::Result<bool> {
        while self.sent < self.output.len() {
            match self.stream.write(&self.output[self.sent..]) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(n) => {
                    self.sent += n;
                    self.since = now;
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(false),
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        self.output.clear();
        self.sent = 0;
        Ok(true)
    }

    /// Throws away what arrives until the client closes or time runs out.
    fn drain(&mut self, scratch: &mut [u8]) -> Verdict {
        if !self.readable {
            return KEEP;
        }
        loop {
            match self.stream.read(scratch) {
                Ok(0) => return CLOSE,
                Ok(_) if self.drained > MAX_DRAIN => return CLOSE,
                Ok(n) => self.drained += n,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    self.readable = false;
                    return KEEP;
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(_) => return CLOSE,
            }
        }
    }
}

enum Parsed {
    Partial,
    Bad(u16, &'static str),
    Request(Head),
}

struct Head {
    length: usize,
    body: usize,
    keep_alive: bool,
}

fn parse(input: &[u8]) -> Parsed {
    use Parsed::{Bad, Partial};
    if input.is_empty() {
        return Partial;
    }
    let mut headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
    let mut request = httparse::Request::new(&mut headers);
    let length = match request.parse(input) {
        Ok(httparse::Status::Complete(n)) => n,
        Ok(httparse::Status::Partial) if input.len() > MAX_HEAD => {
            return Bad(431, "headers_too_large");
        }
        Ok(httparse::Status::Partial) => return Partial,
        Err(httparse::Error::TooManyHeaders) => return Bad(431, "too_many_headers"),
        Err(httparse::Error::Version) => return Bad(505, "http_version"),
        Err(_) => return Bad(400, "bad_request"),
    };
    if length > MAX_HEAD {
        return Bad(431, "headers_too_large");
    }
    let headers = &*request.headers;
    let version_1_1 = request.version == Some(1);
    match single(headers, "host") {
        Ok(Some(_)) => {}
        Ok(None) if !version_1_1 => {}
        _ => return Bad(400, "host_header"),
    }
    if !request.path.unwrap_or_default().starts_with('/')
        && !request.path.unwrap_or_default().starts_with("http://")
    {
        return Bad(400, "bad_target");
    }
    let chunked = headers
        .iter()
        .any(|h| h.name.eq_ignore_ascii_case("transfer-encoding"));
    let body = match single(headers, "content-length") {
        Ok(Some(_)) if chunked => return Bad(400, "bad_framing"),
        Ok(Some(value)) => match digits(value) {
            Some(n) if n <= MAX_BODY as u64 => n as usize,
            Some(_) => return Bad(413, "body_too_large"),
            None => return Bad(400, "bad_content_length"),
        },
        Ok(None) if chunked => return Bad(411, "length_required"),
        Ok(None) => 0,
        Err(Repeated) => return Bad(400, "bad_content_length"),
    };
    if headers
        .iter()
        .any(|h| h.name.eq_ignore_ascii_case("expect"))
    {
        return Bad(417, "expectation_failed");
    }
    if input.len() < length + body {
        return Partial;
    }
    let close = headers
        .iter()
        .filter(|h| h.name.eq_ignore_ascii_case("connection"))
        .flat_map(|h| h.value.split(|&b| b == b','))
        .any(|word| word.trim_ascii().eq_ignore_ascii_case(b"close"));
    Parsed::Request(Head {
        length,
        body,
        keep_alive: version_1_1 && !close,
    })
}

/// A number made of digits and nothing else.
pub fn digits(text: &[u8]) -> Option<u64> {
    if text.is_empty() || !text.iter().all(u8::is_ascii_digit) {
        return None;
    }
    std::str::from_utf8(text).ok()?.parse().ok()
}

fn path_of(target: &str) -> &str {
    let path = match target.strip_prefix("http://") {
        Some(rest) => rest.find('/').map_or("/", |at| &rest[at..]),
        None => target,
    };
    path.split('?').next().unwrap_or_default()
}

fn reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        400 => "Bad Request",
        404 => "Not Found",
        405 => "Method Not Allowed",
        409 => "Conflict",
        411 => "Length Required",
        413 => "Content Too Large",
        417 => "Expectation Failed",
        422 => "Unprocessable Content",
        431 => "Request Header Fields Too Large",
        503 => "Service Unavailable",
        505 => "HTTP Version Not Supported",
        _ => "Unknown",
    }
}

/// The `Date` header, worked out once a second.
#[derive(Default)]
struct Date {
    made: Option<Instant>,
    text: Vec<u8>,
}

impl Date {
    fn at(&mut self, now: Instant) -> &[u8] {
        let stale = |made: Instant| now.saturating_duration_since(made).as_millis() >= 500;
        if self.made.is_none_or(stale) {
            self.made = Some(now);
            let seconds = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |d| d.as_secs());
            self.text = http_date(seconds).into_bytes();
        }
        &self.text
    }
}

fn http_date(seconds: u64) -> String {
    const DAYS: [&str; 7] = ["Thu", "Fri", "Sat", "Sun", "Mon", "Tue", "Wed"];
    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let days = seconds / 86_400;
    let time = seconds % 86_400;
    // Years counted from March, so that the leap day comes last.
    let z = days + 719_468;
    let era = z / 146_097;
    let doe = z % 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + u64::from(month <= 2);
    format!(
        "{}, {day:02} {} {year} {:02}:{:02}:{:02} GMT",
        DAYS[(days % 7) as usize],
        MONTHS[month as usize - 1],
        time / 3600,
        time / 60 % 60,
        time % 60
    )
}

#[cfg(test)]
mod tests {
    use super::http_date;

    #[test]
    fn dates() {
        assert_eq!(http_date(0), "Thu, 01 Jan 1970 00:00:00 GMT");
        assert_eq!(http_date(784_111_777), "Sun, 06 Nov 1994 08:49:37 GMT");
        assert_eq!(http_date(951_782_400), "Tue, 29 Feb 2000 00:00:00 GMT");
        assert_eq!(http_date(1_795_651_199), "Wed, 25 Nov 2026 23:59:59 GMT");
    }
}

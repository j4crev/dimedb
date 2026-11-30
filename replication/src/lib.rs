//! Asynchronous log shipping and warm standby replication for dimeDB.
//!
//! Because dimeDB's log records committed row writes (results, not commands),
//! a standby replica never runs [`Program::check`]: it persists shipped log
//! batches to its own directory, applies decoded row writes directly to its
//! in-memory state, serves reads, and can be promoted into a live writable
//! [`Engine`] with [`Standby::promote`].
//!
//! This crate lives outside the core `dimedb` crate so that embedding `dimedb`
//! locally pulls in zero networking or replication-server code.

use std::io::{self, Read, Write as _};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Condvar, Mutex, PoisonError, RwLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use dimedb::core::{Faults, Publisher};
use dimedb::disk::FileDir;
use dimedb::engine::{Engine, Options};
use dimedb::log::{self, OpenError};
use dimedb::program::Program;
use dimedb::store::{self, Store};
use dimedb::wire::{Reader, put_u32, put_u64};

pub use dimedb::{BatchReceiver, LogShipper, ShipBatch};

const SHIP_MAGIC: u32 = u32::from_le_bytes(*b"dshp");
const AUTH_MAGIC: [u8; 4] = *b"daut";
const MAX_AUTH_TOKEN_LEN: usize = 1024;
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(1);
const IDLE_READ_TIMEOUT: Duration = Duration::from_secs(10);

/// Constant-time byte slice equality for authentication tokens.
fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Reads exactly `buf.len()` bytes while retrying `WouldBlock`/`TimedOut` so a
/// short read timeout used for shutdown polling never corrupts frame boundaries.
/// Returns `Ok(false)` on clean EOF before any byte is read, or when `stop` is
/// set before a frame starts.
fn read_exact_interruptible(
    r: &mut impl io::Read,
    buf: &mut [u8],
    stop: &AtomicBool,
    allow_eof_at_start: bool,
    deadline: Option<Instant>,
) -> io::Result<bool> {
    let mut filled = 0;
    while filled < buf.len() {
        if stop.load(Ordering::Acquire) {
            return Ok(false);
        }
        if let Some(dl) = deadline
            && Instant::now() >= dl
        {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "replication stream timed out",
            ));
        }
        match r.read(&mut buf[filled..]) {
            Ok(0) => {
                if filled == 0 && allow_eof_at_start {
                    return Ok(false);
                }
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "unexpected EOF mid-replication-frame",
                ));
            }
            Ok(n) => filled += n,
            Err(e)
                if e.kind() == io::ErrorKind::WouldBlock
                    || e.kind() == io::ErrorKind::TimedOut
                    || e.kind() == io::ErrorKind::Interrupted =>
            {
                continue;
            }
            Err(e) => return Err(e),
        }
    }
    Ok(true)
}

/// Writes a length-prefixed, CRC32C-checked replication frame for `batch` to `w`.
pub fn write_batch(batch: &ShipBatch, w: &mut impl io::Write) -> io::Result<()> {
    let mut body = Vec::with_capacity(20 + batch.payload.len());
    put_u64(&mut body, batch.first_seq);
    put_u32(&mut body, batch.count);
    put_u64(&mut body, batch.time_ms);
    body.extend_from_slice(&batch.payload);
    let crc = crc32c::crc32c(&body);

    let mut head = Vec::with_capacity(12);
    put_u32(&mut head, SHIP_MAGIC);
    put_u32(&mut head, body.len() as u32);
    put_u32(&mut head, crc);
    w.write_all(&head)?;
    w.write_all(&body)?;
    w.flush()
}

/// Reads one replication frame from `r`. Returns `Ok(None)` on clean EOF.
pub fn read_batch(r: &mut impl io::Read) -> io::Result<Option<ShipBatch>> {
    let never_stop = AtomicBool::new(false);
    read_batch_interruptible(r, &never_stop, None)
}

/// Reads one frame from `r`, tolerating short socket poll timeouts without
/// losing frame alignment, enforcing an overall progress `deadline`, and
/// stopping cleanly when `stop` is set.
fn read_batch_interruptible(
    r: &mut impl io::Read,
    stop: &AtomicBool,
    deadline: Option<Instant>,
) -> io::Result<Option<ShipBatch>> {
    let mut head = [0u8; 12];
    if !read_exact_interruptible(r, &mut head, stop, true, deadline)? {
        return Ok(None);
    }
    let mut hr = Reader::new(&head);
    let magic = hr.u32().unwrap();
    let len = hr.u32().unwrap() as usize;
    let crc = hr.u32().unwrap();
    if magic != SHIP_MAGIC || !(20..=log::MAX_BATCH + 64).contains(&len) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid replication frame header",
        ));
    }
    let mut body = vec![0u8; len];
    if !read_exact_interruptible(r, &mut body, stop, false, deadline)? {
        return Ok(None);
    }
    if crc32c::crc32c(&body) != crc {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "replication frame checksum mismatch",
        ));
    }
    let mut br = Reader::new(&body);
    let first_seq = br.u64().unwrap();
    let count = br.u32().unwrap();
    let time_ms = br.u64().unwrap();
    let payload = body[20..].to_vec();
    Ok(Some(ShipBatch {
        first_seq,
        count,
        time_ms,
        payload,
    }))
}

/// Configuration for [`ReplicationServer`].
#[derive(Debug, Clone)]
pub struct ReplicationConfig {
    /// Maximum simultaneous TCP standby connections. Default: 16.
    pub max_connections: usize,
    /// Timeout for the initial handshake from a standby. Default: 5s.
    pub handshake_timeout: Duration,
    /// Write timeout when streaming batches to a standby. Default: 10s.
    pub write_timeout: Duration,
    /// Optional shared authentication token required from standbys.
    /// Mandatory when binding to a non-loopback address.
    pub auth_token: Option<String>,
}

impl Default for ReplicationConfig {
    fn default() -> Self {
        ReplicationConfig {
            max_connections: 16,
            handshake_timeout: Duration::from_secs(5),
            write_timeout: Duration::from_secs(10),
            auth_token: None,
        }
    }
}

/// A TCP log-shipping server attached to a primary [`Engine`].
///
/// Protocol (per connected standby):
/// 1. If `auth_token` is configured, standby sends `b"daut"`, 2-byte LE token
///    length, and token bytes.
/// 2. Standby sends its current `applied_seq: u64` (8 bytes LE).
/// 3. Server backfills any committed batches from its logs with
///    `last_seq > applied_seq`, then streams live batches as they flush.
pub struct ReplicationServer {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl ReplicationServer {
    /// Starts a TCP log-shipping server for `engine` on `addr` (e.g.
    /// `"127.0.0.1:0"`) with default [`ReplicationConfig`]. Non-loopback
    /// addresses require [`ReplicationServer::bind_with`] with an `auth_token`.
    pub fn bind<P: Program>(engine: &Engine<P>, addr: &str) -> io::Result<Self> {
        Self::bind_with(engine, addr, ReplicationConfig::default())
    }

    /// Starts a TCP log-shipping server for `engine` on `addr` with the given
    /// [`ReplicationConfig`].
    pub fn bind_with<P: Program>(
        engine: &Engine<P>,
        addr: &str,
        config: ReplicationConfig,
    ) -> io::Result<Self> {
        Self::from_shipper(engine.log_shipper(), addr, config)
    }

    /// Starts a TCP log-shipping server from an existing [`LogShipper`] handle.
    pub fn from_shipper(
        shipper: LogShipper,
        addr: &str,
        config: ReplicationConfig,
    ) -> io::Result<Self> {
        start_tcp_server(addr, config, shipper)
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn stop(mut self) {
        self.stop_inner();
    }

    fn stop_inner(&mut self) {
        self.stop.store(true, Ordering::Release);
        // Poke the listener to wake accept().
        let wake_addr = match self.addr.ip() {
            IpAddr::V4(v4) if v4.is_unspecified() => {
                SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), self.addr.port())
            }
            IpAddr::V6(v6) if v6.is_unspecified() => {
                SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), self.addr.port())
            }
            _ => self.addr,
        };
        let _ = TcpStream::connect(wake_addr);
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

impl Drop for ReplicationServer {
    fn drop(&mut self) {
        self.stop_inner();
    }
}

struct ConnGuard(Arc<AtomicUsize>);

impl Drop for ConnGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

fn start_tcp_server(
    addr: &str,
    config: ReplicationConfig,
    shipper: LogShipper,
) -> io::Result<ReplicationServer> {
    let listener = TcpListener::bind(addr)?;
    let local_addr = listener.local_addr()?;
    if !local_addr.ip().is_loopback()
        && config.auth_token.as_deref().is_none_or(str::is_empty)
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "replication on a non-loopback address requires a non-empty auth_token",
        ));
    }
    if let Some(tok) = &config.auth_token
        && (tok.is_empty() || tok.len() > MAX_AUTH_TOKEN_LEN)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("replication auth_token must be 1..={MAX_AUTH_TOKEN_LEN} bytes"),
        ));
    }
    let max_conns = config.max_connections.max(1);
    let auth_token = config.auth_token.map(|s| Arc::<[u8]>::from(s.into_bytes()));
    let handshake_timeout = config.handshake_timeout;
    let write_timeout = config.write_timeout;

    let stop = Arc::new(AtomicBool::new(false));
    let stop_flag = stop.clone();
    let active_conns = Arc::new(AtomicUsize::new(0));
    let thread = thread::Builder::new()
        .name("dimedb-repl-srv".into())
        .spawn(move || {
            for incoming in listener.incoming() {
                if stop_flag.load(Ordering::Acquire) {
                    break;
                }
                let Ok(mut stream) = incoming else {
                    continue;
                };
                if stop_flag.load(Ordering::Acquire) {
                    break;
                }
                // Enforce connection cap before spawning a thread or registering a shipper.
                let prev = active_conns.fetch_add(1, Ordering::AcqRel);
                if prev >= max_conns {
                    active_conns.fetch_sub(1, Ordering::AcqRel);
                    drop(stream);
                    continue;
                }
                let guard = ConnGuard(active_conns.clone());
                let shipper = shipper.clone();
                let auth_token = auth_token.clone();
                let stop_client = stop_flag.clone();
                if thread::Builder::new()
                    .name("dimedb-repl-conn".into())
                    .spawn(move || {
                        let _guard = guard;
                        let _ = serve_client(
                            &mut stream,
                            &shipper,
                            auth_token.as_deref(),
                            handshake_timeout,
                            write_timeout,
                            &stop_client,
                        );
                    })
                    .is_err()
                {
                    // `guard` was moved into the closure only if spawn succeeded; on Err it's dropped.
                }
            }
        })?;
    Ok(ReplicationServer {
        addr: local_addr,
        stop,
        thread: Some(thread),
    })
}

fn serve_client(
    stream: &mut TcpStream,
    shipper: &LogShipper,
    expected_token: Option<&[u8]>,
    handshake_timeout: Duration,
    write_timeout: Duration,
    stop: &AtomicBool,
) -> io::Result<()> {
    stream.set_read_timeout(Some(handshake_timeout))?;
    stream.set_write_timeout(Some(write_timeout))?;

    if let Some(expected) = expected_token {
        let mut hdr = [0u8; 6];
        stream.read_exact(&mut hdr)?;
        if hdr[0..4] != AUTH_MAGIC {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "missing replication authentication header",
            ));
        }
        let tok_len = u16::from_le_bytes([hdr[4], hdr[5]]) as usize;
        if tok_len == 0 || tok_len > MAX_AUTH_TOKEN_LEN {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "invalid replication token length",
            ));
        }
        let mut tok = vec![0u8; tok_len];
        stream.read_exact(&mut tok)?;
        if !ct_eq(&tok, expected) {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "invalid replication auth token",
            ));
        }
    }

    let mut seq_buf = [0u8; 8];
    stream.read_exact(&mut seq_buf)?;
    let from_seq = u64::from_le_bytes(seq_buf);

    // Register live rx only after authentication succeeds, and before scanning
    // logs on disk so nothing committed in between can be missed.
    let rx = shipper.subscribe();

    let batches = shipper
        .backfill(from_seq)
        .map_err(|e| io::Error::other(e.to_string()))?;
    for batch in batches {
        if stop.load(Ordering::Acquire) {
            return Ok(());
        }
        write_batch(&batch, stream)?;
    }

    let heartbeat = ShipBatch {
        first_seq: 0,
        count: 0,
        time_ms: 0,
        payload: Vec::new(),
    };
    // Initial keepalive confirms successful auth + backfill even when idle.
    write_batch(&heartbeat, stream)?;
    let mut last_sent = Instant::now();

    loop {
        if stop.load(Ordering::Acquire) {
            return Ok(());
        }
        match rx.recv_timeout(Duration::from_millis(100)) {
            Ok(batch) => {
                if batch.count > 0 && batch.last_seq() > from_seq {
                    write_batch(&batch, stream)?;
                    last_sent = Instant::now();
                }
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {
                if last_sent.elapsed() >= HEARTBEAT_INTERVAL {
                    write_batch(&heartbeat, stream)?;
                    last_sent = Instant::now();
                }
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => return Ok(()),
        }
    }
}

struct StandbyHouseState {
    generation: u64,
    stored_ms: u64,
    shutdown: bool,
}

struct FollowingGuard(Arc<AtomicBool>);

impl Drop for FollowingGuard {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

fn set_err(slot: &Mutex<Option<String>>, err: Option<String>) {
    *slot.lock().unwrap_or_else(PoisonError::into_inner) = err;
}

fn sleep_interruptible(dur: Duration, stop: &AtomicBool) -> bool {
    let deadline = Instant::now() + dur;
    while Instant::now() < deadline {
        if stop.load(Ordering::Acquire) {
            return false;
        }
        let rem = deadline.saturating_duration_since(Instant::now());
        thread::sleep(rem.min(Duration::from_millis(25)));
    }
    !stop.load(Ordering::Acquire)
}

fn connect_and_handshake(
    addr: SocketAddr,
    auth_token: Option<&[u8]>,
    start_seq: u64,
) -> io::Result<TcpStream> {
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(5))?;
    if stream.local_addr().ok() == Some(addr) {
        return Err(io::Error::new(
            io::ErrorKind::AddrNotAvailable,
            "rejecting TCP loopback self-connect",
        ));
    }
    stream.set_read_timeout(Some(Duration::from_millis(200)))?;
    stream.set_write_timeout(Some(Duration::from_secs(5)))?;
    if let Some(bytes) = auth_token {
        stream.write_all(&AUTH_MAGIC)?;
        stream.write_all(&(bytes.len() as u16).to_le_bytes())?;
        stream.write_all(bytes)?;
    }
    stream.write_all(&start_seq.to_le_bytes())?;
    stream.flush()?;
    Ok(stream)
}

/// A warm standby replica that persists shipped log batches to its own
/// directory, runs background state slicing and log pruning, serves reads
/// without running [`Program::check`], and can be promoted to a writable
/// [`Engine<P>`].
pub struct Standby<P: Program> {
    dir_path: PathBuf,
    store: Arc<Mutex<Option<Store<FileDir>>>>,
    published: Arc<RwLock<Publisher<P>>>,
    applied_seq: Arc<AtomicU64>,
    stop: Arc<AtomicBool>,
    following: Arc<AtomicBool>,
    last_error: Arc<Mutex<Option<String>>>,
    house: Arc<(Mutex<StandbyHouseState>, Condvar)>,
    housekeeper: Option<JoinHandle<()>>,
    follower: Option<JoinHandle<Result<(), OpenError>>>,
}

impl<P: Program> Standby<P> {
    /// Opens (or creates) a standby database in `dir`.
    ///
    /// To bootstrap a standby from a running primary with existing history,
    /// first take an [`Engine::backup`] to `dir`, then open `Standby::open(dir, options)`.
    pub fn open(dir: &Path, options: Options) -> Result<Self, OpenError> {
        let file_dir = FileDir::open(dir)?;
        let store::ReplayStore { store, state, seq } = store::open_for_replay::<P, FileDir>(
            file_dir.clone(),
            options.log_size,
            options.limits.retry_window_ms,
        )?;
        let init_gen = store.generation();
        let init_stored_ms = store.stored_ms();
        let publisher = Publisher::from_state(state, seq);
        let published = Arc::new(RwLock::new(publisher));
        let last_error = Arc::new(Mutex::new(None));
        let house = Arc::new((
            Mutex::new(StandbyHouseState {
                generation: init_gen,
                stored_ms: init_stored_ms,
                shutdown: false,
            }),
            Condvar::new(),
        ));
        let housekeeper = {
            let house_pair = house.clone();
            let published_bg = published.clone();
            let err_slot = last_error.clone();
            thread::Builder::new()
                .name("dimedb-standby-house".into())
                .spawn(move || {
                    standby_house_loop::<P>(file_dir, published_bg, house_pair, err_slot, options);
                })?
        };
        Ok(Standby {
            dir_path: dir.to_path_buf(),
            store: Arc::new(Mutex::new(Some(store))),
            published,
            applied_seq: Arc::new(AtomicU64::new(seq)),
            stop: Arc::new(AtomicBool::new(false)),
            following: Arc::new(AtomicBool::new(false)),
            last_error,
            house,
            housekeeper: Some(housekeeper),
            follower: None,
        })
    }

    /// Reads the standby's replicated state.
    pub fn read<R>(&self, f: impl FnOnce(&P::State) -> R) -> R {
        let guard = self.published.read().expect("standby publish panicked");
        f(guard.state())
    }

    /// The last sequence number durably applied on this standby.
    pub fn applied_seq(&self) -> u64 {
        self.applied_seq.load(Ordering::Acquire)
    }

    /// True while a background follower thread (`follow_channel` or `follow_tcp`)
    /// is actively running. Returns `false` before following starts, after shutdown,
    /// or if an unrecoverable local storage/gap error stopped replication.
    pub fn is_following(&self) -> bool {
        self.following.load(Ordering::Acquire)
    }

    /// Most recent transient connection error or fatal replication error, if any.
    /// Cleared automatically when a TCP follower successfully receives frames again.
    pub fn last_error(&self) -> Option<String> {
        self.last_error
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Applies one shipped batch durably to the standby's log and updates its
    /// readable state without running [`Program::check`].
    ///
    /// Already-applied batches (`last_seq <= applied_seq`) are skipped cleanly.
    pub fn apply_batch(&self, batch: &ShipBatch) -> Result<u64, OpenError> {
        apply_batch_inner::<P>(
            &self.store,
            &self.published,
            &self.applied_seq,
            &self.house,
            batch,
        )
    }

    /// Spawns a background thread that follows an in-process [`BatchReceiver`].
    pub fn follow_channel(&mut self, rx: BatchReceiver) {
        self.stop_follower();
        self.stop.store(false, Ordering::Release);
        set_err(&self.last_error, None);
        self.following.store(true, Ordering::Release);
        let store = self.store.clone();
        let published = self.published.clone();
        let applied_seq = self.applied_seq.clone();
        let house = self.house.clone();
        let stop = self.stop.clone();
        let following = self.following.clone();
        let last_error = self.last_error.clone();
        self.follower = Some(
            thread::Builder::new()
                .name("dimedb-standby".into())
                .spawn(move || {
                    let _guard = FollowingGuard(following);
                    loop {
                        if stop.load(Ordering::Acquire) {
                            return Ok(());
                        }
                        match rx.recv_timeout(Duration::from_millis(50)) {
                            Ok(batch) => {
                                if let Err(e) = apply_batch_inner::<P>(
                                    &store,
                                    &published,
                                    &applied_seq,
                                    &house,
                                    &batch,
                                ) {
                                    set_err(&last_error, Some(e.to_string()));
                                    return Err(e);
                                }
                            }
                            Err(mpsc::RecvTimeoutError::Timeout) => continue,
                            Err(mpsc::RecvTimeoutError::Disconnected) => return Ok(()),
                        }
                    }
                })
                .expect("spawn standby follower"),
        );
    }

    /// Spawns a background thread that connects to a primary's
    /// [`ReplicationServer`] over TCP and applies batches as they arrive,
    /// automatically reconnecting across transient network drops or server restarts.
    pub fn follow_tcp(&mut self, addr: SocketAddr) -> io::Result<()> {
        self.follow_tcp_with_token(addr, None)
    }

    /// Spawns a background thread that connects to a primary's
    /// [`ReplicationServer`] over TCP, optionally authenticating with
    /// `auth_token`, and applies batches as they arrive, automatically
    /// reconnecting across transient disconnects.
    pub fn follow_tcp_with_token(
        &mut self,
        addr: SocketAddr,
        auth_token: Option<&str>,
    ) -> io::Result<()> {
        self.stop_follower();
        let token_bytes: Option<Arc<[u8]>> = match auth_token {
            Some(tok) => {
                let bytes = tok.as_bytes();
                if bytes.is_empty() || bytes.len() > MAX_AUTH_TOKEN_LEN {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("replication auth_token must be 1..={MAX_AUTH_TOKEN_LEN} bytes"),
                    ));
                }
                Some(Arc::from(bytes))
            }
            None => None,
        };
        let initial_stream =
            connect_and_handshake(addr, token_bytes.as_deref(), self.applied_seq())?;
        self.stop.store(false, Ordering::Release);
        set_err(&self.last_error, None);
        self.following.store(true, Ordering::Release);

        let store = self.store.clone();
        let published = self.published.clone();
        let applied_seq = self.applied_seq.clone();
        let house = self.house.clone();
        let stop = self.stop.clone();
        let following = self.following.clone();
        let last_error = self.last_error.clone();
        self.follower = Some(
            thread::Builder::new()
                .name("dimedb-standby-tcp".into())
                .spawn(move || {
                    let _guard = FollowingGuard(following);
                    let mut next_stream = Some(initial_stream);
                    let mut backoff = Duration::from_millis(50);
                    loop {
                        if stop.load(Ordering::Acquire) {
                            return Ok(());
                        }
                        let mut stream = match next_stream.take() {
                            Some(s) => s,
                            None => match connect_and_handshake(
                                addr,
                                token_bytes.as_deref(),
                                applied_seq.load(Ordering::Acquire),
                            ) {
                                Ok(s) => s,
                                Err(e) => {
                                    set_err(&last_error, Some(e.to_string()));
                                    if !sleep_interruptible(backoff, &stop) {
                                        return Ok(());
                                    }
                                    backoff = (backoff * 2).min(Duration::from_secs(1));
                                    continue;
                                }
                            },
                        };

                        loop {
                            if stop.load(Ordering::Acquire) {
                                return Ok(());
                            }
                            let deadline = Some(Instant::now() + IDLE_READ_TIMEOUT);
                            match read_batch_interruptible(&mut stream, &stop, deadline) {
                                Ok(Some(batch)) => {
                                    set_err(&last_error, None);
                                    backoff = Duration::from_millis(50);
                                    if let Err(e) = apply_batch_inner::<P>(
                                        &store,
                                        &published,
                                        &applied_seq,
                                        &house,
                                        &batch,
                                    ) {
                                        set_err(&last_error, Some(e.to_string()));
                                        return Err(e);
                                    }
                                }
                                Ok(None) => {
                                    if stop.load(Ordering::Acquire) {
                                        return Ok(());
                                    }
                                    set_err(
                                        &last_error,
                                        Some("replication connection closed by server".into()),
                                    );
                                    break;
                                }
                                Err(e) => {
                                    if stop.load(Ordering::Acquire) {
                                        return Ok(());
                                    }
                                    set_err(&last_error, Some(e.to_string()));
                                    break;
                                }
                            }
                        }

                        if !sleep_interruptible(backoff, &stop) {
                            return Ok(());
                        }
                        backoff = (backoff * 2).min(Duration::from_secs(1));
                    }
                })
                .expect("spawn tcp standby follower"),
        );
        Ok(())
    }

    /// Waits until the standby has applied at least `target_seq`, or returns
    /// `false` if `timeout` elapses first.
    pub fn wait_for_seq(&self, target_seq: u64, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        while self.applied_seq() < target_seq {
            if Instant::now() >= deadline {
                return false;
            }
            thread::sleep(Duration::from_millis(2));
        }
        true
    }

    fn stop_follower(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(handle) = self.follower.take() {
            let _ = handle.join();
        }
        self.following.store(false, Ordering::Release);
    }

    fn stop_housekeeper(&mut self) {
        let (lock, cv) = &*self.house;
        {
            let mut h = lock.lock().unwrap_or_else(PoisonError::into_inner);
            h.shutdown = true;
        }
        cv.notify_all();
        if let Some(handle) = self.housekeeper.take() {
            let _ = handle.join();
        }
    }

    /// Stops following and housekeeping, releases the directory lock, and
    /// promotes this standby into a live writable [`Engine<P>`] at its exact
    /// replicated state and sequence number.
    pub fn promote(mut self, options: Options) -> Result<Engine<P>, OpenError> {
        self.stop_follower();
        self.stop_housekeeper();
        // Release the standby's FileDir lock by dropping its Store before opening Engine.
        {
            let mut guard = self.store.lock().expect("standby store poisoned");
            guard.take();
        }
        Engine::open(&self.dir_path, options)
    }
}

impl<P: Program> Drop for Standby<P> {
    fn drop(&mut self) {
        self.stop_follower();
        self.stop_housekeeper();
    }
}

fn standby_house_loop<P: Program>(
    dir: FileDir,
    published: Arc<RwLock<Publisher<P>>>,
    house: Arc<(Mutex<StandbyHouseState>, Condvar)>,
    last_error: Arc<Mutex<Option<String>>>,
    options: Options,
) {
    let (lock, cv) = &*house;
    let mut handled: Option<u64> = None;
    let mut id_cache = store::IdFileCache::default();
    loop {
        let (generation, stored_ms) = {
            let mut h = lock.lock().unwrap_or_else(PoisonError::into_inner);
            while !h.shutdown && handled == Some(h.generation) {
                h = cv.wait(h).unwrap_or_else(PoisonError::into_inner);
            }
            if h.shutdown {
                return;
            }
            (h.generation, h.stored_ms)
        };
        handled = Some(generation);
        if let Err(e) = standby_chores::<P>(
            &dir,
            &published,
            &options,
            generation,
            stored_ms,
            &mut id_cache,
        ) {
            set_err(
                &last_error,
                Some(format!("standby housekeeper error: {e}")),
            );
            return;
        }
    }
}

fn standby_chores<P: Program>(
    dir: &FileDir,
    published: &RwLock<Publisher<P>>,
    options: &Options,
    generation: u64,
    stored_ms: u64,
    id_cache: &mut store::IdFileCache,
) -> Result<(), OpenError> {
    store::ensure_spare(dir, options.log_size)?;
    let slicer = store::Slicer::<P>::start(
        dir,
        generation,
        options.snapshots,
        false,
        Faults::default(),
    )?;
    if let Some(mut slicer) = slicer {
        loop {
            let guard = published.read().expect("standby publish panicked");
            let done = slicer.step(guard.state(), guard.seq());
            drop(guard);
            if done {
                break;
            }
        }
        let times = store::Times {
            now_ms: stored_ms,
            horizon: 0,
        };
        slicer.finish_with_cache(dir, &options.limits, times, Some(id_cache))?;
    }
    store::prune(dir, Faults::default(), &mut |_| {})
}

fn apply_batch_inner<P: Program>(
    store: &Mutex<Option<Store<FileDir>>>,
    published: &RwLock<Publisher<P>>,
    applied_seq: &AtomicU64,
    house: &(Mutex<StandbyHouseState>, Condvar),
    batch: &ShipBatch,
) -> Result<u64, OpenError> {
    if batch.count == 0 {
        return Ok(applied_seq.load(Ordering::Acquire));
    }
    let current = applied_seq.load(Ordering::Acquire);
    let last_seq = batch.last_seq();
    if last_seq <= current {
        return Ok(current);
    }
    if batch.first_seq != current + 1 {
        return Err(OpenError::Corrupt(format!(
            "replication gap: standby is at seq {current}, received batch starting at {}",
            batch.first_seq
        )));
    }

    // Decode all writes first so we never persist an unreadable batch.
    let mut r = Reader::new(&batch.payload);
    let mut changes = Vec::new();
    for expected_seq in (batch.first_seq..).take(batch.count as usize) {
        let entry = log::decode_entry::<P>(&mut r).ok_or_else(|| {
            OpenError::Corrupt(format!(
                "unreadable replicated entry at seq {expected_seq}"
            ))
        })?;
        if entry.seq != expected_seq {
            return Err(OpenError::Corrupt(format!(
                "replicated entry seq mismatch: expected {expected_seq}, got {}",
                entry.seq
            )));
        }
        changes.extend(entry.changes);
    }
    if !r.is_empty() {
        return Err(OpenError::Corrupt(
            "replicated batch has trailing bytes".into(),
        ));
    }

    let (gen_after, stored_ms_after, rotated) = {
        let mut guard = store.lock().expect("standby store poisoned");
        let Some(store) = guard.as_mut() else {
            return Err(OpenError::Io(io::Error::other("standby is closed")));
        };
        let before_gen = store.generation();
        store.append(batch.first_seq, batch.count, &batch.payload, batch.time_ms)?;
        (
            store.generation(),
            store.stored_ms(),
            store.generation() != before_gen,
        )
    };
    {
        let mut pub_guard = published.write().expect("standby publish panicked");
        pub_guard.publish(&changes, last_seq);
    }
    applied_seq.store(last_seq, Ordering::Release);
    if rotated {
        let (lock, cv) = house;
        if let Ok(mut h) = lock.lock() {
            h.generation = gen_after;
            h.stored_ms = stored_ms_after;
        }
        cv.notify_one();
    }
    Ok(last_seq)
}

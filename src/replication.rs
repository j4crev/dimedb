//! Log shipping and warm standby replication.
//!
//! Because dimeDB's log records committed row writes (results, not commands),
//! a standby replica never runs [`Program::check`]: it persists the shipped
//! log batches to its own directory, applies the decoded row writes directly
//! to its in-memory state, serves reads, and can be promoted into a live
//! writable [`Engine`] with [`Standby::promote`].

use std::io::{self, Read, Write as _};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::sync::{Arc, Mutex, RwLock};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use crate::core::{Faults, Publisher};
use crate::disk::{Dir, FileDir};
use crate::engine::{Engine, Options};
use crate::log::{self, OpenError};
use crate::program::Program;
use crate::store::{self, Store};
use crate::wire::{Reader, put_u32, put_u64};

/// One committed batch shipped from a primary to a standby.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShipBatch {
    pub first_seq: u64,
    pub count: u32,
    pub time_ms: u64,
    pub payload: Vec<u8>,
}

const SHIP_MAGIC: u32 = u32::from_le_bytes(*b"dshp");
const AUTH_MAGIC: [u8; 4] = *b"daut";
const MAX_AUTH_TOKEN_LEN: usize = 1024;
/// Bounded per-standby channel capacity; slow standbys are disconnected so they
/// cannot stall the primary or exhaust memory, and backfill on reconnect.
const SHIPPER_CHANNEL_CAP: usize = 256;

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
) -> io::Result<bool> {
    let mut filled = 0;
    while filled < buf.len() {
        if stop.load(Ordering::Acquire) {
            return Ok(false);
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

impl ShipBatch {
    pub fn last_seq(&self) -> u64 {
        if self.count == 0 {
            self.first_seq.saturating_sub(1)
        } else {
            self.first_seq + u64::from(self.count) - 1
        }
    }

    /// Writes a length-prefixed, CRC32C-checked frame to `w`.
    pub fn write_to(&self, w: &mut impl io::Write) -> io::Result<()> {
        let mut body = Vec::with_capacity(20 + self.payload.len());
        put_u64(&mut body, self.first_seq);
        put_u32(&mut body, self.count);
        put_u64(&mut body, self.time_ms);
        body.extend_from_slice(&self.payload);
        let crc = crc32c::crc32c(&body);

        let mut head = Vec::with_capacity(12);
        put_u32(&mut head, SHIP_MAGIC);
        put_u32(&mut head, body.len() as u32);
        put_u32(&mut head, crc);
        w.write_all(&head)?;
        w.write_all(&body)?;
        w.flush()
    }

    /// Reads one frame from `r`. Returns `Ok(None)` on clean EOF.
    pub fn read_from(r: &mut impl io::Read) -> io::Result<Option<Self>> {
        let never_stop = AtomicBool::new(false);
        Self::read_from_interruptible(r, &never_stop)
    }

    /// Reads one frame from `r`, tolerating `WouldBlock`/`TimedOut` without
    /// losing frame alignment and stopping cleanly when `stop` is set.
    fn read_from_interruptible(
        r: &mut impl io::Read,
        stop: &AtomicBool,
    ) -> io::Result<Option<Self>> {
        let mut head = [0u8; 12];
        if !read_exact_interruptible(r, &mut head, stop, true)? {
            return Ok(None);
        }
        let mut hr = Reader::new(&head);
        let magic = hr.u32().unwrap();
        let len = hr.u32().unwrap() as usize;
        let crc = hr.u32().unwrap();
        if magic != SHIP_MAGIC || len < 20 || len > log::MAX_BATCH + 64 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid replication frame header",
            ));
        }
        let mut body = vec![0u8; len];
        if !read_exact_interruptible(r, &mut body, stop, false)? {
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

/// Receives committed [`ShipBatch`]es from a primary engine over a bounded
/// in-process channel.
pub struct ReplicationReceiver {
    rx: Receiver<ShipBatch>,
}

impl ReplicationReceiver {
    pub(crate) fn channel() -> (SyncSender<ShipBatch>, Self) {
        let (tx, rx) = mpsc::sync_channel(SHIPPER_CHANNEL_CAP);
        (tx, ReplicationReceiver { rx })
    }

    pub fn recv(&self) -> Result<ShipBatch, mpsc::RecvError> {
        self.rx.recv()
    }

    pub fn try_recv(&self) -> Result<ShipBatch, mpsc::TryRecvError> {
        self.rx.try_recv()
    }

    pub fn recv_timeout(&self, timeout: Duration) -> Result<ShipBatch, mpsc::RecvTimeoutError> {
        self.rx.recv_timeout(timeout)
    }
}

/// A TCP log-shipping server attached to a primary [`Engine`].
///
/// Protocol (per connected standby):
/// 1. Standby sends its current `applied_seq: u64` (8 bytes LE).
/// 2. Server backfills any committed batches from its logs with
///    `last_seq > applied_seq`, then streams live batches as they flush.
pub struct ReplicationServer {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl ReplicationServer {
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

/// Starts a TCP log-shipping server serving `dir` and live batches from
/// `subscribe`.
pub(crate) fn start_tcp_server<D>(
    addr: &str,
    config: ReplicationConfig,
    dir: D,
    subscribe: Arc<dyn Fn() -> ReplicationReceiver + Send + Sync>,
) -> io::Result<ReplicationServer>
where
    D: Dir + Clone + Send + Sync + 'static,
{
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
                let dir = dir.clone();
                let subscribe = subscribe.clone();
                let auth_token = auth_token.clone();
                let stop_client = stop_flag.clone();
                if thread::Builder::new()
                    .name("dimedb-repl-conn".into())
                    .spawn(move || {
                        let _guard = guard;
                        let _ = serve_client(
                            &mut stream,
                            &dir,
                            &subscribe,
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

fn serve_client<D: Dir>(
    stream: &mut TcpStream,
    dir: &D,
    subscribe: &Arc<dyn Fn() -> ReplicationReceiver + Send + Sync>,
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
    let rx = subscribe();

    if let Ok(raw) = store::read_raw_database(dir) {
        for (_gen, _first, frames) in raw.logs {
            for frame in frames {
                if stop.load(Ordering::Acquire) {
                    return Ok(());
                }
                let batch = ShipBatch {
                    first_seq: frame.first_seq,
                    count: frame.count,
                    time_ms: frame.time_ms,
                    payload: frame.payload,
                };
                if batch.count > 0 && batch.last_seq() > from_seq {
                    batch.write_to(stream)?;
                }
            }
        }
    }

    loop {
        if stop.load(Ordering::Acquire) {
            return Ok(());
        }
        match rx.recv_timeout(Duration::from_millis(100)) {
            Ok(batch) => {
                if batch.count > 0 && batch.last_seq() > from_seq {
                    batch.write_to(stream)?;
                }
            }
            Err(mpsc::RecvTimeoutError::Timeout) => continue,
            Err(mpsc::RecvTimeoutError::Disconnected) => return Ok(()),
        }
    }
}

/// A warm standby replica that persists shipped log batches to its own
/// directory, serves reads without running [`Program::check`], and can be
/// promoted to a writable [`Engine<P>`].
pub struct Standby<P: Program> {
    dir_path: PathBuf,
    store: Arc<Mutex<Option<Store<FileDir>>>>,
    published: Arc<RwLock<Publisher<P>>>,
    applied_seq: Arc<AtomicU64>,
    stop: Arc<AtomicBool>,
    follower: Option<JoinHandle<Result<(), OpenError>>>,
}

impl<P: Program> Standby<P> {
    /// Opens (or creates) a standby database in `dir`.
    ///
    /// To bootstrap a standby from a running primary with existing history,
    /// first take a [`Engine::backup`] to `dir`, then open `Standby::open(dir, options)`.
    pub fn open(dir: &Path, options: Options) -> Result<Self, OpenError> {
        let file_dir = FileDir::open(dir)?;
        let store::Recovered { store, image } = store::open::<P, FileDir>(
            file_dir,
            options.log_size,
            options.limits.retry_window_ms,
            Faults::default(),
        )?;
        let seq = image.seq;
        let mut publisher = Publisher::from_state(image.state, seq);
        let _ = &mut publisher;
        Ok(Standby {
            dir_path: dir.to_path_buf(),
            store: Arc::new(Mutex::new(Some(store))),
            published: Arc::new(RwLock::new(publisher)),
            applied_seq: Arc::new(AtomicU64::new(seq)),
            stop: Arc::new(AtomicBool::new(false)),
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

    /// Applies one shipped batch durably to the standby's log and updates its
    /// readable state without running [`Program::check`].
    ///
    /// Already-applied batches (`last_seq <= applied_seq`) are skipped cleanly.
    pub fn apply_batch(&self, batch: &ShipBatch) -> Result<u64, OpenError> {
        apply_batch_inner::<P>(&self.store, &self.published, &self.applied_seq, batch)
    }

    /// Spawns a background thread that follows an in-process
    /// [`ReplicationReceiver`].
    pub fn follow_channel(&mut self, rx: ReplicationReceiver) {
        self.stop_follower();
        self.stop.store(false, Ordering::Release);
        let store = self.store.clone();
        let published = self.published.clone();
        let applied_seq = self.applied_seq.clone();
        let stop = self.stop.clone();
        self.follower = Some(
            thread::Builder::new()
                .name("dimedb-standby".into())
                .spawn(move || {
                    loop {
                        if stop.load(Ordering::Acquire) {
                            return Ok(());
                        }
                        match rx.recv_timeout(Duration::from_millis(50)) {
                            Ok(batch) => {
                                apply_batch_inner::<P>(&store, &published, &applied_seq, &batch)?;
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
    /// [`ReplicationServer`] over TCP and applies batches as they arrive.
    pub fn follow_tcp(&mut self, addr: SocketAddr) -> io::Result<()> {
        self.follow_tcp_with_token(addr, None)
    }

    /// Spawns a background thread that connects to a primary's
    /// [`ReplicationServer`] over TCP, optionally authenticating with
    /// `auth_token`, and applies batches as they arrive.
    pub fn follow_tcp_with_token(
        &mut self,
        addr: SocketAddr,
        auth_token: Option<&str>,
    ) -> io::Result<()> {
        self.stop_follower();
        self.stop.store(false, Ordering::Release);
        let mut stream = TcpStream::connect(addr)?;
        stream.set_read_timeout(Some(Duration::from_millis(200)))?;
        stream.set_write_timeout(Some(Duration::from_secs(5)))?;
        if let Some(tok) = auth_token {
            let bytes = tok.as_bytes();
            if bytes.is_empty() || bytes.len() > MAX_AUTH_TOKEN_LEN {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("replication auth_token must be 1..={MAX_AUTH_TOKEN_LEN} bytes"),
                ));
            }
            stream.write_all(&AUTH_MAGIC)?;
            stream.write_all(&(bytes.len() as u16).to_le_bytes())?;
            stream.write_all(bytes)?;
        }
        let start_seq = self.applied_seq();
        stream.write_all(&start_seq.to_le_bytes())?;
        stream.flush()?;

        let store = self.store.clone();
        let published = self.published.clone();
        let applied_seq = self.applied_seq.clone();
        let stop = self.stop.clone();
        self.follower = Some(
            thread::Builder::new()
                .name("dimedb-standby-tcp".into())
                .spawn(move || {
                    loop {
                        if stop.load(Ordering::Acquire) {
                            return Ok(());
                        }
                        match ShipBatch::read_from_interruptible(&mut stream, &stop) {
                            Ok(Some(batch)) => {
                                apply_batch_inner::<P>(&store, &published, &applied_seq, &batch)?;
                            }
                            Ok(None) => return Ok(()),
                            Err(e) => return Err(e.into()),
                        }
                    }
                })
                .expect("spawn tcp standby follower"),
        );
        Ok(())
    }

    /// Waits until the standby has applied at least `target_seq`, or returns
    /// `false` if `timeout` elapses first.
    pub fn wait_for_seq(&self, target_seq: u64, timeout: Duration) -> bool {
        let deadline = std::time::Instant::now() + timeout;
        while self.applied_seq() < target_seq {
            if std::time::Instant::now() >= deadline {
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
    }

    /// Stops following and promotes this standby into a live writable
    /// [`Engine<P>`] at its exact replicated state and sequence number.
    pub fn promote(mut self, options: Options) -> Result<Engine<P>, OpenError> {
        self.stop_follower();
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
    }
}

fn apply_batch_inner<P: Program>(
    store: &Mutex<Option<Store<FileDir>>>,
    published: &RwLock<Publisher<P>>,
    applied_seq: &AtomicU64,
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
    let mut expected_seq = batch.first_seq;
    for _ in 0..batch.count {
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
        expected_seq += 1;
    }
    if !r.is_empty() {
        return Err(OpenError::Corrupt(
            "replicated batch has trailing bytes".into(),
        ));
    }

    {
        let mut guard = store.lock().expect("standby store poisoned");
        let Some(store) = guard.as_mut() else {
            return Err(OpenError::Io(io::Error::other("standby is closed")));
        };
        store.append(batch.first_seq, batch.count, &batch.payload, batch.time_ms)?;
    }
    {
        let mut pub_guard = published.write().expect("standby publish panicked");
        pub_guard.publish(&changes, last_seq);
    }
    applied_seq.store(last_seq, Ordering::Release);
    Ok(last_seq)
}

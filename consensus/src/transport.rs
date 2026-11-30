//! Framed, CRC32C-checked TCP peer transport for `dimedb-consensus`.
//!
//! Security model matches `dimedb-replication`:
//! - Non-loopback binds require a non-empty pre-shared `auth_token` checked in
//!   constant time on every inbound connection.
//! - Connection count, frame size, and handshake/read/write timeouts are bounded.
//! - Outbound sends are non-blocking to the Raft loop (each peer has a dedicated
//!   sender thread with a bounded queue that reconnects automatically on failure).

use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use dimedb::wire::{Reader, put_u32};

use crate::raft::Message;
use crate::raft_log::NodeId;

const FRAME_MAGIC: u32 = u32::from_le_bytes(*b"dmrf");
const AUTH_MAGIC: [u8; 4] = *b"dmra";
const MAX_AUTH_TOKEN_LEN: usize = 1024;
/// Maximum single Raft RPC frame (256 MiB to accommodate InstallSnapshot).
const MAX_FRAME_BYTES: usize = 256 << 20;
const OUTBOUND_QUEUE_CAP: usize = 256;
/// Tight deadline for the initial `dmra` auth header + token (`<= 1030` bytes)
/// so unauthenticated Slowloris sockets release handshake slots quickly.
const MAX_HANDSHAKE_TIMEOUT: Duration = Duration::from_millis(500);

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

/// Configuration for the TCP peer transport.
#[derive(Debug, Clone)]
pub struct TransportConfig {
    pub listen_addr: String,
    pub peers: HashMap<NodeId, String>,
    pub auth_token: Option<String>,
    pub max_inbound_connections: usize,
    pub connect_timeout: Duration,
    pub io_timeout: Duration,
}

impl TransportConfig {
    pub fn new(listen_addr: impl Into<String>, peers: HashMap<NodeId, String>) -> Self {
        TransportConfig {
            listen_addr: listen_addr.into(),
            peers,
            auth_token: None,
            max_inbound_connections: 64,
            connect_timeout: Duration::from_secs(2),
            io_timeout: Duration::from_secs(5),
        }
    }
}

/// Live TCP peer transport.
pub struct TcpTransport {
    local_addr: SocketAddr,
    stop: Arc<AtomicBool>,
    listener_thread: Option<JoinHandle<()>>,
    senders: HashMap<NodeId, SyncSender<Message>>,
    sender_threads: Vec<JoinHandle<()>>,
    /// Peer connection addresses (kept for diagnostics).
    peer_addrs: Arc<Mutex<HashMap<NodeId, String>>>,
}

impl TcpTransport {
    /// Binds the TCP listener and spawns outbound sender threads for every peer.
    /// Delivers decoded inbound Raft [`Message`]s to `on_message`.
    pub fn start(
        cfg: TransportConfig,
        on_message: Arc<dyn Fn(Message) + Send + Sync>,
    ) -> io::Result<Self> {
        let listener = TcpListener::bind(&cfg.listen_addr)?;
        let local_addr = listener.local_addr()?;
        if !local_addr.ip().is_loopback()
            && cfg.auth_token.as_deref().is_none_or(str::is_empty)
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "consensus transport on a non-loopback address requires a non-empty auth_token",
            ));
        }
        if let Some(tok) = &cfg.auth_token
            && (tok.is_empty() || tok.len() > MAX_AUTH_TOKEN_LEN)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("consensus auth_token must be 1..={MAX_AUTH_TOKEN_LEN} bytes"),
            ));
        }

        let auth_token = cfg.auth_token.map(|s| Arc::<[u8]>::from(s.into_bytes()));
        let stop = Arc::new(AtomicBool::new(false));
        let active_conns = Arc::new(AtomicUsize::new(0));
        let active_handshakes = Arc::new(AtomicUsize::new(0));
        let max_conns = cfg.max_inbound_connections.max(1);
        // Cap concurrent unauthenticated handshakes so Slowloris connections can
        // never exhaust slots needed by authenticated Raft peers.
        let max_handshakes = if auth_token.is_some() {
            (max_conns / 2).max(1)
        } else {
            max_conns
        };
        let io_timeout = cfg.io_timeout;

        let listener_thread = {
            let stop = stop.clone();
            let auth_token = auth_token.clone();
            let on_message = on_message.clone();
            thread::Builder::new()
                .name("dimedb-raft-listen".into())
                .spawn(move || {
                    for incoming in listener.incoming() {
                        if stop.load(Ordering::Acquire) {
                            break;
                        }
                        let Ok(mut stream) = incoming else {
                            continue;
                        };
                        if stop.load(Ordering::Acquire) {
                            break;
                        }
                        let prev = active_conns.fetch_add(1, Ordering::AcqRel);
                        if prev >= max_conns {
                            active_conns.fetch_sub(1, Ordering::AcqRel);
                            drop(stream);
                            continue;
                        }
                        let mut counted_hs = true;
                        let prev_hs = active_handshakes.fetch_add(1, Ordering::AcqRel);
                        if prev_hs >= max_handshakes {
                            active_handshakes.fetch_sub(1, Ordering::AcqRel);
                            counted_hs = false;
                            // When unauthenticated handshake slots are saturated, still admit
                            // peers into the reserved authenticated half of `max_conns` if they
                            // have already sent the `dmra` auth preamble (whereas 0-byte Slowloris
                            // sockets are dropped within 5ms without spawning a thread).
                            let has_auth_magic = if auth_token.is_some() {
                                let _ = stream.set_read_timeout(Some(Duration::from_millis(5)));
                                let mut magic = [0u8; 4];
                                matches!(stream.peek(&mut magic), Ok(4) if magic == AUTH_MAGIC)
                            } else {
                                false
                            };
                            if !has_auth_magic {
                                active_conns.fetch_sub(1, Ordering::AcqRel);
                                drop(stream);
                                continue;
                            }
                        }
                        let active_conns = active_conns.clone();
                        let active_handshakes = active_handshakes.clone();
                        let auth_token = auth_token.clone();
                        let on_message = on_message.clone();
                        let stop = stop.clone();
                        if thread::Builder::new()
                            .name("dimedb-raft-in".into())
                            .spawn(move || {
                                let mut hs_guard =
                                    counted_hs.then(|| SlotGuard(active_handshakes));
                                let _conn_guard = SlotGuard(active_conns);
                                let _ = serve_inbound(
                                    &mut stream,
                                    auth_token.as_deref(),
                                    io_timeout,
                                    &stop,
                                    &mut hs_guard,
                                    &*on_message,
                                );
                            })
                            .is_err()
                        {
                            // Guards dropped locally if thread spawn fails.
                        }
                    }
                })?
        };

        let mut senders = HashMap::new();
        let mut sender_threads = Vec::new();
        for (&peer_id, addr) in &cfg.peers {
            let (tx, rx) = mpsc::sync_channel::<Message>(OUTBOUND_QUEUE_CAP);
            senders.insert(peer_id, tx);
            let addr = addr.clone();
            let auth_token = auth_token.clone();
            let stop = stop.clone();
            let connect_timeout = cfg.connect_timeout;
            let handle = thread::Builder::new()
                .name(format!("dimedb-raft-out-{peer_id}"))
                .spawn(move || {
                    outbound_loop(
                        &addr,
                        auth_token.as_deref(),
                        connect_timeout,
                        io_timeout,
                        &stop,
                        rx,
                    );
                })?;
            sender_threads.push(handle);
        }

        Ok(TcpTransport {
            local_addr,
            stop,
            listener_thread: Some(listener_thread),
            senders,
            sender_threads,
            peer_addrs: Arc::new(Mutex::new(cfg.peers)),
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub fn peer_addr(&self, peer: NodeId) -> Option<String> {
        self.peer_addrs.lock().ok()?.get(&peer).cloned()
    }

    pub(crate) fn clone_senders(&self) -> HashMap<NodeId, SyncSender<Message>> {
        self.senders.clone()
    }

    /// Best-effort non-blocking send to `peer`. Drops the message if the peer's
    /// outbound queue is full (Raft safely retries via heartbeats/timeouts).
    pub fn send(&self, peer: NodeId, msg: Message) {
        if let Some(tx) = self.senders.get(&peer) {
            let _ = tx.try_send(msg);
        }
    }

    pub fn stop(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.senders.clear();
        let wake = match self.local_addr.ip() {
            IpAddr::V4(v4) if v4.is_unspecified() => {
                SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), self.local_addr.port())
            }
            IpAddr::V6(v6) if v6.is_unspecified() => {
                SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), self.local_addr.port())
            }
            _ => self.local_addr,
        };
        let _ = TcpStream::connect_timeout(&wake, Duration::from_millis(100));
        if let Some(t) = self.listener_thread.take() {
            let _ = t.join();
        }
        for t in self.sender_threads.drain(..) {
            let _ = t.join();
        }
    }
}

impl Drop for TcpTransport {
    fn drop(&mut self) {
        self.stop();
    }
}

fn write_frame(stream: &mut TcpStream, msg: &Message) -> io::Result<()> {
    let mut body = Vec::new();
    msg.encode(&mut body);
    let crc = crc32c::crc32c(&body);
    let mut head = Vec::with_capacity(12);
    put_u32(&mut head, FRAME_MAGIC);
    put_u32(&mut head, body.len() as u32);
    put_u32(&mut head, crc);
    stream.write_all(&head)?;
    stream.write_all(&body)?;
    stream.flush()
}

struct SlotGuard(Arc<AtomicUsize>);

impl Drop for SlotGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

fn read_exact_interruptible(
    r: &mut TcpStream,
    buf: &mut [u8],
    stop: &AtomicBool,
    allow_eof_at_start: bool,
    progress_timeout: Option<Duration>,
) -> io::Result<bool> {
    let mut filled = 0;
    let mut last_progress = Instant::now();
    while filled < buf.len() {
        if stop.load(Ordering::Acquire) {
            return Ok(false);
        }
        // Enforce progress timeout whenever explicitly armed (e.g. auth handshake
        // or frame body) OR once a frame header has partially arrived.
        let armed = progress_timeout.filter(|_| !allow_eof_at_start || filled > 0);
        if let Some(limit) = armed
            && last_progress.elapsed() >= limit
        {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "consensus read timed out",
            ));
        }
        match r.read(&mut buf[filled..]) {
            Ok(0) => {
                if filled == 0 && allow_eof_at_start {
                    return Ok(false);
                }
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "unexpected EOF mid-raft-frame",
                ));
            }
            Ok(n) => {
                filled += n;
                last_progress = Instant::now();
            }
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

fn serve_inbound(
    stream: &mut TcpStream,
    expected_token: Option<&[u8]>,
    io_timeout: Duration,
    stop: &AtomicBool,
    handshake_guard: &mut Option<SlotGuard>,
    on_message: &(dyn Fn(Message) + Send + Sync),
) -> io::Result<()> {
    let _ = stream.set_nodelay(true);
    let poll_quantum = io_timeout.min(Duration::from_millis(200)).max(Duration::from_millis(10));
    stream.set_read_timeout(Some(poll_quantum))?;
    stream.set_write_timeout(Some(io_timeout))?;

    if let Some(expected) = expected_token {
        let hs_timeout = io_timeout.min(MAX_HANDSHAKE_TIMEOUT);
        let hs_deadline = Instant::now() + hs_timeout;
        let mut hdr = [0u8; 6];
        if !read_exact_interruptible(stream, &mut hdr, stop, false, Some(hs_timeout))? {
            return Ok(());
        }
        if hdr[0..4] != AUTH_MAGIC {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "missing consensus auth header",
            ));
        }
        let len = u16::from_le_bytes([hdr[4], hdr[5]]) as usize;
        if len == 0 || len > MAX_AUTH_TOKEN_LEN {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "invalid consensus auth token length",
            ));
        }
        let rem = hs_deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "consensus auth handshake timed out",
            ));
        }
        let mut tok = vec![0u8; len];
        if !read_exact_interruptible(stream, &mut tok, stop, false, Some(rem))? {
            return Ok(());
        }
        if !ct_eq(&tok, expected) {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "invalid consensus auth token",
            ));
        }
        // Release the unauthenticated handshake slot immediately once authenticated.
        *handshake_guard = None;
    }
    let mut head = [0u8; 12];
    let mut first_frame = true;
    loop {
        if stop.load(Ordering::Acquire) {
            return Ok(());
        }
        // Require the first frame to arrive within `io_timeout` too so idle 0-byte
        // sockets on loopback cannot hold connection slots indefinitely.
        if !read_exact_interruptible(stream, &mut head, stop, !first_frame, Some(io_timeout))? {
            return Ok(());
        }
        first_frame = false;
        *handshake_guard = None;
        let mut hr = Reader::new(&head);
        let magic = hr.u32().unwrap();
        let len = hr.u32().unwrap() as usize;
        let crc = hr.u32().unwrap();
        if magic != FRAME_MAGIC || len == 0 || len > MAX_FRAME_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid consensus frame header",
            ));
        }
        let mut body = vec![0u8; len];
        if !read_exact_interruptible(stream, &mut body, stop, false, Some(io_timeout))? {
            return Ok(());
        }
        if crc32c::crc32c(&body) != crc {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "consensus frame checksum mismatch",
            ));
        }
        let Some(msg) = Message::decode(&body) else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "unreadable consensus message",
            ));
        };
        on_message(msg);
    }
}

fn connect_peer(
    addr: &str,
    auth_token: Option<&[u8]>,
    connect_timeout: Duration,
    io_timeout: Duration,
) -> io::Result<TcpStream> {
    let sock_addr: SocketAddr = addr
        .parse()
        .or_else(|_| {
            use std::net::ToSocketAddrs;
            addr.to_socket_addrs()?
                .next()
                .ok_or_else(|| io::Error::new(io::ErrorKind::AddrNotAvailable, "no socket addr"))
        })?;
    let mut stream = TcpStream::connect_timeout(&sock_addr, connect_timeout)?;
    if stream.local_addr().ok() == Some(sock_addr) {
        return Err(io::Error::new(
            io::ErrorKind::AddrNotAvailable,
            "rejecting TCP loopback self-connect",
        ));
    }
    let _ = stream.set_nodelay(true);
    stream.set_write_timeout(Some(io_timeout))?;
    if let Some(tok) = auth_token {
        stream.write_all(&AUTH_MAGIC)?;
        stream.write_all(&(tok.len() as u16).to_le_bytes())?;
        stream.write_all(tok)?;
        stream.flush()?;
    }
    Ok(stream)
}

fn outbound_loop(
    addr: &str,
    auth_token: Option<&[u8]>,
    connect_timeout: Duration,
    io_timeout: Duration,
    stop: &AtomicBool,
    rx: Receiver<Message>,
) {
    let mut conn: Option<TcpStream> = None;
    loop {
        if stop.load(Ordering::Acquire) {
            return;
        }
        let msg = match rx.recv_timeout(Duration::from_millis(100)) {
            Ok(m) => m,
            Err(mpsc::RecvTimeoutError::Timeout) => continue,
            Err(mpsc::RecvTimeoutError::Disconnected) => return,
        };
        let was_cached = conn.is_some();
        if conn.is_none() {
            conn = connect_peer(addr, auth_token, connect_timeout, io_timeout).ok();
        }
        if let Some(stream) = conn.as_mut()
            && write_frame(stream, &msg).is_err()
        {
            conn = None;
            if was_cached {
                conn = connect_peer(addr, auth_token, connect_timeout, io_timeout).ok();
                if let Some(fresh) = conn.as_mut()
                    && write_frame(fresh, &msg).is_err()
                {
                    conn = None;
                }
            }
        }
    }
}

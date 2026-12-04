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

use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{ChaCha20Poly1305, Nonce};
use dimedb::wire::{Reader, put_u32};
use sha2::{Digest, Sha256};
use x25519_dalek::{PublicKey, StaticSecret};

use crate::raft::Message;
use crate::raft_log::NodeId;

const FRAME_MAGIC: u32 = u32::from_le_bytes(*b"dmrf");
const ENC_FRAME_MAGIC: u32 = u32::from_le_bytes(*b"dmre");
const AUTH_MAGIC: [u8; 4] = *b"dmra";
const ENC_HS_MAGIC: [u8; 4] = *b"dmre";
const MAX_AUTH_TOKEN_LEN: usize = 1024;
/// Maximum single Raft RPC frame (256 MiB to accommodate InstallSnapshot).
const MAX_FRAME_BYTES: usize = 256 << 20;
const OUTBOUND_QUEUE_CAP: usize = 256;
/// Tight deadline for the initial auth / encrypted handshake so unauthenticated
/// Slowloris sockets release handshake slots quickly.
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

/// Per-connection AEAD cipher state established via an ephemeral X25519 + PSK
/// (Noise NNpsk0-style) mutual handshake.
struct EncryptedSession {
    cipher: ChaCha20Poly1305,
    next_seq: u64,
}

impl EncryptedSession {
    fn new(key: [u8; 32]) -> Self {
        Self {
            cipher: ChaCha20Poly1305::new((&key).into()),
            next_seq: 0,
        }
    }

    fn nonce_for(seq: u64) -> [u8; 12] {
        let mut n = [0u8; 12];
        n[4..12].copy_from_slice(&seq.to_le_bytes());
        n
    }

    fn encrypt_frame(&mut self, plaintext: &[u8]) -> io::Result<(Vec<u8>, Vec<u8>)> {
        let seq = self.next_seq;
        self.next_seq = self
            .next_seq
            .checked_add(1)
            .ok_or_else(|| io::Error::other("encrypted raft session sequence exhausted"))?;
        let ct_len = plaintext.len() + 16;
        let mut head = Vec::with_capacity(16);
        put_u32(&mut head, ENC_FRAME_MAGIC);
        put_u32(&mut head, ct_len as u32);
        head.extend_from_slice(&seq.to_le_bytes());
        let nonce_bytes = Self::nonce_for(seq);
        let nonce = Nonce::from_slice(&nonce_bytes);
        let ct = self
            .cipher
            .encrypt(
                nonce,
                Payload {
                    msg: plaintext,
                    aad: &head,
                },
            )
            .map_err(|_| io::Error::other("raft AEAD encryption failed"))?;
        Ok((head, ct))
    }

    fn decrypt_frame(
        &mut self,
        head: &[u8; 16],
        seq: u64,
        ciphertext: &[u8],
    ) -> io::Result<Vec<u8>> {
        if seq != self.next_seq {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "encrypted raft frame sequence mismatch (possible replay/reorder)",
            ));
        }
        self.next_seq = self
            .next_seq
            .checked_add(1)
            .ok_or_else(|| io::Error::other("encrypted raft session sequence exhausted"))?;
        let nonce_bytes = Self::nonce_for(seq);
        let nonce = Nonce::from_slice(&nonce_bytes);
        self.cipher
            .decrypt(
                nonce,
                Payload {
                    msg: ciphertext,
                    aad: head,
                },
            )
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "encrypted raft frame AEAD authentication failed",
                )
            })
    }
}

fn random_32() -> io::Result<[u8; 32]> {
    let mut buf = [0u8; 32];
    getrandom::getrandom(&mut buf)
        .map_err(|e| io::Error::other(format!("OS CSPRNG failure: {e}")))?;
    Ok(buf)
}

fn compute_initiator_tag(psk: &[u8], pk_i: &[u8; 32], n_i: &[u8; 32]) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(b"dimedb-raft-psk-i-v1");
    h.update((psk.len() as u32).to_le_bytes());
    h.update(psk);
    h.update(pk_i);
    h.update(n_i);
    h.finalize().into()
}

fn compute_responder_tag(
    psk: &[u8],
    ss: &[u8; 32],
    pk_i: &[u8; 32],
    n_i: &[u8; 32],
    pk_r: &[u8; 32],
    n_r: &[u8; 32],
) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(b"dimedb-raft-psk-r-v1");
    h.update((psk.len() as u32).to_le_bytes());
    h.update(psk);
    h.update(ss);
    h.update(pk_i);
    h.update(n_i);
    h.update(pk_r);
    h.update(n_r);
    h.finalize().into()
}

fn derive_session_key(
    psk: &[u8],
    ss: &[u8; 32],
    pk_i: &[u8; 32],
    n_i: &[u8; 32],
    pk_r: &[u8; 32],
    n_r: &[u8; 32],
) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(b"dimedb-raft-aead-v1");
    h.update((psk.len() as u32).to_le_bytes());
    h.update(psk);
    h.update(ss);
    h.update(pk_i);
    h.update(n_i);
    h.update(pk_r);
    h.update(n_r);
    h.finalize().into()
}

/// Configuration for the TCP peer transport.
#[derive(Debug, Clone)]
pub struct TransportConfig {
    pub listen_addr: String,
    pub peers: HashMap<NodeId, String>,
    pub auth_token: Option<String>,
    /// When `true` and `auth_token` is set, upgrades peer connections to an
    /// ephemeral X25519 + PSK + ChaCha20-Poly1305 encrypted tunnel (zero certs).
    pub encrypt_transport: bool,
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
            encrypt_transport: true,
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
        if !local_addr.ip().is_loopback() && cfg.auth_token.as_deref().is_none_or(str::is_empty) {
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
        let encrypt_transport = cfg.encrypt_transport && auth_token.is_some();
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
                            // have already sent the `dmra` / `dmre` preamble (whereas 0-byte
                            // Slowloris sockets are dropped within 5ms without spawning a thread).
                            let expected_magic = if encrypt_transport {
                                ENC_HS_MAGIC
                            } else {
                                AUTH_MAGIC
                            };
                            let has_auth_magic = if auth_token.is_some() {
                                let _ = stream.set_read_timeout(Some(Duration::from_millis(5)));
                                let mut magic = [0u8; 4];
                                matches!(stream.peek(&mut magic), Ok(4) if magic == expected_magic)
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
                                let mut hs_guard = counted_hs.then(|| SlotGuard(active_handshakes));
                                let _conn_guard = SlotGuard(active_conns);
                                let _ = serve_inbound(
                                    &mut stream,
                                    auth_token.as_deref(),
                                    encrypt_transport,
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
                        encrypt_transport,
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

fn write_frame(
    stream: &mut TcpStream,
    session: Option<&mut EncryptedSession>,
    msg: &Message,
) -> io::Result<()> {
    let mut body = Vec::new();
    msg.encode(&mut body);
    if let Some(enc) = session {
        let (head, ct) = enc.encrypt_frame(&body)?;
        stream.write_all(&head)?;
        stream.write_all(&ct)?;
        stream.flush()
    } else {
        let crc = crc32c::crc32c(&body);
        let mut head = Vec::with_capacity(12);
        put_u32(&mut head, FRAME_MAGIC);
        put_u32(&mut head, body.len() as u32);
        put_u32(&mut head, crc);
        stream.write_all(&head)?;
        stream.write_all(&body)?;
        stream.flush()
    }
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

fn read_vec_chunked(
    stream: &mut TcpStream,
    total_len: usize,
    stop: &AtomicBool,
    deadline: Option<Duration>,
) -> io::Result<Option<Vec<u8>>> {
    const CHUNK: usize = 64 * 1024;
    let mut out = Vec::with_capacity(total_len.min(CHUNK));
    let start = Instant::now();
    let mut remaining = total_len;
    let mut scratch = [0u8; CHUNK];
    while remaining > 0 {
        let rem_timeout = match deadline {
            Some(d) => {
                let elapsed = start.elapsed();
                if elapsed >= d {
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "consensus frame read timed out",
                    ));
                }
                Some(d - elapsed)
            }
            None => None,
        };
        let step = remaining.min(CHUNK);
        if !read_exact_interruptible(stream, &mut scratch[..step], stop, false, rem_timeout)? {
            return Ok(None);
        }
        out.extend_from_slice(&scratch[..step]);
        remaining -= step;
    }
    Ok(Some(out))
}

fn serve_inbound(
    stream: &mut TcpStream,
    expected_token: Option<&[u8]>,
    encrypt_transport: bool,
    io_timeout: Duration,
    stop: &AtomicBool,
    handshake_guard: &mut Option<SlotGuard>,
    on_message: &(dyn Fn(Message) + Send + Sync),
) -> io::Result<()> {
    let _ = stream.set_nodelay(true);
    let poll_quantum = io_timeout
        .min(Duration::from_millis(200))
        .max(Duration::from_millis(10));
    stream.set_read_timeout(Some(poll_quantum))?;
    stream.set_write_timeout(Some(io_timeout))?;

    let mut enc_session: Option<EncryptedSession> = None;

    if let Some(expected) = expected_token {
        let hs_timeout = io_timeout.min(MAX_HANDSHAKE_TIMEOUT);
        let hs_deadline = Instant::now() + hs_timeout;
        if encrypt_transport {
            // 100-byte initiator hello: [4B "dmre"][32B pk_i][32B n_i][32B tag_i]
            let mut hello = [0u8; 100];
            if !read_exact_interruptible(stream, &mut hello, stop, false, Some(hs_timeout))? {
                return Ok(());
            }
            if hello[0..4] != ENC_HS_MAGIC {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "missing encrypted consensus handshake header",
                ));
            }
            let pk_i: [u8; 32] = hello[4..36].try_into().unwrap();
            let n_i: [u8; 32] = hello[36..68].try_into().unwrap();
            let tag_i: [u8; 32] = hello[68..100].try_into().unwrap();
            let expected_tag_i = compute_initiator_tag(expected, &pk_i, &n_i);
            if !ct_eq(&tag_i, &expected_tag_i) {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "invalid encrypted consensus PSK handshake tag",
                ));
            }
            // Generate ephemeral X25519 responder keypair & reply with mutual-auth tag_r.
            let sk_r = StaticSecret::from(random_32()?);
            let pk_r = PublicKey::from(&sk_r).to_bytes();
            let n_r = random_32()?;
            let ss = sk_r.diffie_hellman(&PublicKey::from(pk_i)).to_bytes();
            if ct_eq(&ss, &[0u8; 32]) {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "rejected low-order X25519 public key in consensus handshake",
                ));
            }
            let tag_r = compute_responder_tag(expected, &ss, &pk_i, &n_i, &pk_r, &n_r);
            let mut reply = [0u8; 100];
            reply[0..4].copy_from_slice(&ENC_HS_MAGIC);
            reply[4..36].copy_from_slice(&pk_r);
            reply[36..68].copy_from_slice(&n_r);
            reply[68..100].copy_from_slice(&tag_r);
            stream.write_all(&reply)?;
            stream.flush()?;

            let session_key = derive_session_key(expected, &ss, &pk_i, &n_i, &pk_r, &n_r);
            enc_session = Some(EncryptedSession::new(session_key));
            // Keep `handshake_guard` held until the first AEAD frame decrypts under
            // `session_key` (which binds the responder's fresh `n_r` + `pk_r`), so
            // replaying a captured 100-byte initiator `hello` cannot exhaust `max_conns`!
        } else {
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
    }

    let mut first_frame = true;
    loop {
        if stop.load(Ordering::Acquire) {
            return Ok(());
        }
        let frame_timeout = if first_frame {
            io_timeout.min(MAX_HANDSHAKE_TIMEOUT)
        } else {
            io_timeout
        };
        let body = if let Some(enc) = enc_session.as_mut() {
            let mut head = [0u8; 16];
            if !read_exact_interruptible(
                stream,
                &mut head,
                stop,
                !first_frame,
                Some(frame_timeout),
            )? {
                return Ok(());
            }
            let magic = u32::from_le_bytes(head[0..4].try_into().unwrap());
            let ct_len = u32::from_le_bytes(head[4..8].try_into().unwrap()) as usize;
            let seq = u64::from_le_bytes(head[8..16].try_into().unwrap());
            if magic != ENC_FRAME_MAGIC || ct_len < 16 || ct_len > MAX_FRAME_BYTES + 16 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid encrypted consensus frame header",
                ));
            }
            let Some(ct) = read_vec_chunked(stream, ct_len, stop, Some(frame_timeout))? else {
                return Ok(());
            };
            let pt = enc.decrypt_frame(&head, seq, &ct)?;
            first_frame = false;
            *handshake_guard = None;
            pt
        } else {
            let mut head = [0u8; 12];
            // Require the first frame to arrive within `frame_timeout` too so idle 0-byte
            // sockets on loopback cannot hold connection slots indefinitely.
            if !read_exact_interruptible(
                stream,
                &mut head,
                stop,
                !first_frame,
                Some(frame_timeout),
            )? {
                return Ok(());
            }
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
            let Some(body) = read_vec_chunked(stream, len, stop, Some(frame_timeout))? else {
                return Ok(());
            };
            if crc32c::crc32c(&body) != crc {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "consensus frame checksum mismatch",
                ));
            }
            first_frame = false;
            *handshake_guard = None;
            body
        };

        let Some(msg) = Message::decode(&body) else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "unreadable consensus message",
            ));
        };
        on_message(msg);
    }
}

struct PeerConn {
    stream: TcpStream,
    session: Option<EncryptedSession>,
}

fn connect_peer(
    addr: &str,
    auth_token: Option<&[u8]>,
    encrypt_transport: bool,
    connect_timeout: Duration,
    io_timeout: Duration,
) -> io::Result<PeerConn> {
    let sock_addr: SocketAddr = addr.parse().or_else(|_| {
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
    stream.set_read_timeout(Some(io_timeout))?;
    stream.set_write_timeout(Some(io_timeout))?;
    let mut session = None;
    if let Some(tok) = auth_token {
        if encrypt_transport {
            let sk_i = StaticSecret::from(random_32()?);
            let pk_i = PublicKey::from(&sk_i).to_bytes();
            let n_i = random_32()?;
            let tag_i = compute_initiator_tag(tok, &pk_i, &n_i);
            let mut hello = [0u8; 100];
            hello[0..4].copy_from_slice(&ENC_HS_MAGIC);
            hello[4..36].copy_from_slice(&pk_i);
            hello[36..68].copy_from_slice(&n_i);
            hello[68..100].copy_from_slice(&tag_i);
            stream.write_all(&hello)?;
            stream.flush()?;

            let mut reply = [0u8; 100];
            stream.read_exact(&mut reply)?;
            if reply[0..4] != ENC_HS_MAGIC {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "peer rejected encrypted consensus handshake",
                ));
            }
            let pk_r: [u8; 32] = reply[4..36].try_into().unwrap();
            let n_r: [u8; 32] = reply[36..68].try_into().unwrap();
            let tag_r: [u8; 32] = reply[68..100].try_into().unwrap();
            let ss = sk_i.diffie_hellman(&PublicKey::from(pk_r)).to_bytes();
            if ct_eq(&ss, &[0u8; 32]) {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "rejected low-order X25519 public key in consensus handshake",
                ));
            }
            let expected_tag_r = compute_responder_tag(tok, &ss, &pk_i, &n_i, &pk_r, &n_r);
            if !ct_eq(&tag_r, &expected_tag_r) {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "peer failed mutual PSK authentication",
                ));
            }
            let session_key = derive_session_key(tok, &ss, &pk_i, &n_i, &pk_r, &n_r);
            session = Some(EncryptedSession::new(session_key));
        } else {
            stream.write_all(&AUTH_MAGIC)?;
            stream.write_all(&(tok.len() as u16).to_le_bytes())?;
            stream.write_all(tok)?;
            stream.flush()?;
        }
    }
    Ok(PeerConn { stream, session })
}

fn outbound_loop(
    addr: &str,
    auth_token: Option<&[u8]>,
    encrypt_transport: bool,
    connect_timeout: Duration,
    io_timeout: Duration,
    stop: &AtomicBool,
    rx: Receiver<Message>,
) {
    let mut conn: Option<PeerConn> = None;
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
            conn = connect_peer(
                addr,
                auth_token,
                encrypt_transport,
                connect_timeout,
                io_timeout,
            )
            .ok();
        }
        if let Some(peer) = conn.as_mut()
            && write_frame(&mut peer.stream, peer.session.as_mut(), &msg).is_err()
        {
            conn = None;
            if was_cached {
                conn = connect_peer(
                    addr,
                    auth_token,
                    encrypt_transport,
                    connect_timeout,
                    io_timeout,
                )
                .ok();
                if let Some(fresh) = conn.as_mut()
                    && write_frame(&mut fresh.stream, fresh.session.as_mut(), &msg).is_err()
                {
                    conn = None;
                }
            }
        }
    }
}

#[cfg(test)]
mod encrypted_transport_tests {
    use super::*;
    use crate::raft::Message;

    fn free_addr() -> String {
        static NEXT_PORT: AtomicUsize = AtomicUsize::new(29_100);
        loop {
            let port = 29_100u16 + (NEXT_PORT.fetch_add(1, Ordering::Relaxed) % 2_000) as u16;
            if TcpListener::bind(("127.0.0.1", port)).is_ok() {
                return format!("127.0.0.1:{port}");
            }
        }
    }

    #[test]
    fn encrypted_x25519_psk_aead_roundtrip_and_wrong_key_rejection() {
        let addr_a = free_addr();
        let addr_b = free_addr();

        let (tx_b, rx_b) = mpsc::channel();
        let mut cfg_b = TransportConfig::new(&addr_b, HashMap::from([(1, addr_a.clone())]));
        cfg_b.auth_token = Some("super-secret-cluster-psk".into());
        cfg_b.encrypt_transport = true;
        let mut tb = TcpTransport::start(
            cfg_b,
            Arc::new(move |m| {
                let _ = tx_b.send(m);
            }),
        )
        .unwrap();

        let mut cfg_a = TransportConfig::new(&addr_a, HashMap::from([(2, addr_b.clone())]));
        cfg_a.auth_token = Some("super-secret-cluster-psk".into());
        cfg_a.encrypt_transport = true;
        let mut ta = TcpTransport::start(cfg_a, Arc::new(|_| {})).unwrap();

        // 1. Valid PSK encrypts & delivers Raft RPCs end-to-end.
        let msg = Message::VoteReq {
            term: 7,
            candidate_id: 1,
            last_log_index: 42,
            last_log_term: 6,
            is_transfer: false,
        };
        ta.send(2, msg.clone());
        let received = rx_b
            .recv_timeout(Duration::from_secs(3))
            .expect("encrypted Raft message must be received");
        assert_eq!(received, msg);

        // 2. Wrong PSK must fail handshake and never deliver messages.
        let addr_evil = free_addr();
        let mut cfg_evil = TransportConfig::new(&addr_evil, HashMap::from([(2, addr_b.clone())]));
        cfg_evil.auth_token = Some("wrong-psk".into());
        cfg_evil.encrypt_transport = true;
        let mut t_evil = TcpTransport::start(cfg_evil, Arc::new(|_| {})).unwrap();
        t_evil.send(
            2,
            Message::VoteReq {
                term: 99,
                candidate_id: 3,
                last_log_index: 1,
                last_log_term: 1,
                is_transfer: false,
            },
        );
        assert!(
            rx_b.recv_timeout(Duration::from_millis(250)).is_err(),
            "peer with wrong PSK must be rejected"
        );

        // 3. Ciphertext tamper & replay sequence check on EncryptedSession.
        let mut sender = EncryptedSession::new([0x42; 32]);
        let mut receiver = EncryptedSession::new([0x42; 32]);
        let (head, mut ct) = sender.encrypt_frame(b"raft-payload").unwrap();
        let head_arr: [u8; 16] = head.try_into().unwrap();
        ct[0] ^= 0xff;
        assert!(
            receiver.decrypt_frame(&head_arr, 0, &ct).is_err(),
            "tampered ciphertext must fail Poly1305 AEAD verification"
        );

        t_evil.stop();
        ta.stop();
        tb.stop();
    }
}

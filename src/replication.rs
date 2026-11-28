//! Log shipping and warm standby replication.
//!
//! Because dimeDB's log records committed row writes (results, not commands),
//! a standby replica never runs [`Program::check`]: it persists the shipped
//! log batches to its own directory, applies the decoded row writes directly
//! to its in-memory state, serves reads, and can be promoted into a live
//! writable [`Engine`] with [`Standby::promote`].

use std::io::{self, Read, Write as _};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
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
        let mut head = [0u8; 12];
        match r.read_exact(&mut head) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
            Err(e) => return Err(e),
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
        r.read_exact(&mut body)?;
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

/// Receives committed [`ShipBatch`]es from a primary engine over an in-process
/// channel.
pub struct ReplicationReceiver {
    rx: Receiver<ShipBatch>,
}

impl ReplicationReceiver {
    pub(crate) fn channel() -> (Sender<ShipBatch>, Self) {
        let (tx, rx) = mpsc::channel();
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
        let _ = TcpStream::connect(self.addr);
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

/// Starts a TCP log-shipping server serving `dir` and live batches from
/// `subscribe`.
pub(crate) fn start_tcp_server<D>(
    addr: &str,
    dir: D,
    subscribe: Arc<dyn Fn() -> ReplicationReceiver + Send + Sync>,
) -> io::Result<ReplicationServer>
where
    D: Dir + Clone + Send + Sync + 'static,
{
    let listener = TcpListener::bind(addr)?;
    let local_addr = listener.local_addr()?;
    let stop = Arc::new(AtomicBool::new(false));
    let stop_flag = stop.clone();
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
                let dir = dir.clone();
                let rx = subscribe();
                let stop_client = stop_flag.clone();
                let _ = thread::Builder::new()
                    .name("dimedb-repl-conn".into())
                    .spawn(move || {
                        let _ = serve_client(&mut stream, &dir, rx, &stop_client);
                    });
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
    rx: ReplicationReceiver,
    stop: &AtomicBool,
) -> io::Result<()> {
    let mut seq_buf = [0u8; 8];
    stream.read_exact(&mut seq_buf)?;
    let from_seq = u64::from_le_bytes(seq_buf);

    // Backfill from logs on disk first (live rx was registered before this scan,
    // so nothing committed in between can be missed; standby deduplicates overlap).
    if let Ok(raw) = store::read_raw_database(dir) {
        for (_gen, _first, frames) in raw.logs {
            for frame in frames {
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
        self.stop_follower();
        self.stop.store(false, Ordering::Release);
        let mut stream = TcpStream::connect(addr)?;
        stream.set_read_timeout(Some(Duration::from_millis(200)))?;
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
                        match ShipBatch::read_from(&mut stream) {
                            Ok(Some(batch)) => {
                                apply_batch_inner::<P>(&store, &published, &applied_seq, &batch)?;
                            }
                            Ok(None) => return Ok(()),
                            Err(e)
                                if e.kind() == io::ErrorKind::WouldBlock
                                    || e.kind() == io::ErrorKind::TimedOut =>
                            {
                                continue;
                            }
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

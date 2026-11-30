//! Ordered change feed of committed writes.
//!
//! Every accepted change in dimeDB is written to the log in sequence order.
//! This module exposes that stream in two ways:
//! - Offline / log-based: [`visit_feed`] and [`read_feed`] read committed
//!   entries directly from a database directory starting at `from_seq`.
//! - Live: [`crate::Engine::subscribe`] and [`crate::Engine::subscribe_from`]
//!   deliver [`ChangeEvent`]s to subscribers as soon as each batch is flushed
//!   to disk.

use std::collections::VecDeque;
use std::io;
use std::sync::Arc;
use std::sync::mpsc::{self, Receiver, RecvError, RecvTimeoutError, SyncSender, TryRecvError};
use std::time::Duration;

use crate::core::Faults;
use crate::disk::Dir;
use crate::log::{self, Entry, Log, OpenError};
use crate::program::{Program, Write};
use crate::store;
use crate::wire::Reader;

/// One committed transaction from the log, in sequence order.
#[derive(Debug)]
pub struct ChangeEvent<P: Program> {
    pub seq: u64,
    pub now_ms: u64,
    pub request_id: u128,
    pub changes: Vec<Write<P>>,
    pub reply: P::Reply,
}

impl<P: Program> Clone for ChangeEvent<P> {
    fn clone(&self) -> Self {
        ChangeEvent {
            seq: self.seq,
            now_ms: self.now_ms,
            request_id: self.request_id,
            changes: self.changes.clone(),
            reply: self.reply.clone(),
        }
    }
}

impl<P: Program> From<Entry<P>> for ChangeEvent<P> {
    fn from(e: Entry<P>) -> Self {
        ChangeEvent {
            seq: e.seq,
            now_ms: e.now_ms,
            request_id: e.request_id,
            changes: e.changes,
            reply: e.reply,
        }
    }
}

/// Decodes all [`ChangeEvent`]s from a committed batch payload.
pub(crate) fn decode_batch_events<P: Program>(count: u32, payload: &[u8]) -> Vec<ChangeEvent<P>> {
    let mut events = Vec::with_capacity(count as usize);
    let mut r = Reader::new(payload);
    for _ in 0..count {
        if let Some(entry) = log::decode_entry::<P>(&mut r) {
            events.push(ChangeEvent::from(entry));
        }
    }
    events
}

/// Visits every committed change event in `dir` with `seq >= from_seq`, in
/// strict sequence order.
pub fn visit_feed<P: Program, D: Dir>(
    dir: &D,
    from_seq: u64,
    mut on_event: impl FnMut(ChangeEvent<P>),
) -> Result<(), OpenError> {
    let gone = |e: &io::Error| e.kind() == io::ErrorKind::NotFound;
    let gens = store::log_generations(dir)?;
    let want_ver = P::runtime_version();
    let mut infos: Vec<(u64, u64)> = Vec::with_capacity(gens.len());
    for g in gens {
        let mut file = match dir.open(&store::log_file_name(g)) {
            Ok(f) => f,
            Err(e) if gone(&e) => continue,
            Err(e) => return Err(e.into()),
        };
        let (first_seq, ver) = match log::header_info(&mut file) {
            Ok(info) => info,
            Err(OpenError::Io(e)) if gone(&e) => continue,
            Err(e) => return Err(e),
        };
        if ver != want_ver {
            continue;
        }
        infos.push((g, first_seq));
    }
    let start_idx = infos
        .iter()
        .rposition(|&(_, first)| first <= from_seq.max(1))
        .unwrap_or(0);
    for &(g, first_seq) in &infos[start_idx..] {
        let file = match dir.open(&store::log_file_name(g)) {
            Ok(f) => f,
            Err(e) if gone(&e) => continue,
            Err(e) => return Err(e.into()),
        };
        match Log::open::<P>(file, Faults::default(), g, first_seq, false, |entry| {
            if entry.seq >= from_seq {
                on_event(ChangeEvent::from(entry));
            }
        }) {
            Ok(_) => {}
            Err(OpenError::Io(e)) if gone(&e) => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// Reads all committed change events in `dir` with `seq >= from_seq`, in order.
pub fn read_feed<P: Program, D: Dir>(
    dir: &D,
    from_seq: u64,
) -> Result<Vec<ChangeEvent<P>>, OpenError> {
    let mut out = Vec::new();
    visit_feed::<P, D>(dir, from_seq, |ev| out.push(ev))?;
    Ok(out)
}

/// Bounded per-subscriber channel capacity; stalled consumers are disconnected
/// rather than exhausting primary memory.
const FEED_CHANNEL_CAP: usize = 4096;

/// A live subscription to committed [`ChangeEvent`]s from an [`crate::Engine`].
pub struct FeedSubscription<P: Program> {
    backlog: VecDeque<ChangeEvent<P>>,
    rx: Receiver<ChangeEvent<P>>,
    last_seq: u64,
}

impl<P: Program> FeedSubscription<P> {
    pub(crate) fn new(rx: Receiver<ChangeEvent<P>>) -> Self {
        FeedSubscription {
            backlog: VecDeque::new(),
            rx,
            last_seq: 0,
        }
    }

    pub(crate) fn with_backlog(mut self, backlog: Vec<ChangeEvent<P>>) -> Self {
        self.backlog = VecDeque::from(backlog);
        self
    }

    pub(crate) fn channel() -> (SyncSender<ChangeEvent<P>>, Self) {
        let (tx, rx) = mpsc::sync_channel(FEED_CHANNEL_CAP);
        (tx, FeedSubscription::new(rx))
    }

    fn next_backlog(&mut self) -> Option<ChangeEvent<P>> {
        while let Some(ev) = self.backlog.pop_front() {
            if ev.seq > self.last_seq {
                self.last_seq = ev.seq;
                return Some(ev);
            }
        }
        None
    }

    /// Receives the next committed change event, deduplicating any overlap
    /// between backfill and live streaming.
    pub fn recv(&mut self) -> Result<ChangeEvent<P>, RecvError> {
        if let Some(ev) = self.next_backlog() {
            return Ok(ev);
        }
        loop {
            let ev = self.rx.recv()?;
            if ev.seq > self.last_seq {
                self.last_seq = ev.seq;
                return Ok(ev);
            }
        }
    }

    pub fn try_recv(&mut self) -> Result<ChangeEvent<P>, TryRecvError> {
        if let Some(ev) = self.next_backlog() {
            return Ok(ev);
        }
        loop {
            let ev = self.rx.try_recv()?;
            if ev.seq > self.last_seq {
                self.last_seq = ev.seq;
                return Ok(ev);
            }
        }
    }

    pub fn recv_timeout(&mut self, timeout: Duration) -> Result<ChangeEvent<P>, RecvTimeoutError> {
        if let Some(ev) = self.next_backlog() {
            return Ok(ev);
        }
        let deadline = std::time::Instant::now() + timeout;
        loop {
            let rem = deadline.saturating_duration_since(std::time::Instant::now());
            let ev = self.rx.recv_timeout(rem)?;
            if ev.seq > self.last_seq {
                self.last_seq = ev.seq;
                return Ok(ev);
            }
        }
    }
}

/// Bounded per-shipper channel capacity; slow consumers are disconnected rather
/// than stalling the primary or exhausting memory.
const SHIPPER_CHANNEL_CAP: usize = 256;

/// One committed WAL batch emitted by an [`crate::Engine`] after `fsync`.
///
/// Transport-agnostic building block for external log shippers such as
/// `dimedb-replication`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShipBatch {
    pub first_seq: u64,
    pub count: u32,
    pub time_ms: u64,
    pub payload: Vec<u8>,
}

impl ShipBatch {
    pub fn last_seq(&self) -> u64 {
        if self.count == 0 {
            self.first_seq.saturating_sub(1)
        } else {
            self.first_seq + u64::from(self.count) - 1
        }
    }
}

/// Receives committed [`ShipBatch`]es from a primary engine over a bounded
/// in-process channel.
pub struct BatchReceiver {
    rx: Receiver<ShipBatch>,
}

impl BatchReceiver {
    pub(crate) fn channel() -> (SyncSender<ShipBatch>, Self) {
        let (tx, rx) = mpsc::sync_channel(SHIPPER_CHANNEL_CAP);
        (tx, BatchReceiver { rx })
    }

    pub fn recv(&self) -> Result<ShipBatch, RecvError> {
        self.rx.recv()
    }

    pub fn try_recv(&self) -> Result<ShipBatch, TryRecvError> {
        self.rx.try_recv()
    }

    pub fn recv_timeout(&self, timeout: Duration) -> Result<ShipBatch, RecvTimeoutError> {
        self.rx.recv_timeout(timeout)
    }
}

type SubscribeBatches = Arc<dyn Fn() -> BatchReceiver + Send + Sync>;
type BackfillBatches = Arc<dyn Fn(u64) -> Result<Vec<ShipBatch>, OpenError> + Send + Sync>;

/// A cloneable, transport-agnostic handle to an [`crate::Engine`]'s committed
/// WAL batches (both live and on-disk backfill).
///
/// Used by external crates such as `dimedb-replication` to build network log
/// shipping without pulling networking into the embedded core crate.
#[derive(Clone)]
pub struct LogShipper {
    subscribe: SubscribeBatches,
    backfill: BackfillBatches,
}

impl LogShipper {
    pub(crate) fn new(subscribe: SubscribeBatches, backfill: BackfillBatches) -> Self {
        LogShipper {
            subscribe,
            backfill,
        }
    }

    /// Subscribes to live committed [`ShipBatch`]es as they flush.
    pub fn subscribe(&self) -> BatchReceiver {
        (self.subscribe)()
    }

    /// Reads committed [`ShipBatch`]es from the engine's on-disk logs whose
    /// `last_seq() > from_seq`, in log order.
    pub fn backfill(&self, from_seq: u64) -> Result<Vec<ShipBatch>, OpenError> {
        (self.backfill)(from_seq)
    }
}

/// Reads committed [`ShipBatch`]es from `dir` with `last_seq() > from_seq`.
pub(crate) fn read_raw_batches<D: Dir>(dir: &D, from_seq: u64) -> Result<Vec<ShipBatch>, OpenError> {
    let frames = store::read_raw_logs_from(dir, from_seq)?;
    let mut out = Vec::with_capacity(frames.len());
    for frame in frames {
        let batch = ShipBatch {
            first_seq: frame.first_seq,
            count: frame.count,
            time_ms: frame.time_ms,
            payload: frame.payload,
        };
        if batch.count > 0 && batch.last_seq() > from_seq {
            out.push(batch);
        }
    }
    Ok(out)
}

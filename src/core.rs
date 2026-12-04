//! The database without threads, clocks or files, so that a test can drive
//! every step in any order. (Opening a large one starts threads of its own,
//! which end before it returns.)
//!
//! [`Writer`] holds the newest state and turns commands into a [`Batch`].
//! [`commit`] puts the batch on disk, and only then shows its changes to the
//! [`Publisher`] and releases its replies.

use std::cell::RefCell;
use std::cmp::Ordering;
use std::io;
use std::mem;
use std::sync::Arc;

use arc_swap::{ArcSwap, Guard};

use crate::disk::Dir;
use crate::log::{self, Entry, FRAME_HEADER, OpenError, frame_size};
use crate::program::{Program, Verdict, Write};
use crate::store::{self, Ids, MemoryLookup, Recorded, Store};
use crate::table::Tables;
use crate::wire::{Encode, hash128};

thread_local! {
    static CMD_SCRATCH: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

/// Encodes and hashes `command` using a thread-local scratch buffer so callers
/// can compute the 128-bit command hash *before* acquiring the writer mutex.
pub(crate) fn hash_command<C: Encode>(command: &C) -> u128 {
    CMD_SCRATCH.with(|cell| {
        let mut buf = cell.borrow_mut();
        buf.clear();
        command.encode(&mut buf);
        let h = hash128(&buf);
        if buf.capacity() > 64 * 1024 {
            buf.shrink_to(64 * 1024);
        }
        h
    })
}

/// Deliberate bugs, so that the simulator can show it notices them.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, Default)]
pub struct Faults {
    pub reply_before_flush: bool,
    pub publish_before_flush: bool,
    pub skip_flush: bool,
    pub ignore_crc: bool,
    pub forget_ids: bool,
    pub skip_copy: bool,
    pub rotate_no_sync: bool,
    pub snapshot_no_flush: bool,
    pub prune_early: bool,
    pub skip_log: bool,
    pub no_expiry_check: bool,
    pub forget_early: bool,
    pub drop_id_files: bool,
    pub skip_id_files: bool,
    pub id_file_no_flush: bool,
    pub slice_last_seq: bool,
    pub replay_from_newest: bool,
    pub drop_needed_slice: bool,
    pub manifest_no_flush: bool,
    pub unstored_refusals: bool,
    pub backup_no_sync: bool,
}

#[derive(Debug, Clone, Copy)]
pub struct Limits {
    /// Changes per batch. 1 turns group commit off.
    pub max_batch_ops: usize,
    /// Replies that may wait on one batch, rejections included.
    pub max_waiters: usize,
    /// How long a request ID can be retried. `None` keeps every ID for ever,
    /// and takes any number as one.
    ///
    /// With a window, a request ID must say when it was made: its top 48 bits
    /// are milliseconds since 1970, as in a UUIDv7. An ID older than the window
    /// is refused, so it can be forgotten without ever being applied twice.
    pub retry_window_ms: Option<u64>,
    /// With a window, how long after it was made a request ID can still be
    /// looked up, to learn what became of it. Never less than the window;
    /// `None` is the window. Each costs about 50 bytes of disk for that long.
    pub lookup_window_ms: Option<u64>,
    /// With a window, how far ahead of the database's clock an ID may be made.
    pub key_skew_ms: u64,
    /// Rows the state may hold, over every table. A change that would add rows
    /// past it is refused with [`Outcome::TooManyRows`]; one that adds none, or
    /// removes some, is not. `None` has no limit.
    pub max_rows: Option<u64>,
    /// Request IDs held in memory. While this many are, new changes are refused
    /// with [`Outcome::TooManyIds`]. With a window, IDs are forgotten a 32nd of
    /// it at a time, so each is held up to that much past the window. `None`
    /// has no limit.
    pub max_request_ids: Option<u64>,
}

impl Default for Limits {
    fn default() -> Self {
        Limits {
            max_batch_ops: usize::MAX,
            max_waiters: 16 * 1024,
            retry_window_ms: None,
            lookup_window_ms: None,
            key_skew_ms: 5 * 60 * 1000,
            max_rows: None,
            max_request_ids: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome<R> {
    /// The change is on disk.
    Done(R),
    /// The program refused. Nothing changed, and the refusal is not stored: a
    /// retry is judged again.
    Rejected(R),
    /// This request ID was already used for a different command.
    IdConflict,
    /// The request ID is older than the retry window. Nothing changed now.
    /// [`crate::Engine::lookup`] says whether an earlier attempt with it did.
    KeyExpired,
    /// The request ID says it was made further in the future than allowed.
    /// Nothing changed.
    KeyTooNew,
    /// The command's changes do not fit in one batch. Nothing changed.
    TooLarge,
    /// Adding the change's rows would pass [`Limits::max_rows`]. Nothing
    /// changed, and the refusal is not stored: a retry is judged again.
    TooManyRows,
    /// [`Limits::max_request_ids`] request IDs are held. Nothing changed, and
    /// the refusal is not stored: a retry is judged again.
    TooManyIds,
    /// The database's files are at their size limit. Nothing changed. Retries
    /// of earlier requests, refusals and reads are still answered.
    DiskFull,
    /// The disk failed. The change may or may not survive; retry the same
    /// request ID after reopening.
    Unknown,
}

/// Commands accepted since the last batch was taken, and the replies waiting
/// for them.
pub struct Batch<P: Program, T> {
    first_seq: u64,
    count: u32,
    /// Leading [`FRAME_HEADER`] reserved bytes followed by encoded entry bytes
    /// so `Log::append_in_place` stamps the WAL header and writes directly
    /// without copying through a separate frame buffer.
    frame: Vec<u8>,
    changes: Vec<Write<P>>,
    waiters: Vec<(T, Outcome<P::Reply>)>,
    /// The newest time anything in it was judged by.
    time_ms: u64,
    /// The newest time by which a request ID in it was refused as expired. It
    /// must be on disk before the refusal goes out.
    refused_ms: u64,
    /// O(1) Copy-on-Write snapshot of `Writer.state` captured when this batch
    /// was taken (present whenever `count > 0`). Publishing this snapshot lets
    /// `Writer` and `Publisher` share ~99.98% of their B-tree nodes in RAM.
    snapshot: Option<P::State>,
    /// A cold request-ID disk lookup failed while building this batch.
    io_failed: bool,
}

impl<P: Program, T> Batch<P, T> {
    pub(crate) fn new(first_seq: u64) -> Self {
        Batch {
            first_seq,
            count: 0,
            frame: vec![0; FRAME_HEADER],
            changes: Vec::new(),
            waiters: Vec::new(),
            time_ms: 0,
            refused_ms: 0,
            snapshot: None,
            io_failed: false,
        }
    }

    /// Resets this batch for reuse while retaining its allocated buffer
    /// capacities (double-buffering between `Writer` and `flush_loop`).
    pub(crate) fn reset(&mut self, first_seq: u64) {
        self.first_seq = first_seq;
        self.count = 0;
        self.frame.clear();
        self.frame.resize(FRAME_HEADER, 0);
        self.changes.clear();
        self.waiters.clear();
        self.time_ms = 0;
        self.refused_ms = 0;
        self.snapshot = None;
        self.io_failed = false;
    }

    #[inline]
    fn payload_len(&self) -> usize {
        self.frame.len().saturating_sub(FRAME_HEADER)
    }

    #[inline]
    pub(crate) fn payload_slice(&self, payload_len: usize) -> &[u8] {
        &self.frame[FRAME_HEADER..FRAME_HEADER + payload_len]
    }

    /// Changes in this batch.
    pub fn len(&self) -> usize {
        self.count as usize
    }

    /// True if there is nothing to store (replies may still be waiting).
    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    #[cfg(test)]
    pub(crate) fn first_seq(&self) -> u64 {
        self.first_seq
    }

    #[cfg(test)]
    pub(crate) fn count(&self) -> u32 {
        self.count
    }

    /// Takes the Copy-on-Write state snapshot captured when this batch was
    /// closed, if the batch contains changes.
    pub(crate) fn take_snapshot(&mut self) -> Option<P::State> {
        self.snapshot.take()
    }

    /// The newest time by which a request ID in this batch was refused as
    /// expired. Must be durable (and replicated under consensus) before
    /// answering `KeyExpired` or `Lookup::Never`.
    pub fn refused_ms(&self) -> u64 {
        self.refused_ms
    }

    /// Consumes the batch into its constituent fields for external commit
    /// pipelines such as consensus replication.
    pub fn into_parts(mut self) -> BatchParts<P, T> {
        if self.frame.len() >= FRAME_HEADER {
            self.frame.drain(..FRAME_HEADER);
        } else {
            self.frame.clear();
        }
        BatchParts {
            first_seq: self.first_seq,
            count: self.count,
            payload: self.frame,
            changes: self.changes,
            waiters: self.waiters,
            time_ms: self.time_ms,
            refused_ms: self.refused_ms,
        }
    }
}

/// Unpacked fields of a [`Batch`] for external commit pipelines (e.g.
/// `dimedb-consensus`).
pub struct BatchParts<P: Program, T> {
    pub first_seq: u64,
    pub count: u32,
    pub payload: Vec<u8>,
    pub changes: Vec<Write<P>>,
    pub waiters: Vec<(T, Outcome<P::Reply>)>,
    pub time_ms: u64,
    pub refused_ms: u64,
}

/// When a request ID says it was made, in milliseconds since 1970: its top 48
/// bits, where a UUIDv7 keeps its time.
pub fn key_time(request_id: u128) -> u64 {
    (request_id >> 80) as u64
}

/// Rows in every table.
fn rows<S: Tables>(state: &S) -> u64 {
    S::TAGS.iter().map(|&t| state.rows_in(t) as u64).sum()
}

/// True if making `writes`, in order, would leave more than `max` rows, and
/// more than there are.
fn over_rows<S: Tables>(state: &S, writes: &[S::Write], max: u64) -> bool {
    let now = rows(state);
    if now.saturating_add(writes.len() as u64) <= max {
        return false;
    }
    match writes {
        [] => false,
        [only] => {
            let growth = state.row_delta(only);
            growth > 0 && now.saturating_add(growth as u64) > max
        }
        [a, b] => {
            let growth = if S::order(a, b) == Ordering::Equal {
                state.row_delta(b)
            } else {
                state.row_delta(a) + state.row_delta(b)
            };
            growth > 0 && now.saturating_add(growth as u64) > max
        }
        _ => {
            // Only the last write to each row counts.
            let mut order: Vec<usize> = (0..writes.len()).collect();
            order.sort_by(|&a, &b| S::order(&writes[a], &writes[b]).then(a.cmp(&b)));
            let mut growth = 0i64;
            for (i, &w) in order.iter().enumerate() {
                let last = order
                    .get(i + 1)
                    .is_none_or(|&n| S::order(&writes[w], &writes[n]) != Ordering::Equal);
                if last {
                    growth += state.row_delta(&writes[w]);
                }
            }
            growth > 0 && now.saturating_add(growth as u64) > max
        }
    }
}

/// Dynamic rule evaluator that can replace [`Program::check`] at runtime
/// (for example, a WebAssembly rule module or a shadow-mode wrapper).
pub type Checker<P> = Box<
    dyn FnMut(
            &<P as Program>::State,
            &<P as Program>::Command,
            u64,
        ) -> Verdict<Write<P>, <P as Program>::Reply>
        + Send,
>;

/// The newest state, including changes that are not on disk yet.
pub struct Writer<P: Program, T> {
    state: P::State,
    /// Accepted request IDs, until they are too old to be retried.
    ids: Ids<P::Reply>,
    next_seq: u64,
    /// Highest sequence number known to be durable on disk.
    durable_seq: u64,
    now_ms: u64,
    /// Newest batch timestamp known to be durable on disk.
    stored_ms: u64,
    /// Horizon known to be durable in the manifest on disk.
    durable_horizon: u64,
    max_batch: usize,
    limits: Limits,
    faults: Faults,
    batch: Batch<P, T>,
    /// Whether to populate `batch.changes` (needed only by callers that publish
    /// deltas instead of `Batch::take_snapshot`).
    capture_changes: bool,
    /// New changes are refused.
    full: bool,
    /// Optional dynamic rule checker (overrides `P::check` when `Some`).
    checker: Option<Checker<P>>,
}

/// An immutable published snapshot: the state on disk at `seq`.
pub struct Snapshot<P: Program> {
    pub state: P::State,
    pub seq: u64,
}

/// The state readers see: only changes that are on disk.
pub struct Publisher<P: Program> {
    state: P::State,
    seq: u64,
}

impl<P: Program> Publisher<P> {
    pub fn from_state(state: P::State, seq: u64) -> Self {
        Publisher { state, seq }
    }

    pub fn state(&self) -> &P::State {
        &self.state
    }

    /// The last change included in `state`.
    pub fn seq(&self) -> u64 {
        self.seq
    }

    pub fn publish(&mut self, changes: &[Write<P>], last_seq: u64) {
        for change in changes {
            self.state.apply(change);
        }
        self.seq = last_seq;
    }

    pub fn publish_snapshot(&mut self, state: P::State, last_seq: u64) {
        self.state = state;
        self.seq = last_seq;
    }
}

/// Lock-free published state backed by an atomic `Arc<Snapshot<P>>` pointer
/// swap.
///
/// Readers (`load` / `snapshot`) are wait-free and never block or get blocked
/// by publishing. Background slicers clone a single `Arc<Snapshot<P>>` in
/// nanoseconds for a zero-pause, single-instant snapshot.
pub struct AtomicPublisher<P: Program> {
    current: ArcSwap<Snapshot<P>>,
}

impl<P: Program> AtomicPublisher<P> {
    pub fn from_publisher(publisher: Publisher<P>) -> Self {
        AtomicPublisher {
            current: ArcSwap::from_pointee(Snapshot {
                state: publisher.state,
                seq: publisher.seq,
            }),
        }
    }

    pub fn from_state(state: P::State, seq: u64) -> Self {
        AtomicPublisher {
            current: ArcSwap::from_pointee(Snapshot { state, seq }),
        }
    }

    /// Wait-free guard to the current published snapshot.
    pub fn load(&self) -> Guard<Arc<Snapshot<P>>> {
        self.current.load()
    }

    /// Clones an owned `Arc<Snapshot<P>>` for long-running readers or
    /// background state slicing.
    pub fn snapshot(&self) -> Arc<Snapshot<P>> {
        self.current.load_full()
    }

    /// The last change included in the published state.
    pub fn seq(&self) -> u64 {
        self.current.load().seq
    }

    /// Atomically swaps in a pre-built Copy-on-Write state snapshot at
    /// `last_seq`.
    pub fn publish_snapshot(&self, state: P::State, last_seq: u64) {
        self.current.store(Arc::new(Snapshot {
            state,
            seq: last_seq,
        }));
    }

    /// Atomically swaps in a pre-built Copy-on-Write state snapshot at
    /// `last_seq`, returning the previously published snapshot so the caller
    /// can reclaim it off the flush path (e.g. on the allocating thread).
    pub fn publish_snapshot_returning(&self, state: P::State, last_seq: u64) -> Arc<Snapshot<P>> {
        self.current.swap(Arc::new(Snapshot {
            state,
            seq: last_seq,
        }))
    }

    /// Applies `changes` on a Copy-on-Write clone of the current published
    /// state and atomically swaps it in.
    pub fn publish(&self, changes: &[Write<P>], last_seq: u64) {
        let cur = self.current.load_full();
        let mut next_state = cur.state.clone();
        for change in changes {
            next_state.apply(change);
        }
        self.current.store(Arc::new(Snapshot {
            state: next_state,
            seq: last_seq,
        }));
    }
}

pub struct Opened<P: Program, T, D: Dir> {
    pub writer: Writer<P, T>,
    pub publisher: Publisher<P>,
    pub store: Store<D>,
}

/// Recovers a database from its files, or creates an empty one. New logs are
/// `log_size` bytes.
pub fn open<P: Program, T, D: Dir + Clone + Send + Sync + 'static>(
    dir: D,
    log_size: u64,
    limits: Limits,
    faults: Faults,
) -> Result<Opened<P, T, D>, OpenError> {
    open_with_scope(dir, log_size, limits, faults, None)
}

/// Like [`open`], binding `scope` inside the cold-ID disk loader so dynamic
/// schemas (`DynamicEngine`) decode cold replies cleanly.
pub(crate) fn open_with_scope<P: Program, T, D: Dir + Clone + Send + Sync + 'static>(
    dir: D,
    log_size: u64,
    limits: Limits,
    faults: Faults,
    scope: Option<store::ScopeEnter>,
) -> Result<Opened<P, T, D>, OpenError> {
    let store::Recovered { mut store, image } =
        store::open_with_scope::<P, D>(dir, log_size, limits.retry_window_ms, faults, scope)?;
    // Measured only, for the report of where opening took its time.
    let copying = std::time::Instant::now();
    let publisher = Publisher {
        state: image.state.clone(),
        seq: image.seq,
    };
    store.note_copy(copying.elapsed().as_micros() as u64);
    let durable_horizon = image.ids.horizon();
    let stored_ms = store.stored_ms();
    let writer = Writer {
        state: image.state,
        ids: image.ids,
        next_seq: image.seq + 1,
        durable_seq: image.seq,
        now_ms: image.now_ms,
        stored_ms,
        durable_horizon,
        max_batch: store.max_batch(),
        limits,
        faults,
        batch: Batch::new(image.seq + 1),
        capture_changes: true,
        full: false,
        checker: None,
    };
    Ok(Opened {
        writer,
        publisher,
        store,
    })
}

/// Non-blocking outcome of [`Writer::find_with_flushed_nonblocking`].
pub(crate) enum FindNonblocking<T, R> {
    Result(FindResult<T, R>),
    /// Cold Bloom filter matched; the caller should check `ids-*`/`log-*` off-lock.
    ColdCheck(T),
}

/// Result of an off-lock cold-ID disk lookup passed back into
/// [`Writer::submit_with_flushed_nonblocking`].
pub(crate) enum ColdResolution<R> {
    /// No off-lock disk lookup has been performed yet.
    Unchecked,
    /// Found this durable record on disk for `request_id`.
    Found(Recorded<R>),
    /// Disk lookup found nothing while `Ids::cold_epoch()` was this value.
    Absent(u64),
    /// Disk lookup failed with an I/O error; refuse safely with `Unknown`.
    IoError,
}

/// Non-blocking outcome of [`Writer::submit_with_flushed_nonblocking`].
pub(crate) enum SubmitNonblocking<T, R> {
    /// Queued in the current batch; `token` will receive its outcome once flushed.
    Queued,
    /// Retry of an already-flushed change; answer immediately without waking flusher.
    Immediate(T, Outcome<R>),
    /// Cold Bloom filter matched; release the writer lock, resolve `request_id`
    /// on disk, and retry with the returned `cold_epoch`.
    ColdCheck(T, u64),
}

/// Outcome of [`Writer::find_with_flushed`].
pub enum FindResult<T, R> {
    /// Queued in the current batch; `token` will receive the outcome once flushed.
    Queued,
    /// Already flushed to disk; `token` is returned unused and the reply can be
    /// returned immediately without waiting on the flusher.
    Flushed(T, R),
    /// Never applied and not expired; `token` is returned unused.
    NotYet(T),
}

impl<P: Program, T> Writer<P, T> {
    /// Constructs a [`Writer`] directly from warm in-memory state and request
    /// IDs (e.g. when promoting a consensus follower to leader without
    /// reopening from disk).
    pub fn from_parts(
        state: P::State,
        ids: Ids<P::Reply>,
        seq: u64,
        now_ms: u64,
        max_batch: usize,
        limits: Limits,
    ) -> Self {
        let durable_horizon = ids.horizon();
        Writer {
            state,
            ids,
            next_seq: seq + 1,
            durable_seq: seq,
            now_ms,
            stored_ms: now_ms,
            durable_horizon,
            max_batch,
            limits,
            faults: Faults::default(),
            batch: Batch::new(seq + 1),
            capture_changes: true,
            full: false,
            checker: None,
        }
    }

    /// Disables accumulating `batch.changes` when the caller always publishes
    /// via [`Batch::take_snapshot`].
    pub(crate) fn set_capture_changes(&mut self, capture: bool) {
        self.capture_changes = capture;
    }

    pub(crate) fn has_dying_ids(&self) -> bool {
        self.ids.has_dying()
    }

    /// Removes retired ID hash tables so the caller can drop them off-lock.
    pub(crate) fn take_dying_ids(&mut self) -> Vec<store::IdTable<P::Reply>> {
        self.ids.take_dying()
    }

    pub fn state(&self) -> &P::State {
        &self.state
    }

    pub fn ids(&self) -> &Ids<P::Reply> {
        &self.ids
    }

    /// The last change accepted, on disk or not.
    pub fn last_seq(&self) -> u64 {
        self.next_seq - 1
    }

    /// Updates the highest sequence number known to be durable on disk so
    /// older hot request-ID buckets can be compacted into Bloom filters.
    pub fn set_durable_seq(&mut self, seq: u64) {
        self.durable_seq = self.durable_seq.max(seq);
    }

    /// Where a request ID was recorded, and what it was answered.
    pub fn recorded(&self, request_id: u128) -> Option<(u64, P::Reply)> {
        self.ids.get(request_id).map(|r| (r.seq, r.reply.clone()))
    }

    /// True if replies are waiting in the current batch.
    pub fn has_batch(&self) -> bool {
        !self.batch.waiters.is_empty()
    }

    /// The newest time anything was judged by.
    pub fn now_ms(&self) -> u64 {
        self.now_ms
    }

    /// Request IDs made before this are refused (with a window).
    pub fn horizon(&self) -> u64 {
        self.ids.horizon()
    }

    /// Newest batch timestamp known to be durable on disk.
    pub fn stored_ms(&self) -> u64 {
        self.stored_ms
    }

    /// Updates the newest batch timestamp known to be durable on disk.
    pub fn set_stored_ms(&mut self, stored_ms: u64) {
        self.stored_ms = self.stored_ms.max(stored_ms);
    }

    /// Horizon known to be durable in the manifest on disk.
    pub fn durable_horizon(&self) -> u64 {
        self.durable_horizon
    }

    /// Updates the horizon known to be durable in the manifest on disk.
    pub fn set_durable_horizon(&mut self, horizon: u64) {
        self.durable_horizon = self.durable_horizon.max(horizon);
        if self.limits.retry_window_ms.is_some() {
            self.ids.forget_before(self.durable_horizon);
        }
    }

    /// Minimum `store.stored_ms()` needed on disk before a request ID made at
    /// `made` can be promised never to apply (`KeyExpired` / `Lookup::Never`).
    pub fn needed_ms_for_expiry(&self, made: u64, window: u64) -> u64 {
        if made < self.durable_horizon {
            0
        } else {
            made.saturating_add(window).saturating_add(1)
        }
    }

    /// Refuses new changes, or stops refusing them.
    pub fn set_full(&mut self, full: bool) {
        self.full = full;
    }

    pub fn is_full(&self) -> bool {
        self.full
    }

    /// Replaces the rule evaluator used by [`Writer::submit`]. `None` restores
    /// the static [`Program::check`].
    pub fn set_checker(&mut self, checker: Option<Checker<P>>) {
        self.checker = checker;
    }

    /// Lets time pass, as a request would: with a window, IDs that are now too
    /// old are refused, and forgotten once durable storage covers their expiry.
    pub fn tick(&mut self, now_ms: u64) {
        if let Some(window) = self.limits.retry_window_ms {
            self.now_ms = self.now_ms.max(now_ms);
            let forget_to = if self.full {
                self.stored_ms
                    .saturating_sub(window)
                    .max(self.durable_horizon)
            } else {
                self.now_ms.saturating_sub(window)
            };
            self.ids.forget_before(forget_to);
            self.ids.demote_hot(self.now_ms, self.durable_seq, 1);
        }
    }

    /// Looks a request ID up. If it is remembered, its reply waits with the
    /// current batch as [`Outcome::Done`], since the change may not be on disk
    /// yet. If it has expired, [`Outcome::KeyExpired`] waits there too: once it
    /// arrives, everything accepted before is on disk, where the ID can be
    /// searched for. Otherwise it was never applied and can still be, and the
    /// token comes back as `Ok(Some)`. `Err` means the batch has no room.
    pub fn find(&mut self, token: T, request_id: u128, now_ms: u64) -> Result<Option<T>, T> {
        match self.find_with_flushed(token, request_id, now_ms, 0)? {
            FindResult::Queued => Ok(None),
            FindResult::NotYet(t) => Ok(Some(t)),
            FindResult::Flushed(_, _) => unreachable!("flushed_seq is 0 and valid seqs start at 1"),
        }
    }

    /// Like [`Self::find`], but if `request_id` is already recorded with
    /// `seq <= flushed_seq` (already durable on disk), returns
    /// [`FindResult::Flushed`] immediately without queuing on the flusher.
    pub fn find_with_flushed(
        &mut self,
        token: T,
        request_id: u128,
        now_ms: u64,
        flushed_seq: u64,
    ) -> Result<FindResult<T, P::Reply>, T> {
        if self.batch.waiters.len() >= self.limits.max_waiters.max(1) {
            return Err(token);
        }
        self.durable_seq = self.durable_seq.max(flushed_seq);
        self.tick(now_ms);
        match self.ids.lookup(request_id) {
            Ok(Some(seen)) => {
                if seen.seq <= flushed_seq {
                    return Ok(FindResult::Flushed(token, seen.reply.clone()));
                }
                self.batch
                    .waiters
                    .push((token, Outcome::Done(seen.reply.clone())));
                return Ok(FindResult::Queued);
            }
            Ok(None) => {}
            Err(_) => {
                self.batch.io_failed = true;
                self.batch.waiters.push((token, Outcome::Unknown));
                return Ok(FindResult::Queued);
            }
        }
        if let Some(window) = self.limits.retry_window_ms {
            let made = key_time(request_id);
            let oldest = self.now_ms.saturating_sub(window);
            if made < oldest.max(self.ids.horizon()) {
                let needed_ms = self.needed_ms_for_expiry(made, window);
                if self.full && made >= self.ids.horizon() && needed_ms > self.stored_ms {
                    return Ok(FindResult::NotYet(token));
                }
                self.batch.refused_ms = self.batch.refused_ms.max(needed_ms);
                self.batch.waiters.push((token, Outcome::KeyExpired));
                return Ok(FindResult::Queued);
            }
        }
        Ok(FindResult::NotYet(token))
    }

    /// Non-blocking variant of [`Self::find_with_flushed`] for [`crate::Engine`].
    ///
    /// Never performs disk I/O under the writer lock: when `allow_cold` is true
    /// and a cold Bloom filter matches, returns [`FindNonblocking::ColdCheck`]
    /// so the caller can search `ids-*`/`log-*` after releasing the lock.
    pub(crate) fn find_with_flushed_nonblocking(
        &mut self,
        token: T,
        request_id: u128,
        now_ms: u64,
        flushed_seq: u64,
        allow_cold: bool,
    ) -> Result<FindNonblocking<T, P::Reply>, T> {
        if self.batch.waiters.len() >= self.limits.max_waiters.max(1) {
            return Err(token);
        }
        self.durable_seq = self.durable_seq.max(flushed_seq);
        self.tick(now_ms);
        match self.ids.lookup_memory(request_id) {
            MemoryLookup::Found(seen) => {
                if seen.seq <= flushed_seq {
                    return Ok(FindNonblocking::Result(FindResult::Flushed(
                        token,
                        seen.reply.clone(),
                    )));
                }
                self.batch
                    .waiters
                    .push((token, Outcome::Done(seen.reply.clone())));
                return Ok(FindNonblocking::Result(FindResult::Queued));
            }
            MemoryLookup::ColdHit if allow_cold => {
                return Ok(FindNonblocking::ColdCheck(token));
            }
            MemoryLookup::ColdHit | MemoryLookup::Absent => {}
        }
        if let Some(window) = self.limits.retry_window_ms {
            let made = key_time(request_id);
            let oldest = self.now_ms.saturating_sub(window);
            if made < oldest.max(self.ids.horizon()) {
                let needed_ms = self.needed_ms_for_expiry(made, window);
                if self.full && made >= self.ids.horizon() && needed_ms > self.stored_ms {
                    return Ok(FindNonblocking::Result(FindResult::NotYet(token)));
                }
                self.batch.refused_ms = self.batch.refused_ms.max(needed_ms);
                self.batch.waiters.push((token, Outcome::KeyExpired));
                return Ok(FindNonblocking::Result(FindResult::Queued));
            }
        }
        Ok(FindNonblocking::Result(FindResult::NotYet(token)))
    }

    /// Judges a command and adds it to the current batch. The reply comes out
    /// of [`commit`]. `Err` hands the token back because the batch has no
    /// room: take it, then submit again.
    pub fn submit(
        &mut self,
        token: T,
        request_id: u128,
        command: &P::Command,
        now_ms: u64,
    ) -> Result<(), T> {
        let immediate = self.submit_with_flushed(token, request_id, command, now_ms, 0)?;
        debug_assert!(immediate.is_none());
        Ok(())
    }

    /// Like [`Self::submit`], but if `request_id` is a retry of a change with
    /// `seq <= flushed_seq` (already durable on disk), returns
    /// `Ok(Some((token, outcome)))` immediately without queuing on the flusher.
    #[allow(clippy::type_complexity)]
    pub fn submit_with_flushed(
        &mut self,
        token: T,
        request_id: u128,
        command: &P::Command,
        now_ms: u64,
        flushed_seq: u64,
    ) -> Result<Option<(T, Outcome<P::Reply>)>, T> {
        let command_hash = hash_command(command);
        match self.submit_with_flushed_nonblocking(
            token,
            request_id,
            command,
            command_hash,
            now_ms,
            flushed_seq,
            ColdResolution::Unchecked,
        )? {
            SubmitNonblocking::Queued => Ok(None),
            SubmitNonblocking::Immediate(t, outcome) => Ok(Some((t, outcome))),
            SubmitNonblocking::ColdCheck(t, epoch) => {
                // Blocking fallback for direct `Writer` callers (`consensus`,
                // tests) that do not drive an off-lock lookup pool.
                let cold = match self.ids.lookup(request_id) {
                    Ok(Some(seen)) => ColdResolution::Found(seen.into_owned()),
                    Ok(None) => ColdResolution::Absent(epoch),
                    Err(_) => ColdResolution::IoError,
                };
                // Retry immediately with resolved cold result; cannot loop
                // because `cold_epoch` did not change on the same thread.
                match self.submit_with_flushed_nonblocking(
                    t,
                    request_id,
                    command,
                    command_hash,
                    now_ms,
                    flushed_seq,
                    cold,
                )? {
                    SubmitNonblocking::Queued => Ok(None),
                    SubmitNonblocking::Immediate(t, outcome) => Ok(Some((t, outcome))),
                    SubmitNonblocking::ColdCheck(_, _) => {
                        unreachable!("cold_epoch cannot change during synchronous lookup")
                    }
                }
            }
        }
    }

    /// Non-blocking variant of [`Self::submit_with_flushed`] for [`crate::Engine`].
    ///
    /// Takes `command_hash` precomputed off-lock via [`hash_command`] and never
    /// performs disk I/O while holding the writer mutex: on a cold Bloom filter
    /// match, returns [`SubmitNonblocking::ColdCheck`] with the current
    /// `Ids::cold_epoch` so the caller can release the lock, search `ids-*`/`log-*`
    /// off-lock, and re-enter safely without an ABA race against concurrent
    /// overlay compactions.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn submit_with_flushed_nonblocking(
        &mut self,
        token: T,
        request_id: u128,
        command: &P::Command,
        command_hash: u128,
        now_ms: u64,
        flushed_seq: u64,
        cold: ColdResolution<P::Reply>,
    ) -> Result<SubmitNonblocking<T, P::Reply>, T> {
        if self.batch.waiters.len() >= self.limits.max_waiters.max(1) {
            return Err(token);
        }
        self.durable_seq = self.durable_seq.max(flushed_seq);

        // Time never runs backwards, whatever the clock says.
        let now_ms = now_ms.max(self.now_ms);
        if let Some(window) = self.limits.retry_window_ms {
            // Whatever is decided here rests on this time, including what is
            // forgotten, so later requests must not be judged by an earlier one.
            self.now_ms = now_ms;
            let oldest = now_ms.saturating_sub(window);
            if !self.faults.no_expiry_check {
                let made = key_time(request_id);
                // IDs older than the horizon may be forgotten already, if the
                // window used to be shorter.
                if made < oldest.max(self.ids.horizon()) {
                    let needed_ms = self.needed_ms_for_expiry(made, window);
                    if self.full && needed_ms > self.stored_ms {
                        self.batch.waiters.push((token, Outcome::DiskFull));
                        return Ok(SubmitNonblocking::Queued);
                    }
                    // Only the timestamp needed to sustain this refusal across
                    // a restart with a rolled-back clock must be durable.
                    self.batch.refused_ms = self.batch.refused_ms.max(needed_ms);
                    self.batch.waiters.push((token, Outcome::KeyExpired));
                    return Ok(SubmitNonblocking::Queued);
                }
                if made > now_ms.saturating_add(self.limits.key_skew_ms) {
                    self.batch.waiters.push((token, Outcome::KeyTooNew));
                    return Ok(SubmitNonblocking::Queued);
                }
            }
            let forget_to = if self.full {
                self.stored_ms
                    .saturating_sub(window)
                    .max(self.durable_horizon)
            } else {
                oldest
            };
            self.ids.forget_before(forget_to);
            self.ids.demote_hot(self.now_ms, self.durable_seq, 1);
        }

        // A retry of an already-flushed change can be answered immediately;
        // otherwise it waits with the current batch so it cannot be answered
        // before the original is on disk.
        match self.ids.lookup_memory(request_id) {
            MemoryLookup::Found(seen) => {
                let outcome = if seen.command_hash == command_hash {
                    Outcome::Done(seen.reply.clone())
                } else {
                    Outcome::IdConflict
                };
                if seen.seq <= flushed_seq {
                    return Ok(SubmitNonblocking::Immediate(token, outcome));
                }
                self.batch.waiters.push((token, outcome));
                return Ok(SubmitNonblocking::Queued);
            }
            MemoryLookup::ColdHit => match cold {
                ColdResolution::Found(seen) => {
                    let outcome = if seen.command_hash == command_hash {
                        Outcome::Done(seen.reply)
                    } else {
                        Outcome::IdConflict
                    };
                    if seen.seq <= flushed_seq {
                        return Ok(SubmitNonblocking::Immediate(token, outcome));
                    }
                    self.batch.waiters.push((token, outcome));
                    return Ok(SubmitNonblocking::Queued);
                }
                ColdResolution::Absent(epoch) if epoch == self.ids.cold_epoch() => {}
                ColdResolution::Unchecked | ColdResolution::Absent(_) => {
                    return Ok(SubmitNonblocking::ColdCheck(token, self.ids.cold_epoch()));
                }
                ColdResolution::IoError => {
                    // Disk read failed while checking a cold Bloom hit; never
                    // risk applying a duplicate.
                    self.batch.io_failed = true;
                    self.batch.waiters.push((token, Outcome::Unknown));
                    return Ok(SubmitNonblocking::Queued);
                }
            },
            MemoryLookup::Absent => {
                if let ColdResolution::Found(seen) = cold {
                    let outcome = if seen.command_hash == command_hash {
                        Outcome::Done(seen.reply)
                    } else {
                        Outcome::IdConflict
                    };
                    if seen.seq <= flushed_seq {
                        return Ok(SubmitNonblocking::Immediate(token, outcome));
                    }
                    self.batch.waiters.push((token, outcome));
                    return Ok(SubmitNonblocking::Queued);
                }
                if matches!(cold, ColdResolution::IoError) {
                    self.batch.io_failed = true;
                    self.batch.waiters.push((token, Outcome::Unknown));
                    return Ok(SubmitNonblocking::Queued);
                }
            }
        }

        let verdict = match &mut self.checker {
            Some(check) => check(&self.state, command, now_ms),
            None => P::check(&self.state, command, now_ms),
        };
        let (changes, reply) = match verdict {
            Verdict::Accept(changes, reply) => (changes, reply),
            // A refusal may rest on changes still in flight, so it waits too.
            Verdict::Reject(reply) => {
                self.now_ms = now_ms;
                self.batch.waiters.push((token, Outcome::Rejected(reply)));
                return Ok(SubmitNonblocking::Queued);
            }
        };
        if let Some(rejection) = P::check_invariants(&self.state, &changes, now_ms) {
            self.now_ms = now_ms;
            self.batch
                .waiters
                .push((token, Outcome::Rejected(rejection)));
            return Ok(SubmitNonblocking::Queued);
        }
        if self.full {
            self.now_ms = now_ms;
            self.batch.waiters.push((token, Outcome::DiskFull));
            return Ok(SubmitNonblocking::Queued);
        }
        if self
            .limits
            .max_request_ids
            .is_some_and(|max| self.ids.len() as u64 >= max)
        {
            self.now_ms = now_ms;
            self.batch.waiters.push((token, Outcome::TooManyIds));
            return Ok(SubmitNonblocking::Queued);
        }
        if let Some(max) = self.limits.max_rows
            && over_rows(&self.state, &changes, max)
        {
            self.now_ms = now_ms;
            self.batch.waiters.push((token, Outcome::TooManyRows));
            return Ok(SubmitNonblocking::Queued);
        }
        if self.batch.len() >= self.limits.max_batch_ops.max(1) {
            return Err(token);
        }

        let entry = Entry::<P> {
            seq: self.next_seq,
            now_ms,
            request_id,
            command_hash,
            changes,
            reply,
        };
        let saved_len = self.batch.frame.len();
        log::encode_entry(&entry, &mut self.batch.frame);
        let entry_len = self.batch.frame.len() - saved_len;
        if frame_size(entry_len) > self.max_batch {
            self.batch.frame.truncate(saved_len);
            self.batch.waiters.push((token, Outcome::TooLarge));
            return Ok(SubmitNonblocking::Queued);
        }
        if frame_size(self.batch.payload_len()) > self.max_batch {
            self.batch.frame.truncate(saved_len);
            return Err(token);
        }
        self.now_ms = now_ms;
        for change in &entry.changes {
            self.state.apply(change);
        }
        self.ids.insert(
            request_id,
            Recorded {
                command_hash,
                seq: entry.seq,
                reply: entry.reply.clone(),
            },
        );
        self.next_seq += 1;
        self.batch.count += 1;
        if self.capture_changes {
            self.batch.changes.extend(entry.changes);
        }
        self.batch.waiters.push((token, Outcome::Done(entry.reply)));
        Ok(SubmitNonblocking::Queued)
    }

    /// Hands over the current batch, if anyone is waiting on it. Batches must
    /// be committed in the order they are taken.
    pub fn take_batch(&mut self) -> Option<Batch<P, T>> {
        if !self.has_batch() {
            return None;
        }
        let mut spare = Batch::new(self.next_seq);
        self.take_batch_into(&mut spare);
        Some(spare)
    }

    /// Swaps the current batch into `out` (reusing `out`'s existing heap
    /// capacities for the next batch) and returns `true` if a batch was taken.
    pub(crate) fn take_batch_into(&mut self, out: &mut Batch<P, T>) -> bool {
        if !self.has_batch() {
            return false;
        }
        self.batch.time_ms = self.now_ms;
        if !self.batch.is_empty() {
            self.batch.snapshot = Some(self.state.clone());
        }
        out.reset(self.next_seq);
        mem::swap(&mut self.batch, out);
        true
    }
}

/// Fails every waiter in `batch` with [`Outcome::Unknown`] without touching
/// storage (used when the engine stopped due to a background error).
pub(crate) fn fail_batch<P: Program, T>(
    batch: &mut Batch<P, T>,
    release: &mut dyn FnMut(T, Outcome<P::Reply>),
) {
    for (token, _) in batch.waiters.drain(..) {
        release(token, Outcome::Unknown);
    }
}

/// Commits `batch` in place using [`Store::append_in_place`], calling
/// `publish` and `release`, and returning `Ok(Some((first_seq, count, time_ms,
/// payload_len)))` when `batch` had changes so the caller can wake waiters
/// first and then fan out `&batch.payload_slice(payload_len)` to shippers and
/// feed subscribers while keeping `batch`'s buffer capacities reusable.
#[allow(clippy::type_complexity)]
pub(crate) fn commit_in_place<P: Program, T, D: Dir>(
    store: &mut Store<D>,
    batch: &mut Batch<P, T>,
    faults: Faults,
    publish: &mut dyn FnMut(&[Write<P>], u64),
    release: &mut dyn FnMut(T, Outcome<P::Reply>),
) -> io::Result<Option<(u64, u32, u64, usize)>> {
    // Even a batch with nothing to store may repeat the reply to a change that
    // was lost with the failed write.
    if store.is_poisoned() {
        for (token, _) in batch.waiters.drain(..) {
            release(token, Outcome::Unknown);
        }
        return Err(io::Error::other("an earlier write or flush failed"));
    }
    let unstored = batch.refused_ms > store.stored_ms() && !faults.unstored_refusals;
    if batch.is_empty() && !unstored {
        for (token, outcome) in batch.waiters.drain(..) {
            release(token, outcome);
        }
        if batch.io_failed {
            return Err(io::Error::other(
                "disk read failed during request-ID lookup",
            ));
        }
        return Ok(None);
    }
    let last_seq = batch.first_seq + u64::from(batch.count) - 1;
    let changed = !batch.is_empty();
    let payload_len = batch.payload_len();
    if faults.publish_before_flush && changed {
        publish(&batch.changes, last_seq);
    }
    if faults.reply_before_flush {
        for (token, outcome) in batch.waiters.drain(..) {
            release(token, outcome);
        }
    }
    let stored = store.append_in_place(
        batch.first_seq,
        batch.count,
        &mut batch.frame,
        batch.time_ms,
    );
    if let Err(e) = stored {
        for (token, _) in batch.waiters.drain(..) {
            release(token, Outcome::Unknown);
        }
        return Err(e);
    }
    if !faults.publish_before_flush && changed {
        publish(&batch.changes, last_seq);
    }
    for (token, outcome) in batch.waiters.drain(..) {
        release(token, outcome);
    }
    if batch.io_failed {
        return Err(io::Error::other(
            "disk read failed during request-ID lookup",
        ));
    }
    Ok(changed.then_some((batch.first_seq, batch.count, batch.time_ms, payload_len)))
}

/// Stores a batch, then publishes its changes, then releases its replies. A
/// batch without changes only releases replies: whatever they depend on was
/// stored by an earlier batch. Unless one refuses a request ID as expired by a
/// time not yet on disk: then that time is stored first, on its own.
///
/// On a disk error every reply becomes [`Outcome::Unknown`], and the store
/// accepts nothing more.
pub fn commit<P: Program, T, D: Dir>(
    store: &mut Store<D>,
    mut batch: Batch<P, T>,
    faults: Faults,
    publish: &mut dyn FnMut(&[Write<P>], u64),
    release: &mut dyn FnMut(T, Outcome<P::Reply>),
) -> io::Result<()> {
    commit_in_place(store, &mut batch, faults, publish, release).map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::{Account, App, Command, State};

    #[test]
    fn writer_and_atomic_publisher_keep_over_98_percent_cow_sharing_across_batches() {
        let mut state = State::default();
        for id in 0..50_000u64 {
            state.accounts.put(
                id,
                Account {
                    balance: 1_000,
                    credited: 1_000,
                    debited: 0,
                },
            );
        }
        let published = AtomicPublisher::<App>::from_state(state.clone(), 0);
        let mut writer = Writer::<App, u64>::from_parts(
            state,
            store::Ids::new_for_test(None),
            0,
            1_000,
            1 << 20,
            Limits::default(),
        );

        let mut req_id = 1u128;
        // Run 50 batches, each updating 5 scattered accounts, and publish via CoW snapshot swap.
        for b in 0..50u64 {
            for j in 0..5u64 {
                let acct = (b * 997 + j * 101) % 50_000;
                writer
                    .submit(
                        req_id as u64,
                        req_id,
                        &Command::Credit {
                            account: acct,
                            amount: 1,
                        },
                        1_000 + b,
                    )
                    .unwrap();
                req_id += 1;
            }
            let mut batch = writer.take_batch().unwrap();
            let last_seq = batch.first_seq() + u64::from(batch.count()) - 1;
            let snap = batch
                .take_snapshot()
                .expect("non-empty batch must carry CoW snapshot");
            published.publish_snapshot(snap, last_seq);
        }

        // Now start one more in-flight batch on Writer (simulating writes during fsync).
        for j in 0..10u64 {
            writer
                .submit(
                    req_id as u64,
                    req_id,
                    &Command::Credit {
                        account: j * 3_331,
                        amount: 7,
                    },
                    2_000,
                )
                .unwrap();
            req_id += 1;
        }

        let writer_ptrs = writer.state().accounts.row_node_ptrs();
        let pub_snap = published.snapshot();
        let pub_ptrs = pub_snap.state.accounts.row_node_ptrs();
        let shared = writer_ptrs.intersection(&pub_ptrs).count();
        let ratio = shared as f64 / pub_ptrs.len() as f64;
        assert!(
            ratio > 0.98,
            "expected >98% node sharing between Writer and AtomicPublisher after 50 batches, got {:.2}% ({shared}/{})",
            ratio * 100.0,
            pub_ptrs.len()
        );
    }
}

//! The database without threads, clocks or files, so that a test can drive
//! every step in any order. (Opening a large one starts threads of its own,
//! which end before it returns.)
//!
//! [`Writer`] holds the newest state and turns commands into a [`Batch`].
//! [`commit`] puts the batch on disk, and only then shows its changes to the
//! [`Publisher`] and releases its replies.

use std::cmp::Ordering;
use std::io;
use std::mem;

use crate::disk::Dir;
use crate::log::{self, Entry, OpenError, frame_size};
use crate::program::{Program, Verdict, Write};
use crate::store::{self, Ids, Recorded, Store};
use crate::table::Tables;
use crate::wire::{Encode, hash128};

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
    payload: Vec<u8>,
    changes: Vec<Write<P>>,
    waiters: Vec<(T, Outcome<P::Reply>)>,
    /// The newest time anything in it was judged by.
    time_ms: u64,
    /// The newest time by which a request ID in it was refused as expired. It
    /// must be on disk before the refusal goes out.
    refused_ms: u64,
}

impl<P: Program, T> Batch<P, T> {
    fn new(first_seq: u64) -> Self {
        Batch {
            first_seq,
            count: 0,
            payload: Vec::new(),
            changes: Vec::new(),
            waiters: Vec::new(),
            time_ms: 0,
            refused_ms: 0,
        }
    }

    /// Changes in this batch.
    pub fn len(&self) -> usize {
        self.count as usize
    }

    /// True if there is nothing to store (replies may still be waiting).
    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    pub(crate) fn first_seq(&self) -> u64 {
        self.first_seq
    }

    pub(crate) fn count(&self) -> u32 {
        self.count
    }

    pub(crate) fn time_ms(&self) -> u64 {
        self.time_ms
    }

    pub(crate) fn payload(&self) -> &[u8] {
        &self.payload
    }

    /// The newest time by which a request ID in this batch was refused as
    /// expired. Must be durable (and replicated under consensus) before
    /// answering `KeyExpired` or `Lookup::Never`.
    pub fn refused_ms(&self) -> u64 {
        self.refused_ms
    }

    /// Consumes the batch into its constituent fields for external commit
    /// pipelines such as consensus replication.
    pub fn into_parts(self) -> BatchParts<P, T> {
        BatchParts {
            first_seq: self.first_seq,
            count: self.count,
            payload: self.payload,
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

/// Dynamic rule evaluator that can replace [`Program::check`] at runtime
/// (for example, a WebAssembly rule module or a shadow-mode wrapper).
pub type Checker<P> = Box<
    dyn FnMut(&<P as Program>::State, &<P as Program>::Command, u64) -> Verdict<Write<P>, <P as Program>::Reply>
        + Send,
>;

/// The newest state, including changes that are not on disk yet.
pub struct Writer<P: Program, T> {
    state: P::State,
    /// Accepted request IDs, until they are too old to be retried.
    ids: Ids<P::Reply>,
    next_seq: u64,
    now_ms: u64,
    /// Newest batch timestamp known to be durable on disk.
    stored_ms: u64,
    /// Horizon known to be durable in the manifest on disk.
    durable_horizon: u64,
    max_batch: usize,
    limits: Limits,
    faults: Faults,
    batch: Batch<P, T>,
    scratch: Vec<u8>,
    /// New changes are refused.
    full: bool,
    /// Optional dynamic rule checker (overrides `P::check` when `Some`).
    checker: Option<Checker<P>>,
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
}

pub struct Opened<P: Program, T, D: Dir> {
    pub writer: Writer<P, T>,
    pub publisher: Publisher<P>,
    pub store: Store<D>,
}

/// Recovers a database from its files, or creates an empty one. New logs are
/// `log_size` bytes.
pub fn open<P: Program, T, D: Dir>(
    dir: D,
    log_size: u64,
    limits: Limits,
    faults: Faults,
) -> Result<Opened<P, T, D>, OpenError> {
    let store::Recovered { mut store, image } =
        store::open::<P, D>(dir, log_size, limits.retry_window_ms, faults)?;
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
        now_ms: image.now_ms,
        stored_ms,
        durable_horizon,
        max_batch: store.max_batch(),
        limits,
        faults,
        batch: Batch::new(image.seq + 1),
        scratch: Vec::new(),
        full: false,
        checker: None,
    };
    Ok(Opened {
        writer,
        publisher,
        store,
    })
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
            now_ms,
            stored_ms: now_ms,
            durable_horizon,
            max_batch,
            limits,
            faults: Faults::default(),
            batch: Batch::new(seq + 1),
            scratch: Vec::new(),
            full: false,
            checker: None,
        }
    }

    pub fn state(&self) -> &P::State {
        &self.state
    }

    /// The last change accepted, on disk or not.
    pub fn last_seq(&self) -> u64 {
        self.next_seq - 1
    }

    /// Where a request ID was recorded, and what it was answered.
    pub fn recorded(&self, request_id: u128) -> Option<(u64, &P::Reply)> {
        self.ids.get(request_id).map(|r| (r.seq, &r.reply))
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
                self.stored_ms.saturating_sub(window).max(self.durable_horizon)
            } else {
                self.now_ms.saturating_sub(window)
            };
            self.ids.forget_before(forget_to);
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
        self.tick(now_ms);
        if let Some(seen) = self.ids.get(request_id) {
            if seen.seq <= flushed_seq {
                return Ok(FindResult::Flushed(token, seen.reply.clone()));
            }
            self.batch
                .waiters
                .push((token, Outcome::Done(seen.reply.clone())));
            return Ok(FindResult::Queued);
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
    pub fn submit_with_flushed(
        &mut self,
        token: T,
        request_id: u128,
        command: &P::Command,
        now_ms: u64,
        flushed_seq: u64,
    ) -> Result<Option<(T, Outcome<P::Reply>)>, T> {
        if self.batch.waiters.len() >= self.limits.max_waiters.max(1) {
            return Err(token);
        }
        self.scratch.clear();
        command.encode(&mut self.scratch);
        let command_hash = hash128(&self.scratch);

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
                        return Ok(None);
                    }
                    // Only the timestamp needed to sustain this refusal across
                    // a restart with a rolled-back clock must be durable.
                    self.batch.refused_ms = self.batch.refused_ms.max(needed_ms);
                    self.batch.waiters.push((token, Outcome::KeyExpired));
                    return Ok(None);
                }
                if made > now_ms.saturating_add(self.limits.key_skew_ms) {
                    self.batch.waiters.push((token, Outcome::KeyTooNew));
                    return Ok(None);
                }
            }
            let forget_to = if self.full {
                self.stored_ms.saturating_sub(window).max(self.durable_horizon)
            } else {
                oldest
            };
            self.ids.forget_before(forget_to);
        }

        // A retry of an already-flushed change can be answered immediately;
        // otherwise it waits with the current batch so it cannot be answered
        // before the original is on disk.
        if let Some(seen) = self.ids.get(request_id) {
            let outcome = if seen.command_hash == command_hash {
                Outcome::Done(seen.reply.clone())
            } else {
                Outcome::IdConflict
            };
            if seen.seq <= flushed_seq {
                return Ok(Some((token, outcome)));
            }
            self.batch.waiters.push((token, outcome));
            return Ok(None);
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
                return Ok(None);
            }
        };
        if let Some(rejection) = P::check_invariants(&self.state, &changes, now_ms) {
            self.now_ms = now_ms;
            self.batch
                .waiters
                .push((token, Outcome::Rejected(rejection)));
            return Ok(None);
        }
        if self.full {
            self.now_ms = now_ms;
            self.batch.waiters.push((token, Outcome::DiskFull));
            return Ok(None);
        }
        if self
            .limits
            .max_request_ids
            .is_some_and(|max| self.ids.len() as u64 >= max)
        {
            self.now_ms = now_ms;
            self.batch.waiters.push((token, Outcome::TooManyIds));
            return Ok(None);
        }
        if let Some(max) = self.limits.max_rows
            && over_rows(&self.state, &changes, max)
        {
            self.now_ms = now_ms;
            self.batch.waiters.push((token, Outcome::TooManyRows));
            return Ok(None);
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
        self.scratch.clear();
        log::encode_entry(&entry, &mut self.scratch);
        if frame_size(self.scratch.len()) > self.max_batch {
            self.batch.waiters.push((token, Outcome::TooLarge));
            return Ok(None);
        }
        if frame_size(self.batch.payload.len() + self.scratch.len()) > self.max_batch {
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
        self.batch.payload.extend_from_slice(&self.scratch);
        self.batch.changes.extend(entry.changes);
        self.batch.waiters.push((token, Outcome::Done(entry.reply)));
        Ok(None)
    }

    /// Hands over the current batch, if anyone is waiting on it. Batches must
    /// be committed in the order they are taken.
    pub fn take_batch(&mut self) -> Option<Batch<P, T>> {
        if !self.has_batch() {
            return None;
        }
        self.batch.time_ms = self.now_ms;
        Some(mem::replace(&mut self.batch, Batch::new(self.next_seq)))
    }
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
    // Even a batch with nothing to store may repeat the reply to a change that
    // was lost with the failed write.
    if store.is_poisoned() {
        for (token, _) in batch.waiters {
            release(token, Outcome::Unknown);
        }
        return Err(io::Error::other("an earlier write or flush failed"));
    }
    let unstored = batch.refused_ms > store.stored_ms() && !faults.unstored_refusals;
    if batch.is_empty() && !unstored {
        for (token, outcome) in batch.waiters {
            release(token, outcome);
        }
        return Ok(());
    }
    let last_seq = batch.first_seq + u64::from(batch.count) - 1;
    let changed = !batch.is_empty();
    if faults.publish_before_flush && changed {
        publish(&batch.changes, last_seq);
    }
    if faults.reply_before_flush {
        for (token, outcome) in mem::take(&mut batch.waiters) {
            release(token, outcome);
        }
    }
    let stored = store.append(batch.first_seq, batch.count, &batch.payload, batch.time_ms);
    if let Err(e) = stored {
        for (token, _) in batch.waiters {
            release(token, Outcome::Unknown);
        }
        return Err(e);
    }
    if !faults.publish_before_flush && changed {
        publish(&batch.changes, last_seq);
    }
    for (token, outcome) in batch.waiters {
        release(token, outcome);
    }
    Ok(())
}

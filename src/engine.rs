//! Threads around the core.
//!
//! Commands are judged one at a time, under a lock, by whichever thread submits
//! them. The flusher thread stores whatever has accumulated while the previous
//! flush was running (group commit). Readers share the published state. The
//! housekeeper thread keeps a spare log ready, saves a share of the state
//! whenever a log is closed (copying it from what readers see, a chunk at a
//! time), removes the files no longer needed, and refuses new changes when the
//! files reach their limit. When more closed logs than
//! [`Options::max_pending_logs`] wait for it, the flusher waits for the
//! housekeeper to catch up. On [`Engine::close`], the flusher starts an empty
//! log, and the housekeeper's last job is to write the whole state before it.

use std::collections::VecDeque;
use std::future::Future;
use std::io;
use std::path::Path;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, Sender, SyncSender};
use std::sync::{Arc, Condvar, Mutex, PoisonError, RwLock, Weak};
use std::task::{Context, Poll, Waker};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::branch::{BaseIdLookup, Branch, BranchOptions};
use crate::core::{self, AtomicPublisher, Faults, Limits, Outcome, Snapshot, Writer, key_time};
use crate::disk::{Dir, FileDir};
use crate::feed::{self, BatchReceiver, ChangeEvent, FeedSubscription, LogShipper, ShipBatch};
use crate::log::OpenError;
use crate::program::Program;
use crate::store::{self, Copied, OpenTimes, Slicer, SnapshotPolicy, Store, Times};

#[derive(Debug, Clone, Copy)]
pub struct Options {
    /// Size of each new log. A share of the state is saved whenever one fills
    /// up.
    pub log_size: u64,
    pub limits: Limits,
    /// New changes are refused ([`Outcome::DiskFull`]) while the files, plus
    /// room for one more log and twice the last share of the state saved, would
    /// take more than this many bytes. Checked whenever a log is closed, and
    /// every second while full.
    pub disk_limit: Option<u64>,
    /// Closed logs that may wait for the housekeeper. When a log is closed with
    /// more waiting, the flusher waits until it catches up, which holds up every
    /// writer and lookup but not reads. `None` never waits, and logs can pile
    /// up.
    pub max_pending_logs: Option<u64>,
    /// How much of the state is saved after each closed log.
    pub snapshots: SnapshotPolicy,
    /// Maximum number of concurrent file-searching workers for [`Engine::lookup_async`].
    pub max_concurrent_lookups: usize,
    /// When `true`, any panic inside the writer critical section immediately aborts
    /// the process instead of unwinding—allowing hosts compiled with `panic = "unwind"`
    /// (such as single-binary `bebox` servers running native Rust handlers) to catch
    /// handler panics safely while still guaranteeing state-mutation integrity.
    pub abort_on_writer_panic: bool,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            log_size: 64 << 20,
            limits: Limits::default(),
            disk_limit: None,
            max_pending_logs: Some(4),
            snapshots: SnapshotPolicy::default(),
            max_concurrent_lookups: 4,
            abort_on_writer_panic: false,
        }
    }
}

/// Drop guard that immediately aborts the process if a panic unwinds out of
/// `dimedb`'s writer critical section while `abort_on_writer_panic` is enabled.
struct AbortOnPanic(bool);

impl Drop for AbortOnPanic {
    fn drop(&mut self) {
        if self.0 && std::thread::panicking() {
            std::process::abort();
        }
    }
}

/// What became of a request ID.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Lookup<R> {
    /// It was applied, with this reply, and that is on disk.
    Done(R),
    /// It was not applied, and it still can be: retrying it may apply it.
    NotYet,
    /// It was not applied, and never will be: it has expired.
    Never,
    /// It is older than the lookup window: whether it was applied is no longer
    /// on record.
    Forgotten,
}

/// Why a lookup has no answer.
#[derive(Debug)]
pub enum LookupError {
    Stopped,
    /// An ID file or log could not be read.
    Files(OpenError),
}

impl std::fmt::Display for LookupError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            LookupError::Stopped => Stopped.fmt(f),
            LookupError::Files(e) => e.fmt(f),
        }
    }
}

impl std::error::Error for LookupError {}

/// An answer to a submitted command: the caller's tag and what happened.
pub type Completion<R> = (u64, Outcome<R>);

/// The engine has stopped after a disk error, or is shutting down.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stopped;

impl std::fmt::Display for Stopped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the database has stopped")
    }
}

impl std::error::Error for Stopped {}

#[derive(Debug, Clone, Copy, Default)]
pub struct Stats {
    /// Batches written.
    pub batches: u64,
    /// Changes in those batches.
    pub changes: u64,
    /// Logs started.
    pub rotations: u64,
    /// Logs a batch had to wait for, there being no spare.
    pub inline_logs: u64,
    /// Times a share of the state has been saved, after one or more closed
    /// logs.
    pub slices: u64,
    /// Time taken by the last of those.
    pub slice_ms: u64,
    /// The size of the file it wrote.
    pub slice_bytes: u64,
    /// Passes over all the rows finished since the database was made.
    pub passes: u64,
    /// The longest a chunk of rows took to copy, while changes waited to be
    /// shown to readers.
    pub max_chunk_us: u64,
    /// Closed logs that opening would replay, as of the last share saved.
    pub replay_logs: u64,
    /// Bytes in the database's files, when last looked.
    pub disk_bytes: u64,
    /// New changes are being refused, for the disk limit.
    pub full: bool,
    /// Times the flusher waited for the housekeeper to catch up, counted when
    /// the wait starts.
    pub stalls: u64,
    /// Time spent so, counted when each wait ends.
    pub stalled_ms: u64,
    /// Where the time went in opening.
    pub open: OpenTimes,
}

/// Where outcomes go. `send` may be followed by more; `wake` says that the
/// receiver should look now, so that one wake-up can serve a whole batch.
pub trait Sink<R>: Send + Sync {
    fn send(&self, tag: u64, outcome: Outcome<R>);
    fn wake(&self);
}

impl<R: Send> Sink<R> for Sender<Completion<R>> {
    fn send(&self, tag: u64, outcome: Outcome<R>) {
        // The caller may have stopped listening.
        let _ = Sender::send(self, (tag, outcome));
    }

    fn wake(&self) {}
}

/// A channel to receive outcomes on.
pub fn completions<R: Send + 'static>() -> (Arc<dyn Sink<R>>, Receiver<Completion<R>>) {
    let (to, from) = mpsc::channel();
    (Arc::new(to), from)
}

/// A value that arrives once, for a future to wait for.
struct Slot<T>(Mutex<Awaited<T>>);

struct Awaited<T> {
    value: Option<T>,
    /// Whoever last found nothing here.
    waker: Option<Waker>,
}

impl<T> Slot<T> {
    fn new() -> Arc<Slot<T>> {
        Arc::new(Slot(Mutex::new(Awaited {
            value: None,
            waker: None,
        })))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Awaited<T>> {
        // Nothing here can be left half done.
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Leaves the value (used before returning an already-resolved `Pending`).
    fn put(&self, value: T) {
        self.lock().value = Some(value);
    }

    /// Stores `value` and takes any registered `Waker` in a single lock
    /// acquisition, then wakes outside the lock.
    fn complete(&self, value: T) {
        let waker = {
            let mut slot = self.lock();
            slot.value = Some(value);
            slot.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    fn poll(&self, context: &mut Context<'_>) -> Poll<T> {
        let mut slot = self.lock();
        match slot.value.take() {
            Some(value) => Poll::Ready(value),
            None => {
                slot.waker = Some(context.waker().clone());
                Poll::Pending
            }
        }
    }
}

/// Lightweight single-shot waiter for synchronous [`Engine::call`] and
/// [`Engine::lookup`], avoiding per-call `mpsc::channel` and `Arc<dyn Sink>`.
struct SyncSlot<R> {
    value: Mutex<Option<Outcome<R>>>,
    thread: thread::Thread,
}

impl<R> SyncSlot<R> {
    fn new() -> Arc<Self> {
        Arc::new(SyncSlot {
            value: Mutex::new(None),
            thread: thread::current(),
        })
    }

    fn complete(&self, outcome: Outcome<R>) {
        {
            let mut guard = self.value.lock().unwrap_or_else(PoisonError::into_inner);
            *guard = Some(outcome);
        }
        self.thread.unpark();
    }

    fn wait(&self) -> Outcome<R> {
        loop {
            if let Some(outcome) = self
                .value
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take()
            {
                return outcome;
            }
            thread::park();
        }
    }
}

/// The outcome of a command, to be awaited. See [`Engine::call_async`].
#[must_use = "the outcome says whether the command was applied"]
pub struct Pending<R>(Arc<Slot<Result<Outcome<R>, Stopped>>>);

impl<R> Future for Pending<R> {
    type Output = Result<Outcome<R>, Stopped>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        self.0.poll(context)
    }
}

type Found<R> = Slot<Result<Lookup<R>, LookupError>>;

/// Where a search of the files leaves its answer. Dropped without one, it says
/// that the database has stopped, so that nobody waits for ever.
struct Searcher<R>(Arc<Found<R>>);

impl<R> Drop for Searcher<R> {
    fn drop(&mut self) {
        let waker = {
            let mut slot = self.0.lock();
            slot.value.get_or_insert(Err(LookupError::Stopped));
            slot.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

type AsyncSlot<R> = Arc<Slot<Result<Outcome<R>, Stopped>>>;

/// Gets exactly one answer: a ticket that is dropped says `Unknown`.
enum Ticket<R> {
    Sink {
        tag: u64,
        to: Option<Arc<dyn Sink<R>>>,
    },
    Async(Option<AsyncSlot<R>>),
    Sync(Option<Arc<SyncSlot<R>>>),
}

impl<R> Ticket<R> {
    fn sink(tag: u64, to: Arc<dyn Sink<R>>) -> Self {
        Ticket::Sink { tag, to: Some(to) }
    }

    fn async_slot(slot: Arc<Slot<Result<Outcome<R>, Stopped>>>) -> Self {
        Ticket::Async(Some(slot))
    }

    fn sync_slot(slot: Arc<SyncSlot<R>>) -> Self {
        Ticket::Sync(Some(slot))
    }

    /// Disarms the ticket without delivering a reply (used when an immediate
    /// result is returned directly to the caller).
    fn disarm(&mut self) {
        match self {
            Ticket::Sink { to, .. } => *to = None,
            Ticket::Async(slot) => *slot = None,
            Ticket::Sync(slot) => *slot = None,
        }
    }

    /// Answers `outcome`. One-shot `Async` and `Sync` targets complete in a
    /// single lock and wake immediately (returning `None`); shared `Sink`
    /// targets return `Some(sink)` so the caller can coalesce wakes.
    fn answer(mut self, outcome: Outcome<R>) -> Option<Arc<dyn Sink<R>>> {
        match &mut self {
            Ticket::Sink { tag, to } => {
                let to = to.take();
                if let Some(to) = &to {
                    to.send(*tag, outcome);
                }
                to
            }
            Ticket::Async(slot) => {
                if let Some(slot) = slot.take() {
                    slot.complete(Ok(outcome));
                }
                None
            }
            Ticket::Sync(slot) => {
                if let Some(slot) = slot.take() {
                    slot.complete(outcome);
                }
                None
            }
        }
    }
}

impl<R> Drop for Ticket<R> {
    fn drop(&mut self) {
        match self {
            Ticket::Sink { tag, to } => {
                if let Some(to) = to.take() {
                    to.send(*tag, Outcome::Unknown);
                    to.wake();
                }
            }
            Ticket::Async(slot) => {
                if let Some(slot) = slot.take() {
                    slot.complete(Ok(Outcome::Unknown));
                }
            }
            Ticket::Sync(slot) => {
                if let Some(slot) = slot.take() {
                    slot.complete(Outcome::Unknown);
                }
            }
        }
    }
}

/// Receivers owed a wake-up.
struct Wakes<R>(Vec<Arc<dyn Sink<R>>>);

impl<R> Wakes<R> {
    fn add(&mut self, sink: Arc<dyn Sink<R>>) {
        if self.0.iter().any(|s| Arc::ptr_eq(s, &sink)) {
            return;
        }
        // Keeps the search above short when every caller has its own.
        if self.0.len() == 16 {
            self.wake();
        }
        self.0.push(sink);
    }

    fn wake(&mut self) {
        for sink in self.0.drain(..) {
            sink.wake();
        }
    }
}

/// A command to submit.
pub struct Submission<P: Program> {
    pub request_id: u128,
    pub command: P::Command,
    /// Labels the outcome.
    pub tag: u64,
    pub to: Arc<dyn Sink<P::Reply>>,
}

struct Front<P: Program> {
    writer: Writer<P, Ticket<P::Reply>>,
    /// The flusher is waiting for `work`.
    idle: bool,
    shutdown: bool,
    /// The database is being closed: start an empty log before stopping.
    close: bool,
    /// New logs asked for, for backups, and those started.
    new_logs_asked: u64,
    new_logs_done: u64,
}

struct Shared<P: Program> {
    front: Mutex<Front<P>>,
    /// There is a batch to store, or it is time to stop.
    work: Condvar,
    /// The flusher took the batch, so there is room again.
    room: Condvar,
    published: AtomicPublisher<P>,
    limits: Limits,
    /// Highest sequence number already flushed to disk and published to readers.
    flushed_seq: AtomicU64,
    stopped: AtomicBool,
    abort_on_writer_panic: bool,
    house: Mutex<House>,
    /// There is a new log, or it is time to stop.
    chores: Condvar,
    /// The housekeeper has dealt with a log, or will deal with no more.
    caught_up: Condvar,
    stalls: AtomicU64,
    stalled_ms: AtomicU64,
    batches: AtomicU64,
    changes: AtomicU64,
    rotations: AtomicU64,
    inline_logs: AtomicU64,
    slices: AtomicU64,
    slice_ms: AtomicU64,
    slice_bytes: AtomicU64,
    passes: AtomicU64,
    max_chunk_us: AtomicU64,
    replay_logs: AtomicU64,
    disk_bytes: AtomicU64,
    full: AtomicBool,
    /// What became of a request ID made since this is on record.
    kept_from: AtomicU64,
    open: OpenTimes,
    /// Shared `(oldest, newest)` range cache for `ids-*` files.
    id_cache: Arc<RwLock<store::IdFileCache>>,
    /// Searches the files for a request ID (returning full `Recorded` entry).
    find_recorded: FindRecorded<P>,
    /// Bounded worker pool for [`Engine::lookup_async`] file searches.
    lookup_pool: Mutex<LookupPool<P>>,
    lookup_work: Condvar,
    /// Live change-feed subscribers, guarded by `has_subscribers` for zero
    /// overhead when unused.
    has_subscribers: AtomicBool,
    subscribers: Mutex<Vec<SyncSender<Arc<ShipBatch>>>>,
    /// Live replication shippers, guarded by `has_shippers` for zero overhead
    /// when unused.
    has_shippers: AtomicBool,
    shippers: Mutex<Vec<SyncSender<Arc<ShipBatch>>>>,
    /// Backfills committed events from log files for `subscribe_from`.
    read_feed_from: ReadFeed<P>,
    /// Reads raw committed WAL batches from log files for `LogShipper::backfill`.
    read_raw_batches: ReadRawBatches,
}

struct LookupJob<P: Program> {
    request_id: u128,
    /// `Some(outcome)` for expired-key search after writer confirmation;
    /// `None` for off-lock cold Bloom filter disk search.
    outcome: Option<Outcome<P::Reply>>,
    searcher: Searcher<P::Reply>,
}

struct LookupPool<P: Program> {
    max_workers: usize,
    max_queue: usize,
    workers: usize,
    idle_workers: usize,
    closed: bool,
    queue: VecDeque<LookupJob<P>>,
}

type FindRecorded<P> = Box<
    dyn Fn(u128) -> Result<Option<store::Recorded<<P as Program>::Reply>>, OpenError> + Send + Sync,
>;

type ReadFeed<P> = Box<dyn Fn(u64) -> Result<Vec<ChangeEvent<P>>, OpenError> + Send + Sync>;

type ReadRawBatches = Arc<dyn Fn(u64) -> Result<Vec<ShipBatch>, OpenError> + Send + Sync>;

/// What the housekeeper is told.
struct House {
    /// The generation of the log being written.
    generation: u64,
    /// The newest generation the housekeeper has dealt with: every log before
    /// it has its ID file, and its share of the state saved.
    handled: u64,
    shutdown: bool,
    /// Before stopping, write the whole state before the log `generation`.
    whole: bool,
    /// Backups to make, before anything else.
    backups: Vec<BackupJob>,
    /// The housekeeper has stopped, and makes no more.
    gone: bool,
}

/// A backup for the housekeeper to make.
struct BackupJob {
    to: FileDir,
    answer: Sender<Result<Copied, OpenError>>,
}

/// Why a backup was not made.
#[derive(Debug)]
pub enum BackupError {
    Stopped,
    /// The files could not be read or written, or the place for the copy is
    /// taken.
    Files(OpenError),
}

impl std::fmt::Display for BackupError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            BackupError::Stopped => Stopped.fmt(f),
            BackupError::Files(e) => e.fmt(f),
        }
    }
}

impl std::error::Error for BackupError {}

impl From<Stopped> for BackupError {
    fn from(_: Stopped) -> Self {
        BackupError::Stopped
    }
}

impl From<io::Error> for BackupError {
    fn from(e: io::Error) -> Self {
        BackupError::Files(e.into())
    }
}

pub struct Engine<P: Program> {
    shared: Arc<Shared<P>>,
    flusher: Option<JoinHandle<()>>,
    housekeeper: Option<JoinHandle<()>>,
}

impl<P: Program> Engine<P> {
    /// Opens the database in `dir`, creating it if needed.
    pub fn open(dir: &Path, options: Options) -> Result<Engine<P>, OpenError> {
        Engine::start_with_scope(FileDir::open(dir)?, options, None)
    }

    /// Opens the database in `dir` with an active per-thread schema scope
    /// (used by `DynamicEngine`).
    #[doc(hidden)]
    pub fn open_with_scope(
        dir: &Path,
        options: Options,
        scope: Option<store::ScopeEnter>,
    ) -> Result<Engine<P>, OpenError> {
        Engine::start_with_scope(FileDir::open(dir)?, options, scope)
    }

    pub fn start<D>(dir: D, options: Options) -> Result<Engine<P>, OpenError>
    where
        D: Dir + Clone + Send + Sync + 'static,
        D::File: Send,
    {
        Engine::start_with_scope(dir, options, None)
    }

    #[doc(hidden)]
    pub fn start_with_scope<D>(
        dir: D,
        options: Options,
        scope: Option<store::ScopeEnter>,
    ) -> Result<Engine<P>, OpenError>
    where
        D: Dir + Clone + Send + Sync + 'static,
        D::File: Send,
    {
        let _open_scope = scope.as_ref().map(|f| f());
        let core::Opened {
            mut writer,
            publisher,
            store,
        } = core::open_with_scope(
            dir.clone(),
            options.log_size,
            options.limits,
            Faults::default(),
            scope.clone(),
        )?;
        let initial_used = store::disk_use(&dir)?;
        let initial_full = options
            .disk_limit
            .is_some_and(|limit| initial_used.saturating_add(options.log_size) > limit);
        writer.set_full(initial_full);
        // `Engine` always publishes via `Batch::take_snapshot`, so accumulating
        // delta `batch.changes` is unnecessary work on every write.
        writer.set_capture_changes(false);
        let id_cache = store.id_cache();
        let initial_seq = publisher.seq();
        let shared = Arc::new(Shared {
            front: Mutex::new(Front {
                writer,
                idle: false,
                shutdown: false,
                close: false,
                new_logs_asked: 0,
                new_logs_done: 0,
            }),
            work: Condvar::new(),
            room: Condvar::new(),
            published: AtomicPublisher::from_publisher(publisher),
            limits: options.limits,
            flushed_seq: AtomicU64::new(initial_seq),
            stopped: AtomicBool::new(false),
            abort_on_writer_panic: options.abort_on_writer_panic,
            house: Mutex::new(House {
                generation: store.generation(),
                handled: 0,
                shutdown: false,
                whole: false,
                backups: Vec::new(),
                gone: false,
            }),
            chores: Condvar::new(),
            caught_up: Condvar::new(),
            stalls: AtomicU64::new(0),
            stalled_ms: AtomicU64::new(0),
            batches: AtomicU64::new(0),
            changes: AtomicU64::new(0),
            rotations: AtomicU64::new(0),
            inline_logs: AtomicU64::new(store.inline_logs()),
            slices: AtomicU64::new(0),
            slice_ms: AtomicU64::new(0),
            slice_bytes: AtomicU64::new(0),
            passes: AtomicU64::new(0),
            max_chunk_us: AtomicU64::new(0),
            replay_logs: AtomicU64::new(0),
            disk_bytes: AtomicU64::new(initial_used),
            full: AtomicBool::new(initial_full),
            kept_from: AtomicU64::new(store.kept_from()),
            open: store.open_times(),
            id_cache: id_cache.clone(),
            find_recorded: {
                let dir = dir.clone();
                let scope = scope.clone();
                Box::new(move |id| {
                    let _g = scope.as_ref().map(|f| f());
                    store::find_recorded_with_cache::<P, D>(
                        &dir,
                        id,
                        Faults::default(),
                        Some(&id_cache),
                    )
                })
            },
            lookup_pool: Mutex::new(LookupPool {
                max_workers: options.max_concurrent_lookups.max(1),
                max_queue: options.limits.max_waiters.clamp(256, 4096),
                workers: 0,
                idle_workers: 0,
                closed: false,
                queue: VecDeque::new(),
            }),
            lookup_work: Condvar::new(),
            has_subscribers: AtomicBool::new(false),
            subscribers: Mutex::new(Vec::new()),
            has_shippers: AtomicBool::new(false),
            shippers: Mutex::new(Vec::new()),
            read_feed_from: {
                let dir = dir.clone();
                let scope = scope.clone();
                Box::new(move |from_seq| {
                    let _g = scope.as_ref().map(|f| f());
                    feed::read_feed::<P, D>(&dir, from_seq)
                })
            },
            read_raw_batches: {
                let dir = dir.clone();
                Arc::new(move |from_seq| feed::read_raw_batches(&dir, from_seq))
            },
        });
        let housekeeper = {
            let shared = shared.clone();
            let scope = scope.clone();
            thread::Builder::new()
                .name("dimedb-house".into())
                .spawn(move || {
                    let _g = scope.as_ref().map(|f| f());
                    house_loop(dir, shared, options);
                })?
        };
        let flusher = {
            let shared = shared.clone();
            let scope = scope.clone();
            thread::Builder::new()
                .name("dimedb-flush".into())
                .spawn(move || {
                    let _g = scope.as_ref().map(|f| f());
                    flush_loop(store, shared, options.max_pending_logs);
                })?
        };
        Ok(Engine {
            shared,
            flusher: Some(flusher),
            housekeeper: Some(housekeeper),
        })
    }

    /// Judges a command and queues its changes. Exactly one outcome arrives on
    /// `to`, labelled `tag`, unless this returns an error, in which case none
    /// does. One thread can have any number of commands outstanding; this
    /// blocks only when a batch is full, until the flusher takes it, which can
    /// include a wait for the housekeeper ([`Options::max_pending_logs`]).
    pub fn submit(
        &self,
        request_id: u128,
        command: P::Command,
        tag: u64,
        to: Arc<dyn Sink<P::Reply>>,
    ) -> Result<(), Stopped> {
        self.submit_one(request_id, command, Ticket::sink(tag, to))
    }

    fn submit_one(
        &self,
        request_id: u128,
        command: P::Command,
        mut ticket: Ticket<P::Reply>,
    ) -> Result<(), Stopped> {
        let shared = &*self.shared;
        if shared.stopped.load(Ordering::Acquire) {
            ticket.disarm();
            return Err(Stopped);
        }
        // Encode and hash the command BEFORE acquiring the global writer mutex.
        let command_hash = core::hash_command(&command);
        let now = now_ms();
        let front = match shared.front.lock() {
            Ok(f) => f,
            Err(_) => {
                ticket.disarm();
                return Err(Stopped);
            }
        };
        if front.shutdown || shared.stopped.load(Ordering::Acquire) {
            ticket.disarm();
            return Err(Stopped);
        }
        self.submit_locked(
            front,
            now,
            std::iter::once((request_id, command, command_hash, ticket)),
        )
    }

    /// Submits commands in order, for less than submitting each by itself. On
    /// success the list is left empty. On an error it is left as it was, and
    /// nothing in it was submitted.
    pub fn submit_all(&self, submissions: &mut Vec<Submission<P>>) -> Result<(), Stopped> {
        let shared = &*self.shared;
        if shared.stopped.load(Ordering::Acquire) {
            return Err(Stopped);
        }
        // Precompute all command hashes off the global writer mutex.
        let hashes: Vec<u128> = submissions
            .iter()
            .map(|s| core::hash_command(&s.command))
            .collect();
        let now = now_ms();
        let front = shared.front.lock().map_err(|_| Stopped)?;
        if front.shutdown || shared.stopped.load(Ordering::Acquire) {
            return Err(Stopped);
        }
        let items = submissions
            .drain(..)
            .zip(hashes)
            .map(|(s, h)| (s.request_id, s.command, h, Ticket::sink(s.tag, s.to)));
        self.submit_locked(front, now, items)
    }

    fn submit_locked<'a>(
        &'a self,
        mut front: std::sync::MutexGuard<'a, Front<P>>,
        now: u64,
        mut rest: impl Iterator<Item = (u128, P::Command, u128, Ticket<P::Reply>)>,
    ) -> Result<(), Stopped> {
        let shared = &*self.shared;
        let _abort_guard = AbortOnPanic(shared.abort_on_writer_panic);
        let mut immediate = Vec::new();
        while let Some((request_id, command, command_hash, mut ticket)) = rest.next() {
            let mut cold = core::ColdResolution::Unchecked;
            loop {
                if front.shutdown || shared.stopped.load(Ordering::Acquire) {
                    drop(front);
                    // Dropped tickets answer `Outcome::Unknown` for already-drained items.
                    drop(ticket);
                    for (_, _, _, t) in rest {
                        drop(t);
                    }
                    return Ok(());
                }
                let flushed = shared.flushed_seq.load(Ordering::Acquire);
                match front.writer.submit_with_flushed_nonblocking(
                    ticket,
                    request_id,
                    &command,
                    command_hash,
                    now,
                    flushed,
                    cold,
                ) {
                    Ok(core::SubmitNonblocking::Queued) => break,
                    Ok(core::SubmitNonblocking::Immediate(t, outcome)) => {
                        immediate.push((t, outcome));
                        break;
                    }
                    Ok(core::SubmitNonblocking::ColdCheck(back, epoch)) => {
                        ticket = back;
                        // Release the global writer lock before touching disk.
                        if front.idle && front.writer.has_batch() {
                            front.idle = false;
                            drop(front);
                            shared.work.notify_one();
                        } else {
                            drop(front);
                        }
                        cold = match (shared.find_recorded)(request_id) {
                            Ok(Some(rec)) => core::ColdResolution::Found(rec),
                            Ok(None) => core::ColdResolution::Absent(epoch),
                            Err(_) => core::ColdResolution::IoError,
                        };
                        match shared.front.lock() {
                            Ok(f) => front = f,
                            Err(_) => {
                                drop(ticket);
                                for (_, _, _, t) in rest {
                                    drop(t);
                                }
                                return Ok(());
                            }
                        }
                    }
                    Err(back) => {
                        ticket = back;
                        cold = core::ColdResolution::Unchecked;
                        if front.idle {
                            front.idle = false;
                            shared.work.notify_one();
                        }
                        match shared.room.wait(front) {
                            Ok(f) => front = f,
                            Err(_) => {
                                // Judging panicked in another thread. Dropped tickets
                                // answer that the outcome is unknown.
                                for (_, _, _, t) in rest {
                                    drop(t);
                                }
                                return Ok(());
                            }
                        }
                    }
                }
            }
        }
        let wake_flusher = front.idle && front.writer.has_batch();
        if wake_flusher {
            // Cleared here, so that others do not wake the flusher as well.
            front.idle = false;
        }
        drop(front);
        if wake_flusher {
            shared.work.notify_one();
        }
        if !immediate.is_empty() {
            let mut wakes = Wakes(Vec::new());
            for (ticket, outcome) in immediate {
                if let Some(sink) = ticket.answer(outcome) {
                    wakes.add(sink);
                }
            }
            wakes.wake();
        }
        Ok(())
    }

    /// The disk has failed, so nothing more is accepted.
    pub fn is_stopped(&self) -> bool {
        self.shared.stopped.load(Ordering::Acquire)
    }

    /// Submits a command and waits for its outcome.
    pub fn call(
        &self,
        request_id: u128,
        command: P::Command,
    ) -> Result<Outcome<P::Reply>, Stopped> {
        let slot = SyncSlot::new();
        self.submit_one(request_id, command, Ticket::sync_slot(slot.clone()))?;
        Ok(slot.wait())
    }

    /// Submits a command, and returns its outcome to be awaited, on any async
    /// runtime or none.
    ///
    /// The command is submitted before this returns: dropping the future does
    /// not withdraw it, and awaiting several submits nothing new. Like
    /// [`Engine::submit`], this can block the calling thread while a batch is
    /// full, until the flusher takes it: as long as a flush takes, or longer
    /// while it waits for the housekeeper ([`Options::max_pending_logs`]).
    pub fn call_async(&self, request_id: u128, command: P::Command) -> Pending<P::Reply> {
        let slot = Slot::new();
        if let Err(stopped) = self.submit_one(request_id, command, Ticket::async_slot(slot.clone()))
        {
            slot.put(Err(stopped));
        }
        Pending(slot)
    }

    /// What became of a request ID. Waits for the batch being gathered to be
    /// stored. An ID that has expired is searched for in the files, which
    /// takes a while: every log is read, and the ID files whose time it falls
    /// in.
    pub fn lookup(&self, request_id: u128) -> Result<Lookup<P::Reply>, LookupError> {
        lookup(&self.shared, request_id)
    }

    /// [`Engine::lookup`], to be awaited. File searches run on a bounded pool
    /// of at most [`Options::max_concurrent_lookups`] worker threads.
    pub async fn lookup_async(&self, request_id: u128) -> Result<Lookup<P::Reply>, LookupError> {
        lookup_async(&self.shared, request_id).await
    }

    /// A handle for lookups from other threads.
    pub fn lookups(&self) -> Lookups<P> {
        Lookups(self.shared.clone())
    }

    /// Copies the database, while it runs, to the directory `to`, which must not
    /// exist. The copy holds everything acknowledged before this was called,
    /// and perhaps some of what came after: open it as a database of its own.
    ///
    /// It is made in `<to>.partial` and renamed to `to` once it is sure to last.
    /// A copy cut short by a crash is left there, and stops the next backup
    /// until it is removed. Any other failure removes it.
    ///
    /// Starts a new log first. While the copy is made no state is saved, which
    /// can hold up writers ([`Options::max_pending_logs`]). The copy is about
    /// as large as the database's files, with one log, the last, written as
    /// holes.
    pub fn backup(&self, to: &Path) -> Result<Copied, BackupError> {
        if self.is_stopped() {
            return Err(BackupError::Stopped);
        }
        let taken = |path: &Path, why: &str| {
            let why = format!("{} {why}", path.display());
            Err(BackupError::Files(
                io::Error::new(io::ErrorKind::AlreadyExists, why).into(),
            ))
        };
        let Some(name) = to.file_name() else {
            return taken(to, "cannot be made into a backup");
        };
        let mut partial = name.to_os_string();
        partial.push(".partial");
        let partial = to.with_file_name(partial);
        if to.exists() {
            return taken(to, "exists already");
        }
        if let Some(parent) = partial.parent()
            && !parent.as_os_str().is_empty()
            && !parent.exists()
        {
            use std::os::unix::fs::DirBuilderExt;
            std::fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(parent)?;
        }
        // Claim `&partial` atomically so two concurrent backups to the same
        // path cannot race and delete each other's in-progress directory.
        {
            use std::os::unix::fs::DirBuilderExt;
            if let Err(e) = std::fs::DirBuilder::new()
                .recursive(false)
                .mode(0o700)
                .create(&partial)
            {
                if e.kind() == io::ErrorKind::AlreadyExists {
                    return taken(
                        &partial,
                        "exists: a backup is in progress or was cut short there, so remove it",
                    );
                }
                return Err(e.into());
            }
        }
        let dest = match FileDir::open(&partial) {
            Ok(dest) => dest,
            Err(e) => {
                let _ = std::fs::remove_dir_all(&partial);
                return Err(e.into());
            }
        };
        let copied = match self.new_log() {
            Ok(()) => self.copy_to(dest),
            Err(stopped) => Err(stopped.into()),
        };
        let finished = copied.and_then(|copied| -> Result<Copied, BackupError> {
            std::fs::rename(&partial, to)?;
            crate::disk::sync_parent(to)?;
            Ok(copied)
        });
        if finished.is_err() && partial.exists() {
            let _ = std::fs::remove_dir_all(&partial);
        }
        finished
    }

    /// Has the flusher start a new log, after everything accepted so far.
    fn new_log(&self) -> Result<(), Stopped> {
        let shared = &*self.shared;
        let mut front = shared.front.lock().map_err(|_| Stopped)?;
        front.new_logs_asked += 1;
        let asked = front.new_logs_asked;
        if front.idle {
            front.idle = false;
            shared.work.notify_one();
        }
        while front.new_logs_done < asked && !self.is_stopped() {
            front = shared.room.wait(front).map_err(|_| Stopped)?;
        }
        if self.is_stopped() {
            return Err(Stopped);
        }
        Ok(())
    }

    /// Has the housekeeper copy the files to `to`, up to the log being written.
    fn copy_to(&self, to: FileDir) -> Result<Copied, BackupError> {
        let (answer, answered) = mpsc::channel();
        {
            let mut house = self.shared.house.lock().map_err(|_| Stopped)?;
            if house.gone {
                return Err(BackupError::Stopped);
            }
            house.backups.push(BackupJob { to, answer });
        }
        self.shared.chores.notify_one();
        match answered.recv() {
            Ok(copied) => copied.map_err(BackupError::Files),
            Err(_) => Err(BackupError::Stopped),
        }
    }

    /// Stores everything accepted, then starts an empty log and writes the whole
    /// state before it to a file. The next open loads that file (and,
    /// with a retry window, the ID files still needed) and replays nothing, and
    /// a later version of the program can open it. Waits for a step in
    /// progress. `Err` if the disk failed, now or earlier: what was
    /// acknowledged is kept, but the database may not be ready for a later
    /// version. Open it with this one and close it again.
    ///
    /// Dropping the engine stops it too, without any of that.
    pub fn close(mut self) -> Result<(), Stopped> {
        self.stop(true);
        if self.is_stopped() {
            Err(Stopped)
        } else {
            Ok(())
        }
    }

    /// Stores everything already accepted and stops the threads, which a second
    /// call finds done.
    fn stop(&mut self, close: bool) {
        if let Some(flusher) = self.flusher.take() {
            {
                let mut front = self
                    .shared
                    .front
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                front.shutdown = true;
                front.close = close;
            }
            self.shared.work.notify_one();
            self.shared.room.notify_all();
            if flusher.join().is_err() {
                self.shared.stopped.store(true, Ordering::Release);
            }
        }
        if let Some(housekeeper) = self.housekeeper.take() {
            {
                let mut house = self
                    .shared
                    .house
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                house.shutdown = true;
                house.whole = close && !self.is_stopped();
            }
            self.shared.chores.notify_one();
            if housekeeper.join().is_err() {
                self.shared.stopped.store(true, Ordering::Release);
            }
        }
        {
            let mut pool = self
                .shared
                .lookup_pool
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            pool.closed = true;
            pool.queue.clear();
        }
        self.shared.lookup_work.notify_all();
    }

    /// Reads the state as it is on disk. Lock-free: long closures do not delay
    /// publishing or write replies.
    pub fn read<R>(&self, f: impl FnOnce(&P::State) -> R) -> R {
        let published = self.shared.published.load();
        f(&published.state)
    }

    /// The last sequence number committed and visible to readers.
    pub fn published_seq(&self) -> u64 {
        self.shared.published.seq()
    }

    /// Captures a wait-free, immutable point-in-time [`Snapshot`] of the
    /// published state. Share one snapshot across many
    /// [`Engine::fork_branch_from_snapshot`] calls so bulk-forked branches pin a
    /// single base epoch.
    pub fn snapshot(&self) -> Arc<Snapshot<P>> {
        self.shared.published.snapshot()
    }

    /// Forks an ephemeral Copy-on-Write [`Branch`] over the current published
    /// state in O(1) time without blocking or disturbing the live writer.
    pub fn fork_branch(&self) -> Branch<P> {
        self.fork_branch_with_options(BranchOptions::default())
    }

    /// Like [`Engine::fork_branch`], with explicit [`BranchOptions`].
    pub fn fork_branch_with_options(&self, options: BranchOptions) -> Branch<P> {
        let snap = self.snapshot();
        self.fork_branch_from_snapshot(&snap, options)
    }

    /// Forks an ephemeral Copy-on-Write [`Branch`] from a previously captured
    /// [`Snapshot`].
    pub fn fork_branch_from_snapshot(
        &self,
        snap: &Snapshot<P>,
        options: BranchOptions,
    ) -> Branch<P> {
        let base_lookup = make_base_id_lookup(&self.shared);
        Branch::from_snapshot(snap, self.shared.limits, Some(base_lookup), options)
    }

    /// Hot-swaps the rule evaluator used for incoming commands without
    /// restarting the database or reloading state. Pass `None` to restore
    /// the compiled [`Program::check`].
    pub fn set_checker(&self, checker: Option<core::Checker<P>>) -> Result<(), Stopped> {
        if self.is_stopped() {
            return Err(Stopped);
        }
        let mut front = self.shared.front.lock().map_err(|_| Stopped)?;
        front.writer.set_checker(checker);
        Ok(())
    }

    /// Subscribes to the live change feed of committed transactions.
    /// Every event delivered is already flushed to disk.
    pub fn subscribe(&self) -> FeedSubscription<P> {
        let (tx, sub) = FeedSubscription::channel();
        let mut subs = self
            .shared
            .subscribers
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        subs.push(tx);
        self.shared.has_subscribers.store(true, Ordering::Release);
        sub
    }

    /// Subscribes to the change feed starting at `from_seq`, backfilling any
    /// committed events still in the logs before streaming live events.
    pub fn subscribe_from(&self, from_seq: u64) -> Result<FeedSubscription<P>, OpenError> {
        let (tx, sub) = FeedSubscription::channel();
        // Register live channel before reading logs so no event committed in
        // between can be missed; `FeedSubscription` drains `backlog` first and
        // deduplicates any overlap by `seq`.
        {
            let mut subs = self
                .shared
                .subscribers
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            subs.push(tx);
            self.shared.has_subscribers.store(true, Ordering::Release);
        }
        let backlog = (self.shared.read_feed_from)(from_seq)?;
        Ok(sub.with_backlog(backlog))
    }

    /// Attaches an in-process receiver for raw committed WAL batches.
    pub fn attach_shipper(&self) -> BatchReceiver {
        attach_shipper_shared(&self.shared)
    }

    /// Returns a cloneable, transport-agnostic [`LogShipper`] handle for
    /// external log-shipping crates such as `dimedb-replication`.
    pub fn log_shipper(&self) -> LogShipper {
        let shared = self.shared.clone();
        let subscribe = Arc::new(move || attach_shipper_shared(&shared));
        let backfill = self.shared.read_raw_batches.clone();
        LogShipper::new(subscribe, backfill)
    }

    pub fn stats(&self) -> Stats {
        Stats {
            batches: self.shared.batches.load(Ordering::Relaxed),
            changes: self.shared.changes.load(Ordering::Relaxed),
            rotations: self.shared.rotations.load(Ordering::Relaxed),
            inline_logs: self.shared.inline_logs.load(Ordering::Relaxed),
            slices: self.shared.slices.load(Ordering::Relaxed),
            slice_ms: self.shared.slice_ms.load(Ordering::Relaxed),
            slice_bytes: self.shared.slice_bytes.load(Ordering::Relaxed),
            passes: self.shared.passes.load(Ordering::Relaxed),
            max_chunk_us: self.shared.max_chunk_us.load(Ordering::Relaxed),
            replay_logs: self.shared.replay_logs.load(Ordering::Relaxed),
            disk_bytes: self.shared.disk_bytes.load(Ordering::Relaxed),
            full: self.shared.full.load(Ordering::Relaxed),
            stalls: self.shared.stalls.load(Ordering::Relaxed),
            stalled_ms: self.shared.stalled_ms.load(Ordering::Relaxed),
            open: self.shared.open,
        }
    }
}

/// Looks request IDs up, from any thread, for as long as the engine is open.
pub struct Lookups<P: Program>(Arc<Shared<P>>);

impl<P: Program> Clone for Lookups<P> {
    fn clone(&self) -> Self {
        Lookups(self.0.clone())
    }
}

impl<P: Program> Lookups<P> {
    /// As [`Engine::lookup`].
    pub fn lookup(&self, request_id: u128) -> Result<Lookup<P::Reply>, LookupError> {
        lookup(&self.0, request_id)
    }

    /// As [`Engine::lookup_async`].
    pub async fn lookup_async(&self, request_id: u128) -> Result<Lookup<P::Reply>, LookupError> {
        lookup_async(&self.0, request_id).await
    }
}

fn make_base_id_lookup<P: Program>(shared: &Arc<Shared<P>>) -> BaseIdLookup<P::Reply> {
    let weak: Weak<Shared<P>> = Arc::downgrade(shared);
    Arc::new(move |request_id: u128| {
        let Some(shared) = weak.upgrade() else {
            return Err(LookupError::Stopped);
        };
        if shared.stopped.load(Ordering::Acquire) {
            return Err(LookupError::Stopped);
        }
        let mem = {
            let front = shared.front.lock().map_err(|_| LookupError::Stopped)?;
            match front.writer.ids().lookup_memory(request_id) {
                store::MemoryLookup::Found(rec) => Some(Some(rec.clone())),
                store::MemoryLookup::ColdHit => None,
                store::MemoryLookup::Absent => Some(None),
            }
        };
        if let Some(found) = mem {
            return Ok(found);
        }
        (shared.find_recorded)(request_id).map_err(LookupError::Files)
    })
}

fn lookup<P: Program>(
    shared: &Shared<P>,
    request_id: u128,
) -> Result<Lookup<P::Reply>, LookupError> {
    let slot = SyncSlot::new();
    match ask(shared, request_id, Ticket::sync_slot(slot.clone()), true)? {
        Ask::Flushed(reply) => return Ok(Lookup::Done(reply)),
        Ask::NotYet => return Ok(Lookup::NotYet),
        Ask::ColdCheck => return conclude_cold(shared, request_id),
        Ask::Queued => {}
    }
    let outcome = slot.wait();
    conclude(shared, request_id, outcome)
}

fn conclude_cold<P: Program>(
    shared: &Shared<P>,
    request_id: u128,
) -> Result<Lookup<P::Reply>, LookupError> {
    if let Some(rec) = (shared.find_recorded)(request_id).map_err(LookupError::Files)? {
        return Ok(Lookup::Done(rec.reply));
    }
    // Bloom false positive or concurrently pruned bucket: re-check without
    // cold disk search so expiry / NotYet semantics match exactly.
    let slot = SyncSlot::new();
    match ask(shared, request_id, Ticket::sync_slot(slot.clone()), false)? {
        Ask::Flushed(reply) => Ok(Lookup::Done(reply)),
        Ask::NotYet => Ok(Lookup::NotYet),
        Ask::ColdCheck => unreachable!("allow_cold is false"),
        Ask::Queued => {
            let outcome = slot.wait();
            conclude(shared, request_id, outcome)
        }
    }
}

async fn lookup_async<P: Program>(
    shared: &Arc<Shared<P>>,
    request_id: u128,
) -> Result<Lookup<P::Reply>, LookupError> {
    let slot = Slot::new();
    let job_outcome = match ask(shared, request_id, Ticket::async_slot(slot.clone()), true)? {
        Ask::Flushed(reply) => return Ok(Lookup::Done(reply)),
        Ask::NotYet => return Ok(Lookup::NotYet),
        Ask::ColdCheck => None,
        Ask::Queued => {
            let outcome = Pending(slot).await.map_err(|_| LookupError::Stopped)?;
            if outcome != Outcome::KeyExpired {
                return conclude(shared, request_id, outcome);
            }
            Some(outcome)
        }
    };
    // Searching reads files, which an async runtime's threads should not wait
    // for. Dispatch onto a bounded worker pool to prevent unbounded thread
    // creation under concurrent lookups.
    let found = Slot::new();
    let searcher = Searcher(found.clone());
    {
        let mut pool = shared
            .lookup_pool
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if pool.closed {
            return Err(LookupError::Stopped);
        }
        if pool.queue.len() >= pool.max_queue {
            return Err(LookupError::Files(OpenError::Io(io::Error::new(
                io::ErrorKind::WouldBlock,
                "too many concurrent expired-key file lookups",
            ))));
        }
        pool.queue.push_back(LookupJob {
            request_id,
            outcome: job_outcome,
            searcher,
        });
        if pool.idle_workers == 0 && pool.workers < pool.max_workers {
            pool.workers += 1;
            let shared_worker = shared.clone();
            if let Err(e) = thread::Builder::new()
                .name("dimedb-lookup".into())
                .spawn(move || lookup_worker_loop(shared_worker))
            {
                pool.workers -= 1;
                if pool.workers == 0 {
                    // No worker can drain the job we just pushed.
                    pool.queue.pop_back();
                    return Err(LookupError::Files(e.into()));
                }
            }
        }
    }
    shared.lookup_work.notify_one();
    std::future::poll_fn(|context| found.poll(context)).await
}

struct LookupWorkerGuard<P: Program>(Arc<Shared<P>>);

impl<P: Program> Drop for LookupWorkerGuard<P> {
    fn drop(&mut self) {
        let mut pool = self
            .0
            .lookup_pool
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        pool.workers = pool.workers.saturating_sub(1);
    }
}

fn lookup_worker_loop<P: Program>(shared: Arc<Shared<P>>) {
    let _guard = LookupWorkerGuard(shared.clone());
    loop {
        let job = {
            let mut pool = shared
                .lookup_pool
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            loop {
                if let Some(job) = pool.queue.pop_front() {
                    break job;
                }
                if pool.closed {
                    return;
                }
                pool.idle_workers += 1;
                let (next_pool, wait) = shared
                    .lookup_work
                    .wait_timeout(pool, Duration::from_secs(5))
                    .unwrap_or_else(PoisonError::into_inner);
                pool = next_pool;
                pool.idle_workers = pool.idle_workers.saturating_sub(1);
                if wait.timed_out() && pool.queue.is_empty() {
                    return;
                }
            }
        };
        let answer = match job.outcome {
            Some(outcome) => conclude(&shared, job.request_id, outcome),
            None => conclude_cold(&shared, job.request_id),
        };
        job.searcher.0.put(answer);
    }
}

enum Ask<R> {
    Queued,
    Flushed(R),
    NotYet,
    ColdCheck,
}

/// Asks the writer about a request ID.
fn ask<P: Program>(
    shared: &Shared<P>,
    request_id: u128,
    mut ticket: Ticket<P::Reply>,
    allow_cold: bool,
) -> Result<Ask<P::Reply>, LookupError> {
    if shared.stopped.load(Ordering::Acquire) {
        ticket.disarm();
        return Err(LookupError::Stopped);
    }
    let now = now_ms();
    let mut front = match shared.front.lock() {
        Ok(f) => f,
        Err(_) => {
            ticket.disarm();
            return Err(LookupError::Stopped);
        }
    };
    loop {
        if front.shutdown || shared.stopped.load(Ordering::Acquire) {
            ticket.disarm();
            return Err(LookupError::Stopped);
        }
        let flushed = shared.flushed_seq.load(Ordering::Acquire);
        match front
            .writer
            .find_with_flushed_nonblocking(ticket, request_id, now, flushed, allow_cold)
        {
            Ok(core::FindNonblocking::Result(core::FindResult::Queued)) => break,
            Ok(core::FindNonblocking::Result(core::FindResult::Flushed(mut unused, reply))) => {
                unused.disarm();
                return Ok(Ask::Flushed(reply));
            }
            Ok(core::FindNonblocking::Result(core::FindResult::NotYet(mut unused))) => {
                unused.disarm();
                return Ok(Ask::NotYet);
            }
            Ok(core::FindNonblocking::ColdCheck(mut unused)) => {
                unused.disarm();
                return Ok(Ask::ColdCheck);
            }
            Err(back) => {
                ticket = back;
                if front.idle {
                    front.idle = false;
                    shared.work.notify_one();
                }
                front = match shared.room.wait(front) {
                    Ok(f) => f,
                    Err(_) => {
                        ticket.disarm();
                        return Err(LookupError::Stopped);
                    }
                };
            }
        }
    }
    let dying_ids = if front.writer.has_dying_ids() {
        front.writer.take_dying_ids()
    } else {
        Vec::new()
    };
    if front.idle && front.writer.has_batch() {
        front.idle = false;
        drop(front);
        shared.work.notify_one();
    } else {
        drop(front);
    }
    drop(dying_ids);
    Ok(Ask::Queued)
}

/// What the writer's answer about a request ID comes to. For one that has
/// expired, this searches the files.
fn conclude<P: Program>(
    shared: &Shared<P>,
    request_id: u128,
    outcome: Outcome<P::Reply>,
) -> Result<Lookup<P::Reply>, LookupError> {
    match outcome {
        Outcome::Done(reply) => Ok(Lookup::Done(reply)),
        Outcome::KeyExpired => {
            // Everything accepted before is on disk, and nothing more with this
            // ID can be.
            if let Some(rec) = (shared.find_recorded)(request_id).map_err(LookupError::Files)? {
                return Ok(Lookup::Done(rec.reply));
            }
            // Read after the search: whatever it missed was removed for being
            // older than this.
            let kept_from = shared.kept_from.load(Ordering::SeqCst);
            Ok(if key_time(request_id) >= kept_from {
                Lookup::Never
            } else {
                Lookup::Forgotten
            })
        }
        _ => Err(LookupError::Stopped),
    }
}

impl<P: Program> Drop for Engine<P> {
    /// Stores everything already accepted, then stops. A step being made
    /// is finished first. See [`Engine::close`] for what a new version of the
    /// program needs.
    fn drop(&mut self) {
        self.stop(false);
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// Lets go of a flusher that is waiting for the housekeeper when it will do no
/// more, however it ends.
struct Leaving<'a, P: Program>(&'a Shared<P>);

impl<P: Program> Drop for Leaving<'_, P> {
    fn drop(&mut self) {
        if thread::panicking() {
            self.0.stopped.store(true, Ordering::Release);
        }
        // Held so that the flusher cannot be between looking and waiting.
        let mut house = self.0.house.lock().unwrap_or_else(PoisonError::into_inner);
        // Dropped, they answer that the database has stopped.
        house.backups.clear();
        house.gone = true;
        self.0.caught_up.notify_all();
    }
}

/// Keeps a spare log ready, saves the state a share at a time and removes what
/// that makes unnecessary. Looks once at the start, then whenever there is a new
/// log.
fn house_loop<P: Program, D: Dir>(dir: D, shared: Arc<Shared<P>>, options: Options) {
    let _leaving = Leaving(&shared);
    let mut handled = None;
    let mut id_cache = shared
        .id_cache
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    loop {
        let (generation, refresh, closing) = {
            let Ok(mut house) = shared.house.lock() else {
                return;
            };
            loop {
                if house.shutdown {
                    if !house.whole {
                        return;
                    }
                    break (house.generation, false, true);
                }
                // Before the next log: on a busy database there is always
                // one due, and a backup would wait for ever.
                if let Some(BackupJob { to, answer }) = house.backups.pop() {
                    let generation = house.generation;
                    drop(house);
                    let copied = store::backup(&dir, &to, generation, Faults::default());
                    // Unlocked before the caller renames it.
                    drop(to);
                    let _ = answer.send(copied);
                    house = match shared.house.lock() {
                        Ok(house) => house,
                        Err(_) => return,
                    };
                    continue;
                }
                if handled != Some(house.generation) {
                    break (house.generation, false, false);
                }
                // While full, look again every second: as time passes, ID
                // files expire.
                if !shared.full.load(Ordering::Relaxed) {
                    house = match shared.chores.wait(house) {
                        Ok(house) => house,
                        Err(_) => return,
                    };
                    continue;
                }
                let (again, wait) = match shared.chores.wait_timeout(house, Duration::from_secs(1))
                {
                    Ok(woken) => woken,
                    Err(_) => return,
                };
                house = again;
                if wait.timed_out() && !house.shutdown && handled == Some(house.generation) {
                    break (house.generation, true, false);
                }
            }
        };
        handled = Some(generation);
        let result = if closing {
            closing_chores::<P, D>(&dir, &shared, options, generation, &mut id_cache)
        } else {
            chores::<P, D>(&dir, &shared, options, generation, refresh, &mut id_cache)
        };
        if let Err(e) = result {
            // As after any failed flush, nothing more is accepted.
            shared.stopped.store(true, Ordering::Release);
            shared.work.notify_one();
            shared.room.notify_all();
            eprintln!("dimedb: stopping after an error saving the state or making a log: {e}");
            return;
        }
        if closing {
            return;
        }
        let Ok(mut house) = shared.house.lock() else {
            return;
        };
        house.handled = house.handled.max(generation);
        shared.caught_up.notify_all();
    }
}

fn chores<P: Program, D: Dir>(
    dir: &D,
    shared: &Shared<P>,
    options: Options,
    generation: u64,
    refresh: bool,
    id_cache: &mut store::IdFileCache,
) -> Result<(), OpenError> {
    // First, since the next batch may need it.
    store::ensure_spare(dir, options.log_size)?;
    let begin = Instant::now();
    let slicer = Slicer::<P>::start(
        dir,
        generation,
        options.snapshots,
        refresh,
        Faults::default(),
    )?;
    if let Some(mut slicer) = slicer {
        // Clone one `Arc<Snapshot<P>>` in nanoseconds for a zero-pause,
        // single-instant snapshot with no lock contention, then stream its
        // rows straight to `slice.tmp` via a single B-tree cursor per table.
        let at = Instant::now();
        let snap = shared.published.snapshot();
        let us = at.elapsed().as_micros() as u64;
        shared.max_chunk_us.fetch_max(us, Ordering::Relaxed);
        let streamed = slicer.stream_snapshot(dir, &snap.state, snap.seq)?;
        drop(snap);
        let times = times(shared)?;
        let built = slicer.finish_streamed_with_cache(
            dir,
            streamed,
            &options.limits,
            times,
            Some(id_cache),
        )?;
        shared
            .id_cache
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .merge_from(id_cache);
        if let Some(window) = options.limits.retry_window_ms {
            let durable_horizon = times.now_ms.saturating_sub(window).max(times.horizon);
            let mut front = shared.front.lock().map_err(|_| judging())?;
            front.writer.set_durable_horizon(durable_horizon);
        }
        let ms = begin.elapsed().as_millis() as u64;
        shared.slice_ms.store(ms, Ordering::Relaxed);
        shared.slice_bytes.store(built.bytes, Ordering::Relaxed);
        shared.passes.store(built.passes, Ordering::Relaxed);
        shared
            .replay_logs
            .store(built.logs_behind, Ordering::Relaxed);
        shared.slices.fetch_add(1, Ordering::Relaxed);
    }
    // Either just made, or found when the directory was synced on opening.
    prune_with_recycle(dir, Some(options.log_size), shared)?;

    let used = store::disk_use(dir)?;
    shared.disk_bytes.store(used, Ordering::Relaxed);
    if let Some(limit) = options.disk_limit {
        let slice = shared.slice_bytes.load(Ordering::Relaxed);
        let next = options.log_size.saturating_add(slice.saturating_mul(2));
        let full = used.saturating_add(next) > limit;
        if full != shared.full.load(Ordering::Relaxed) {
            let mut front = shared.front.lock().map_err(|_| judging())?;
            front.writer.set_full(full);
            shared.full.store(full, Ordering::Relaxed);
            if full {
                eprintln!("dimedb: refusing new changes: {used} bytes of files, limit {limit}");
            }
        }
    }
    Ok(())
}

/// The housekeeper's last job when the database is closed: the whole state
/// before log `generation`, the empty one just started.
fn closing_chores<P: Program, D: Dir>(
    dir: &D,
    shared: &Shared<P>,
    options: Options,
    generation: u64,
    id_cache: &mut store::IdFileCache,
) -> Result<(), OpenError> {
    let times = times(shared)?;
    let snap = shared.published.snapshot();
    store::write_closed_whole_with_cache::<P, D>(
        dir,
        generation,
        &snap.state,
        snap.seq,
        &options.limits,
        times,
        Faults::default(),
        Some(id_cache),
    )?;
    shared
        .id_cache
        .write()
        .unwrap_or_else(PoisonError::into_inner)
        .merge_from(id_cache);
    drop(snap);
    prune(dir, shared)
}

fn judging() -> OpenError {
    OpenError::Io(io::Error::other("judging a command panicked"))
}

/// The writer's time, brought up to now, and what it refuses.
fn times<P: Program>(shared: &Shared<P>) -> Result<Times, OpenError> {
    let mut front = shared.front.lock().map_err(|_| judging())?;
    front.writer.tick(now_ms());
    Ok(Times {
        now_ms: front.writer.now_ms(),
        horizon: front.writer.horizon(),
    })
}

/// Removes what the manifest makes unnecessary.
fn prune<P: Program, D: Dir>(dir: &D, shared: &Shared<P>) -> Result<(), OpenError> {
    prune_with_recycle(dir, None, shared)
}

/// Removes what the manifest makes unnecessary, optionally recycling one
/// unneeded log into `spare`.
fn prune_with_recycle<P: Program, D: Dir>(
    dir: &D,
    recycle_log_size: Option<u64>,
    shared: &Shared<P>,
) -> Result<(), OpenError> {
    store::prune_with_recycle(dir, recycle_log_size, Faults::default(), &mut |kept_from| {
        shared.kept_from.fetch_max(kept_from, Ordering::SeqCst);
    })
}

/// Holds the flusher, and so every writer, while more than `limit` closed logs
/// wait for the housekeeper.
fn wait_for_house<P: Program>(shared: &Shared<P>, limit: u64) {
    let Ok(mut house) = shared.house.lock() else {
        return;
    };
    let behind = |house: &House| {
        house.generation.saturating_sub(house.handled) > limit
            && !house.shutdown
            && !shared.stopped.load(Ordering::Acquire)
    };
    if !behind(&house) {
        return;
    }
    shared.stalls.fetch_add(1, Ordering::Relaxed);
    let begin = Instant::now();
    while behind(&house) {
        house = match shared.caught_up.wait(house) {
            Ok(house) => house,
            Err(_) => return,
        };
    }
    shared
        .stalled_ms
        .fetch_add(begin.elapsed().as_millis() as u64, Ordering::Relaxed);
}

/// What closing asks of the flusher: an empty log, from change `next`, for the
/// housekeeper to write the whole state before.
fn start_empty_log<P: Program, D: Dir>(store: &mut Store<D>, shared: &Shared<P>, next: u64) {
    match store.rotate(next) {
        // The housekeeper is not woken: it is told to stop next.
        Ok(()) => {
            if let Ok(mut house) = shared.house.lock() {
                house.generation = store.generation();
            }
        }
        Err(e) => {
            shared.stopped.store(true, Ordering::Release);
            eprintln!("dimedb: stopping after a disk error: {e}");
        }
    }
}

fn flush_loop<P: Program, D: Dir>(
    mut store: Store<D>,
    shared: Arc<Shared<P>>,
    max_pending_logs: Option<u64>,
) {
    let mut reported = false;
    let mut wakes = Wakes(Vec::new());
    // Double-buffered `Batch` reused across flushes to avoid per-batch
    // reallocations of the up-to-1 MiB WAL frame and waiters buffers.
    let mut batch_buf: core::Batch<P, Ticket<P::Reply>> = core::Batch::new(0);
    loop {
        let (has_batch, new_log, dying_ids) = {
            let mut front = match shared.front.lock() {
                Ok(front) => front,
                // Judging panicked, so the state is in doubt. What was already
                // in the batch is dropped, which answers it.
                Err(poisoned) => {
                    shared.stopped.store(true, Ordering::Release);
                    drop(poisoned.into_inner().writer.take_batch());
                    shared.room.notify_all();
                    return;
                }
            };
            front.writer.set_stored_ms(store.stored_ms());
            front
                .writer
                .set_durable_seq(shared.flushed_seq.load(Ordering::Acquire));
            let has_batch = front.writer.take_batch_into(&mut batch_buf);
            let dying_ids = if front.writer.has_dying_ids() {
                front.writer.take_dying_ids()
            } else {
                Vec::new()
            };
            // After the batch just taken, which ends at the last change.
            let new_log = (front.new_logs_asked > front.new_logs_done)
                .then(|| (front.new_logs_asked, front.writer.last_seq() + 1));
            match (has_batch, new_log) {
                (false, None) if front.shutdown => {
                    let (close, next) = (front.close, front.writer.last_seq() + 1);
                    drop(front);
                    drop(dying_ids);
                    if close && !store.is_poisoned() {
                        start_empty_log(&mut store, &shared, next);
                    }
                    return;
                }
                (false, None) => {
                    if !dying_ids.is_empty() {
                        drop(front);
                        drop(dying_ids);
                        continue;
                    }
                    front.idle = true;
                    // If it is poisoned, the next lap finds out.
                    if let Ok(mut front) = shared.work.wait(front) {
                        front.idle = false;
                    }
                    continue;
                }
                (hb, nl) => {
                    drop(front);
                    (hb, nl, dying_ids)
                }
            }
        };
        let retired = if has_batch {
            commit(
                &mut store,
                &shared,
                &mut batch_buf,
                &mut wakes,
                &mut reported,
            )
        } else {
            None
        };
        if let Some((_, next)) = new_log
            && !store.is_poisoned()
            && let Err(e) = store.rotate(next)
        {
            shared.stopped.store(true, Ordering::Release);
            if !reported {
                reported = true;
                eprintln!("dimedb: stopping after a disk error: {e}");
            }
        }
        shared
            .inline_logs
            .store(store.inline_logs(), Ordering::Relaxed);
        let rotated = store.rotations() != shared.rotations.load(Ordering::Relaxed);
        if rotated {
            shared.rotations.store(store.rotations(), Ordering::Relaxed);
            if let Ok(mut house) = shared.house.lock() {
                house.generation = store.generation();
            }
            shared.chores.notify_one();
        }
        wakes.wake();
        // Drop retired published snapshots and demoted ID tables on the
        // flusher thread after waking waiting callers, keeping reclamation
        // completely off the write critical path.
        drop(retired);
        drop(dying_ids);
        // The housekeeper knows of the new log by now.
        if let Some((asked, _)) = new_log {
            let mut front = shared.front.lock().unwrap_or_else(PoisonError::into_inner);
            front.new_logs_done = asked;
            drop(front);
            shared.room.notify_all();
        }
        // After the replies to what is already stored have gone out.
        if rotated && let Some(limit) = max_pending_logs {
            wait_for_house(&shared, limit);
        }
    }
}

fn attach_shipper_shared<P: Program>(shared: &Shared<P>) -> BatchReceiver {
    let (tx, rx) = BatchReceiver::channel();
    let mut shippers = shared
        .shippers
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    shippers.push(tx);
    shared.has_shippers.store(true, Ordering::Release);
    rx
}

/// Stores a batch in place, publishes it, answers and wakes waiting callers,
/// and then fans out to any live replication shippers and change-feed
/// subscribers so subscriber overhead never delays write replies.
///
/// Returns the previously published snapshot so the flusher can hand it back
/// to the allocating caller thread instead of dropping it on the flush path.
fn commit<P: Program, D: Dir>(
    store: &mut Store<D>,
    shared: &Shared<P>,
    batch: &mut core::Batch<P, Ticket<P::Reply>>,
    wakes: &mut Wakes<P::Reply>,
    reported: &mut bool,
) -> Option<Arc<core::Snapshot<P>>> {
    shared.room.notify_all();
    // If the engine was already stopped (e.g. housekeeper disk failure), never
    // append further changes to storage.
    if shared.stopped.load(Ordering::Acquire) {
        core::fail_batch(batch, &mut |ticket, outcome| {
            if let Some(sink) = ticket.answer(outcome) {
                wakes.add(sink);
            }
        });
        wakes.wake();
        return None;
    }
    let count = batch.len() as u64;
    let mut snapshot = batch.take_snapshot();
    let mut retired: Option<Arc<core::Snapshot<P>>> = None;
    let result = core::commit_in_place(
        store,
        batch,
        Faults::default(),
        &mut |changes, seq| {
            // Counted before the replies go out, so a caller that has its
            // reply finds it included.
            shared.batches.fetch_add(1, Ordering::Relaxed);
            shared.changes.fetch_add(count, Ordering::Relaxed);
            if let Some(state) = snapshot.take() {
                retired = Some(shared.published.publish_snapshot_returning(state, seq));
            } else {
                shared.published.publish(changes, seq);
            }
            shared.flushed_seq.store(seq, Ordering::Release);
        },
        &mut |ticket: Ticket<P::Reply>, outcome| {
            // Marked before the caller hears of it, so that whatever it
            // submits next is refused.
            if matches!(outcome, Outcome::Unknown) {
                shared.stopped.store(true, Ordering::Release);
            }
            if let Some(sink) = ticket.answer(outcome) {
                wakes.add(sink);
            }
        },
    );
    // Wake waiting write callers FIRST so shipper/subscriber mutexes and
    // payload copies never add to write tail latency.
    wakes.wake();
    match result {
        Ok(Some((first_seq, batch_count, time_ms, payload_len))) => {
            // Sample subscriber/shipper flags AFTER `fsync` with Acquire so any
            // subscriber registering during an in-flight flush cannot miss this
            // batch between backfill and live streaming.
            let has_shippers = shared.has_shippers.load(Ordering::Acquire);
            let has_subscribers = shared.has_subscribers.load(Ordering::Acquire);
            if has_shippers || has_subscribers {
                let ship = Arc::new(ShipBatch {
                    first_seq,
                    count: batch_count,
                    time_ms,
                    payload: batch.payload_slice(payload_len).to_vec(),
                });
                if has_shippers {
                    let mut shippers = shared
                        .shippers
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    shippers.retain(|tx| tx.try_send(Arc::clone(&ship)).is_ok());
                    if shippers.is_empty() {
                        shared.has_shippers.store(false, Ordering::Release);
                    }
                }
                if has_subscribers {
                    let mut subs = shared
                        .subscribers
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    subs.retain(|tx| tx.try_send(Arc::clone(&ship)).is_ok());
                    if subs.is_empty() {
                        shared.has_subscribers.store(false, Ordering::Release);
                    }
                }
            }
        }
        Ok(None) => {}
        // Never retried: after a failed flush nothing is known. Later batches
        // still come through here so that `commit` answers them.
        Err(e) => {
            shared.stopped.store(true, Ordering::Release);
            if !*reported {
                *reported = true;
                eprintln!("dimedb: stopping after a disk error: {e}");
            }
        }
    }
    retired
}

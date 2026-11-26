//! Threads around the core.
//!
//! Commands are judged one at a time, under a lock, by whichever thread submits
//! them. The flusher thread stores whatever has accumulated while the previous
//! flush was running (group commit). Readers share the published state. The
//! housekeeper thread keeps a spare log ready, makes a snapshot whenever a log
//! is closed, and removes the files no longer needed.

use std::collections::BTreeMap;
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::thread::{self, JoinHandle};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use crate::core::{self, Faults, Limits, Outcome, Publisher, Writer};
use crate::disk::{Dir, FileDir};
use crate::log::OpenError;
use crate::program::Program;
use crate::store::{self, Store};

#[derive(Debug, Clone, Copy)]
pub struct Options {
    /// Size of each new log. A snapshot is made whenever one fills up.
    pub log_size: u64,
    pub limits: Limits,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            log_size: 64 << 20,
            limits: Limits::default(),
        }
    }
}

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
    /// Snapshots made.
    pub snapshots: u64,
    /// Time taken by the last one.
    pub snapshot_ms: u64,
    /// Size of the last one.
    pub snapshot_bytes: u64,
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

/// Gets exactly one answer: a ticket that is dropped says `Unknown`.
struct Ticket<R> {
    tag: u64,
    to: Option<Arc<dyn Sink<R>>>,
}

impl<R> Ticket<R> {
    /// Answers without waking the receiver, which the caller must do.
    fn answer(mut self, outcome: Outcome<R>) -> Option<Arc<dyn Sink<R>>> {
        let to = self.to.take();
        if let Some(to) = &to {
            to.send(self.tag, outcome);
        }
        to
    }
}

impl<R> Drop for Ticket<R> {
    fn drop(&mut self) {
        if let Some(to) = self.to.take() {
            to.send(self.tag, Outcome::Unknown);
            to.wake();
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
}

struct Shared<P: Program> {
    front: Mutex<Front<P>>,
    /// There is a batch to store, or it is time to stop.
    work: Condvar,
    /// The flusher took the batch, so there is room again.
    room: Condvar,
    published: RwLock<Publisher<P>>,
    stopped: AtomicBool,
    house: Mutex<House>,
    /// There is a new log, or it is time to stop.
    chores: Condvar,
    batches: AtomicU64,
    changes: AtomicU64,
    rotations: AtomicU64,
    inline_logs: AtomicU64,
    snapshots: AtomicU64,
    snapshot_ms: AtomicU64,
    snapshot_bytes: AtomicU64,
}

/// What the housekeeper is told.
struct House {
    /// The generation of the log being written.
    generation: u64,
    shutdown: bool,
}

pub struct Engine<P: Program> {
    shared: Arc<Shared<P>>,
    flusher: Option<JoinHandle<()>>,
    housekeeper: Option<JoinHandle<()>>,
}

impl<P: Program> Engine<P> {
    /// Opens the database in `dir`, creating it if needed.
    pub fn open(dir: &Path, options: Options) -> Result<Engine<P>, OpenError> {
        Engine::start(FileDir::open(dir)?, options)
    }

    pub fn start<D>(dir: D, options: Options) -> Result<Engine<P>, OpenError>
    where
        D: Dir + Clone + Send + 'static,
        D::File: Send,
    {
        let core::Opened {
            writer,
            publisher,
            store,
        } = core::open(
            dir.clone(),
            options.log_size,
            options.limits,
            Faults::default(),
        )?;
        let shared = Arc::new(Shared {
            front: Mutex::new(Front {
                writer,
                idle: false,
                shutdown: false,
            }),
            work: Condvar::new(),
            room: Condvar::new(),
            published: RwLock::new(publisher),
            stopped: AtomicBool::new(false),
            house: Mutex::new(House {
                generation: store.generation(),
                shutdown: false,
            }),
            chores: Condvar::new(),
            batches: AtomicU64::new(0),
            changes: AtomicU64::new(0),
            rotations: AtomicU64::new(0),
            inline_logs: AtomicU64::new(store.inline_logs()),
            snapshots: AtomicU64::new(0),
            snapshot_ms: AtomicU64::new(0),
            snapshot_bytes: AtomicU64::new(0),
        });
        let housekeeper = {
            let shared = shared.clone();
            thread::Builder::new()
                .name("somedb-house".into())
                .spawn(move || house_loop(dir, shared, options))?
        };
        let flusher = {
            let shared = shared.clone();
            thread::Builder::new()
                .name("somedb-flush".into())
                .spawn(move || flush_loop(store, shared))?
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
    /// blocks only when a batch is full, until the flusher takes it.
    pub fn submit(
        &self,
        request_id: u128,
        command: P::Command,
        tag: u64,
        to: Arc<dyn Sink<P::Reply>>,
    ) -> Result<(), Stopped> {
        self.submit_all(&mut vec![Submission {
            request_id,
            command,
            tag,
            to,
        }])
    }

    /// Submits commands in order, for less than submitting each by itself. On
    /// success the list is left empty. On an error it is left as it was, and
    /// nothing in it was submitted.
    pub fn submit_all(&self, submissions: &mut Vec<Submission<P>>) -> Result<(), Stopped> {
        let shared = &*self.shared;
        if shared.stopped.load(Ordering::Acquire) {
            return Err(Stopped);
        }
        let now = now_ms();
        let mut front = shared.front.lock().map_err(|_| Stopped)?;
        let mut rest = submissions.drain(..);
        while let Some(s) = rest.next() {
            let mut ticket = Ticket {
                tag: s.tag,
                to: Some(s.to),
            };
            while let Err(back) = front.writer.submit(ticket, s.request_id, &s.command, now) {
                ticket = back;
                if front.idle {
                    front.idle = false;
                    shared.work.notify_one();
                }
                match shared.room.wait(front) {
                    Ok(f) => front = f,
                    Err(_) => {
                        // Judging panicked in another thread. Dropped tickets
                        // answer that the outcome is unknown.
                        for s in rest {
                            drop(Ticket {
                                tag: s.tag,
                                to: Some(s.to),
                            });
                        }
                        return Ok(());
                    }
                }
            }
        }
        if front.idle && front.writer.has_batch() {
            // Cleared here, so that others do not wake the flusher as well.
            front.idle = false;
            drop(front);
            shared.work.notify_one();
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
        let (to, from) = completions();
        self.submit(request_id, command, 0, to)?;
        from.recv().map(|(_, outcome)| outcome).map_err(|_| Stopped)
    }

    /// Reads the state as it is on disk. Keep `f` short: it delays publishing.
    pub fn read<R>(&self, f: impl FnOnce(&P::State) -> R) -> R {
        let published = self.shared.published.read().expect("publish panicked");
        f(published.state())
    }

    pub fn stats(&self) -> Stats {
        Stats {
            batches: self.shared.batches.load(Ordering::Relaxed),
            changes: self.shared.changes.load(Ordering::Relaxed),
            rotations: self.shared.rotations.load(Ordering::Relaxed),
            inline_logs: self.shared.inline_logs.load(Ordering::Relaxed),
            snapshots: self.shared.snapshots.load(Ordering::Relaxed),
            snapshot_ms: self.shared.snapshot_ms.load(Ordering::Relaxed),
            snapshot_bytes: self.shared.snapshot_bytes.load(Ordering::Relaxed),
        }
    }
}

impl<P: Program> Drop for Engine<P> {
    /// Stores everything already accepted, then stops. A snapshot being made
    /// is finished first.
    fn drop(&mut self) {
        match self.shared.front.lock() {
            Ok(mut front) => front.shutdown = true,
            Err(poisoned) => poisoned.into_inner().shutdown = true,
        }
        self.shared.work.notify_one();
        if let Some(flusher) = self.flusher.take() {
            let _ = flusher.join();
        }
        match self.shared.house.lock() {
            Ok(mut house) => house.shutdown = true,
            Err(poisoned) => poisoned.into_inner().shutdown = true,
        }
        self.shared.chores.notify_one();
        if let Some(housekeeper) = self.housekeeper.take() {
            let _ = housekeeper.join();
        }
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// Keeps a spare log ready, snapshots closed logs and removes what that makes
/// unnecessary. Looks once at the start, then whenever there is a new log.
fn house_loop<P: Program, D: Dir>(dir: D, shared: Arc<Shared<P>>, options: Options) {
    let mut handled = None;
    // When the newest request ID in each closed log was made, once it is known.
    let mut keys = BTreeMap::new();
    loop {
        let generation = {
            let Ok(mut house) = shared.house.lock() else {
                return;
            };
            while !house.shutdown && handled == Some(house.generation) {
                house = match shared.chores.wait(house) {
                    Ok(house) => house,
                    Err(_) => return,
                };
            }
            if house.shutdown {
                return;
            }
            house.generation
        };
        handled = Some(generation);
        if let Err(e) = chores::<P, D>(&dir, &shared, options, generation, &mut keys) {
            // As after any failed flush, nothing more is accepted.
            shared.stopped.store(true, Ordering::Release);
            eprintln!("somedb: stopping after an error making a snapshot or log: {e}");
            return;
        }
    }
}

fn chores<P: Program, D: Dir>(
    dir: &D,
    shared: &Shared<P>,
    options: Options,
    generation: u64,
    keys: &mut BTreeMap<u64, u64>,
) -> Result<(), OpenError> {
    // First, since the next batch may need it.
    store::ensure_spare(dir, options.log_size)?;
    let begin = Instant::now();
    let window = options.limits.retry_window_ms;
    if let Some(bytes) =
        store::build_snapshot::<P, D>(dir, generation, window, Faults::default(), keys)?
    {
        let ms = begin.elapsed().as_millis() as u64;
        shared.snapshot_ms.store(ms, Ordering::Relaxed);
        shared.snapshot_bytes.store(bytes, Ordering::Relaxed);
        shared.snapshots.fetch_add(1, Ordering::Relaxed);
    }
    // Either just made, or found when the directory was synced on opening.
    store::prune::<P, D>(dir, generation, Faults::default(), keys)?;
    Ok(())
}

fn flush_loop<P: Program, D: Dir>(mut store: Store<D>, shared: Arc<Shared<P>>) {
    let mut reported = false;
    let mut wakes = Wakes(Vec::new());
    loop {
        let batch = {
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
            match front.writer.take_batch() {
                Some(batch) => batch,
                None if front.shutdown => return,
                None => {
                    front.idle = true;
                    // If it is poisoned, the next lap finds out.
                    if let Ok(mut front) = shared.work.wait(front) {
                        front.idle = false;
                    }
                    continue;
                }
            }
        };
        shared.room.notify_all();
        let count = batch.len() as u64;
        let result: io::Result<()> = core::commit(
            &mut store,
            batch,
            Faults::default(),
            &mut |changes, seq| {
                // Counted before the replies go out, so a caller that has its
                // reply finds it included.
                shared.batches.fetch_add(1, Ordering::Relaxed);
                shared.changes.fetch_add(count, Ordering::Relaxed);
                shared
                    .published
                    .write()
                    .expect("a reader panicked while publishing")
                    .publish(changes, seq)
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
        // Never retried: after a failed flush nothing is known. Later batches
        // still come through here so that `commit` answers them.
        if let Err(e) = result {
            shared.stopped.store(true, Ordering::Release);
            if !reported {
                reported = true;
                eprintln!("somedb: stopping after a disk error: {e}");
            }
        }
        shared
            .inline_logs
            .store(store.inline_logs(), Ordering::Relaxed);
        if store.rotations() != shared.rotations.load(Ordering::Relaxed) {
            shared.rotations.store(store.rotations(), Ordering::Relaxed);
            if let Ok(mut house) = shared.house.lock() {
                house.generation = store.generation();
            }
            shared.chores.notify_one();
        }
        wakes.wake();
    }
}

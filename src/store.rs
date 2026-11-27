//! The database's files: a run of logs, and snapshots that let recovery start
//! part of the way along it.
//!
//! ```text
//! log-G        the changes of generation G
//! snapshot-G   the state after every log before generation G, whole or as
//!              what changed since an earlier snapshot
//! ids-G        the request IDs of log G, and their replies (with a window)
//! spare        zeros, ready to become the next log
//! *.tmp        unfinished; removed on open
//! ```
//!
//! A new log is started when a batch does not fit in the current one, which
//! means after the current one's last batch was flushed. So only the newest log
//! can end in an unfinished write.
//!
//! A snapshot is made from older snapshots and the closed logs, not from the
//! state in use, so making it holds up nothing. Old files are removed only once
//! the snapshot is sure to last.
//!
//! Most snapshots are **deltas**: the changes since the snapshot before, with
//! only the last change to each part of the state ([`Program::part`]). Making
//! one reads the closed logs and no state, so it costs what has changed, not
//! what there is. A delta names the snapshot it builds on, and so on back to a
//! **whole** one, which holds all the state. Opening loads that and applies each
//! delta in turn, and refuses if one is missing. A [`SnapshotPolicy`] says when
//! several deltas are made into one, and when the whole state is written again,
//! which costs a third copy of it for as long as it takes.
//!
//! Without a retry window, the snapshots together hold every request ID, and
//! replace all the logs before the newest.
//!
//! With one, a snapshot records the horizon: IDs made before it are refused from
//! then on, whatever the clock or the window later say. It does not store the
//! IDs in the logs before it. Each log's IDs and replies are copied to an ID
//! file before the snapshot is written, and the log is removed after. An ID file
//! is kept as long as its IDs can be retried or looked up
//! ([`Limits::lookup_window_ms`]). A snapshot names the first ID file it relies
//! on, so opening finds out if one is missing. It reads those that hold IDs
//! newer than the horizon. Only IDs already stored in an older snapshot made
//! without a window, which no ID file holds, are kept in the next whole one
//! until they expire.
//!
//! Every file records the [`Program::VERSION`] that wrote it, and none written
//! by a later version is read. A later version reads an earlier one's whole
//! state and stored replies, never its changes, so it opens only a database
//! whose newest snapshot is whole and whose logs after it are empty. That is
//! how a clean close leaves it: [`Store::rotate`], then [`build_whole`]. An
//! empty log of an earlier version is left as it is and the next one started,
//! and the first snapshot after that is whole, so no chain mixes versions.
//!
//! Only opening starts threads, to put request IDs in their tables, and they end
//! before it returns. [`Store::append`] and [`Store::rotate`] belong to whoever
//! commits; [`ensure_spare`], [`build_snapshot`], [`build_whole`]
//! and [`prune`] may run beside it, on one other thread.

use std::collections::hash_map::Entry as Latest;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::hash::{BuildHasher, RandomState};
use std::io;
use std::ops::Range;
use std::sync::OnceLock;
use std::thread;
use std::time::Instant;

use crate::core::{Faults, Limits, key_time};
use crate::disk::{Dir, Disk};
use crate::log::{self, BLOCK, Entry, Log, MAX_BATCH, OpenError};
use crate::program::Program;
use crate::wire::{Reader, put_u32, put_u64, put_u128};

/// The smallest log: a header, and one block to write batches in.
pub const MIN_LOG: u64 = 2 * BLOCK as u64;

const SNAPSHOT_MAGIC: u64 = u64::from_le_bytes(*b"dimesna2");
/// Before request IDs could expire, before ID files, before deltas, before the
/// rename to dimeDB, and before the program's version.
const OLD_SNAPSHOT_MAGICS: [[u8; 8]; 5] = [
    *b"somesnap",
    *b"somesna2",
    *b"somesna3",
    *b"somesna4",
    *b"dimesna1",
];
/// magic, generation, last change, time, retry window, horizon, first ID file,
/// kept from, the snapshot built on (its own generation if whole), that one's
/// last change, program version, body length
const SNAPSHOT_HEADER: usize = 12 * 8;
const IDS_MAGIC: u64 = u64::from_le_bytes(*b"dimeids2");
/// Before the program's version.
const OLD_IDS_MAGIC: u64 = u64::from_le_bytes(*b"dimeids1");
/// magic, generation, oldest key, newest key, count, body length, program
/// version, and a checksum of those
const IDS_HEADER: usize = 7 * 8 + 4;
const SPARE: &str = "spare";
/// Request IDs held back while opening, to be put in their tables together.
const LOAD_BATCH: usize = 1 << 20;
/// Fewer than this are not worth starting threads for.
const LOAD_ALONE: usize = 1 << 14;
/// The most threads that fill tables while opening.
const LOAD_THREADS: usize = 8;

fn log_name(generation: u64) -> String {
    format!("log-{generation:016x}")
}

fn snapshot_name(generation: u64) -> String {
    format!("snapshot-{generation:016x}")
}

fn ids_name(generation: u64) -> String {
    format!("ids-{generation:016x}")
}

/// The generation in `name`, if it is `prefix` followed by one.
fn generation(name: &str, prefix: &str) -> Option<u64> {
    let digits = name.strip_prefix(prefix)?;
    let hex = |b: u8| b.is_ascii_digit() || (b'a'..=b'f').contains(&b);
    if digits.len() != 16 || !digits.bytes().all(hex) {
        return None;
    }
    u64::from_str_radix(digits, 16).ok()
}

/// A log size as used: whole blocks, and no less than [`MIN_LOG`].
fn whole_blocks(log_size: u64) -> u64 {
    (log_size / BLOCK as u64 * BLOCK as u64).max(MIN_LOG)
}

type Table<R> = HashMap<u128, Recorded<R>>;

/// The tables one thread fills while opening: some of each group's, in the
/// order of the groups.
type Share<'a, R> = Vec<(u64, &'a mut [Table<R>])>;

/// Request IDs, in many small tables: a table that grows has to move all it
/// holds, and one big one would keep every request waiting meanwhile.
///
/// IDs that expire are also grouped by when they were made, so that a whole
/// group can be forgotten at once.
pub(crate) struct Ids<R> {
    /// By `key_time / slice`. Without a window there is only group 0.
    groups: BTreeMap<u64, Vec<Table<R>>>,
    /// The span of time one group covers, if IDs expire.
    slice: Option<u64>,
    /// IDs made before this may have been forgotten.
    horizon: u64,
    /// Forgotten tables, freed one at a time: freeing them all at once would
    /// keep requests waiting.
    dying: Vec<Table<R>>,
    /// Random, so that the tables fill unevenly and do not all grow at once.
    /// Spreading the IDs too well would bring the long wait back.
    pick: RandomState,
}

pub(crate) struct Recorded<R> {
    pub command_hash: u128,
    pub seq: u64,
    pub reply: R,
}

/// A request ID on its way to its table.
struct Placed<R> {
    group: u64,
    table: usize,
    id: u128,
    recorded: Recorded<R>,
}

impl<R> Ids<R> {
    /// Tables in the only group, without a window.
    const TABLES: usize = 4096;
    /// Tables in each group, with one.
    const GROUP_TABLES: usize = 256;
    /// Groups a window is divided into.
    const GROUPS: u64 = 32;

    fn new(window: Option<u64>) -> Self {
        Ids {
            groups: BTreeMap::new(),
            slice: window.map(|w| (w / Self::GROUPS).max(1)),
            horizon: 0,
            dying: Vec::new(),
            pick: RandomState::new(),
        }
    }

    /// Tables in each group.
    fn tables(&self) -> usize {
        match self.slice {
            Some(_) => Self::GROUP_TABLES,
            None => Self::TABLES,
        }
    }

    /// The group and table for an ID.
    fn place(&self, id: u128) -> (u64, usize) {
        let group = match self.slice {
            Some(slice) => key_time(id) / slice,
            None => 0,
        };
        (group, self.pick.hash_one(id) as usize % self.tables())
    }

    /// The tables of a group, made if need be.
    fn group(&mut self, group: u64) -> &mut Vec<Table<R>> {
        let tables = self.tables();
        self.groups
            .entry(group)
            .or_insert_with(|| (0..tables).map(|_| HashMap::new()).collect())
    }

    /// True if an ID is older than the horizon, and so not kept.
    fn past(&self, id: u128) -> bool {
        self.slice.is_some() && key_time(id) < self.horizon
    }

    pub fn get(&self, id: u128) -> Option<&Recorded<R>> {
        let (group, table) = self.place(id);
        self.groups.get(&group)?[table].get(&id)
    }

    /// An ID older than the horizon is not kept: it can only come from an old
    /// log, and is refused whether it is remembered or not.
    pub fn insert(&mut self, id: u128, recorded: Recorded<R>) {
        if self.past(id) {
            return;
        }
        let (group, table) = self.place(id);
        self.group(group)[table].insert(id, recorded);
    }

    /// Inserts every ID that `read` hands to the function it is given, with
    /// the same result as [`Ids::insert`] for each in turn, and sooner.
    ///
    /// One at a time, each goes to a table somewhere else in memory, and the
    /// processor spends its time waiting for it. Held back and gathered by
    /// table, they wait less, and `threads` threads can fill tables at once.
    fn insert_many<T>(
        &mut self,
        threads: usize,
        read: impl FnOnce(&mut dyn FnMut(u128, Recorded<R>)) -> T,
    ) -> T
    where
        R: Send,
    {
        let threads = threads.clamp(1, self.tables());
        // The tables each thread fills: this many, next to each other.
        let each = self.tables().div_ceil(threads);
        let mut shares: Vec<Vec<Placed<R>>> = (0..threads).map(|_| Vec::new()).collect();
        let mut held = 0;
        let result = read(&mut |id, recorded| {
            if self.past(id) {
                return;
            }
            let (group, table) = self.place(id);
            // Made here, where one thread has all of them.
            self.group(group);
            shares[table / each].push(Placed {
                group,
                table,
                id,
                recorded,
            });
            held += 1;
            if held == LOAD_BATCH {
                self.file(&mut shares, each, held);
                held = 0;
            }
        });
        self.file(&mut shares, each, held);
        result
    }

    /// Puts the `held` IDs of `shares` in their tables, `each` tables to a
    /// share, and leaves the shares empty. Their groups must exist.
    fn file(&mut self, shares: &mut [Vec<Placed<R>>], each: usize, held: usize)
    where
        R: Send,
    {
        // For each share, its tables in every group, in the order of groups.
        let mut owned: Vec<Share<'_, R>> = shares.iter().map(|_| Vec::new()).collect();
        for (&group, tables) in &mut self.groups {
            for (share, part) in tables.chunks_mut(each).enumerate() {
                owned[share].push((group, part));
            }
        }
        let alone = shares.len() == 1 || held < LOAD_ALONE;
        let work = shares.iter_mut().zip(owned).enumerate();
        if alone {
            for (share, (placed, mut tables)) in work {
                fill(placed, share * each, &mut tables);
            }
            return;
        }
        thread::scope(|scope| {
            for (share, (placed, mut tables)) in work {
                scope.spawn(move || fill(placed, share * each, &mut tables));
            }
        });
    }

    pub fn horizon(&self) -> u64 {
        self.horizon
    }

    /// Raises the horizon, and forgets every group that lies wholly before it.
    /// Does nothing to IDs that never expire. Cheap enough to call often.
    pub fn forget_before(&mut self, time: u64) {
        let Some(slice) = self.slice else {
            return;
        };
        self.horizon = self.horizon.max(time);
        while let Some(oldest) = self.groups.first_entry() {
            let end = oldest.key().saturating_add(1).saturating_mul(slice);
            if end > self.horizon {
                break;
            }
            let tables = oldest.remove();
            self.dying
                .extend(tables.into_iter().filter(|t| t.capacity() > 0));
        }
        self.dying.pop();
    }

    fn iter(&self) -> impl Iterator<Item = (&u128, &Recorded<R>)> {
        self.groups.values().flatten().flatten()
    }
}

/// Threads to open a database with: one for each processor. Asked once, since
/// on Linux asking reads files, which nearly doubled the simulator's time.
fn load_threads() -> usize {
    static THREADS: OnceLock<usize> = OnceLock::new();
    let ask = || thread::available_parallelism().map_or(1, |n| n.get().min(LOAD_THREADS));
    *THREADS.get_or_init(ask)
}

/// Puts request IDs in `tables`, which hold, for each group, its tables from
/// number `from`. A table at a time: one at hand is quicker to go on with than
/// a different one for every ID.
fn fill<R>(placed: &mut Vec<Placed<R>>, from: usize, tables: &mut Share<'_, R>) {
    // Keeps the order of two with one ID, so that the later still wins.
    placed.sort_by_key(|p| (p.group, p.table));
    for p in placed.drain(..) {
        let at = tables
            .binary_search_by_key(&p.group, |t| t.0)
            .expect("a group is made as its first ID arrives");
        tables[at].1[p.table - from].insert(p.id, p.recorded);
    }
}

/// What the writer knows of the time, which a snapshot may rely on.
#[derive(Debug, Clone, Copy, Default)]
pub struct Times {
    /// The newest time it has judged anything by.
    pub now_ms: u64,
    /// It refuses IDs made before this.
    pub horizon: u64,
}

/// When to write a whole snapshot, and when only what changed.
#[derive(Debug, Clone, Copy)]
pub struct SnapshotPolicy {
    /// Deltas in a row, after which the next takes them all in, and builds on
    /// the whole snapshot itself. 0 writes the whole state every time.
    pub max_deltas: usize,
    /// The whole state is written again once the deltas would take more than
    /// this much of the whole snapshot's size, in per cent.
    pub full_percent: u64,
}

impl Default for SnapshotPolicy {
    fn default() -> Self {
        SnapshotPolicy {
            max_deltas: 16,
            full_percent: 100,
        }
    }
}

/// What a snapshot says besides the state.
#[derive(Debug, Clone, Copy, Default)]
struct Head {
    /// The last change included.
    seq: u64,
    /// The newest time in the changes included.
    now_ms: u64,
    /// The retry window it was made with, or 0.
    window: u64,
    /// IDs made before this are refused.
    horizon: u64,
    /// The first ID file it relies on: all from here to its generation exist.
    ids_from: u64,
    /// What became of a request ID made since this is still on record.
    kept_from: u64,
    /// The snapshot this one holds the changes since, if it is a delta.
    prev: Option<u64>,
    /// The last change in that one.
    prev_seq: u64,
    /// The version of the program that encoded the body.
    version: u32,
}

impl Head {
    /// The header of the snapshot of `generation`, if `bytes` begin with one,
    /// and how long its body is. The checksum is not looked at.
    fn parse(bytes: &[u8], generation: u64) -> Option<(Head, usize)> {
        let mut r = Reader::new(bytes);
        if r.u64()? != SNAPSHOT_MAGIC || r.u64()? != generation {
            return None;
        }
        let (seq, now_ms) = (r.u64()?, r.u64()?);
        let (window, horizon) = (r.u64()?, r.u64()?);
        let (ids_from, kept_from) = (r.u64()?, r.u64()?);
        let (prev, prev_seq) = (r.u64()?, r.u64()?);
        let version = u32::try_from(r.u64()?).ok()?;
        let body = usize::try_from(r.u64()?).ok()?;
        if ids_from > generation || prev > generation || prev_seq > seq {
            return None;
        }
        let head = Head {
            seq,
            now_ms,
            window,
            horizon,
            ids_from,
            kept_from,
            prev: (prev < generation).then_some(prev),
            prev_seq,
            version,
        };
        Some((head, body))
    }

    /// The start of the file for the snapshot of `generation`: the body goes
    /// after it, and [`seal`] finishes it.
    fn start(&self, generation: u64) -> Vec<u8> {
        let mut out = Vec::new();
        put_u64(&mut out, SNAPSHOT_MAGIC);
        put_u64(&mut out, generation);
        put_u64(&mut out, self.seq);
        put_u64(&mut out, self.now_ms);
        put_u64(&mut out, self.window);
        put_u64(&mut out, self.horizon);
        put_u64(&mut out, self.ids_from);
        put_u64(&mut out, self.kept_from);
        put_u64(&mut out, self.prev.unwrap_or(generation));
        put_u64(&mut out, self.prev_seq);
        put_u64(&mut out, u64::from(self.version));
        put_u64(&mut out, 0); // The body's length, filled in by `seal`.
        out
    }
}

/// Fills in the length of a snapshot's body, and adds its checksum.
fn seal(out: &mut Vec<u8>) {
    let body = (out.len() - SNAPSHOT_HEADER) as u64;
    out[SNAPSHOT_HEADER - 8..SNAPSHOT_HEADER].copy_from_slice(&body.to_le_bytes());
    let crc = crc32c::crc32c(out);
    put_u32(out, crc);
    // Whole blocks, as every write is.
    out.resize(out.len().next_multiple_of(BLOCK), 0);
}

/// The header of an intact snapshot of `generation`, and where its body ends.
fn check_snapshot(bytes: &[u8], generation: u64) -> Option<(Head, usize)> {
    let (head, body) = Head::parse(bytes, generation)?;
    let end = SNAPSHOT_HEADER.checked_add(body)?;
    let crc = Reader::new(bytes.get(end..)?).u32()?;
    (crc == crc32c::crc32c(&bytes[..end])).then_some((head, end))
}

/// A request ID and what it was answered, as ID files and snapshots hold them.
fn put_record<P: Program>(
    out: &mut Vec<u8>,
    id: u128,
    command_hash: u128,
    seq: u64,
    reply: &P::Reply,
) {
    put_u128(out, id);
    put_u128(out, command_hash);
    put_u64(out, seq);
    P::encode_reply(reply, out);
}

/// A record written by version `version` of the program.
fn read_record<P: Program>(r: &mut Reader<'_>, version: u32) -> Option<(u128, Recorded<P::Reply>)> {
    let id = r.u128()?;
    let recorded = Recorded {
        command_hash: r.u128()?,
        seq: r.u64()?,
        reply: if version == P::VERSION {
            P::decode_reply(r)?
        } else {
            P::upgrade_reply(version, r)?
        },
    };
    Some((id, recorded))
}

/// `what` was written by an earlier version, and the program cannot read it.
fn cannot_read<P: Program>(what: &str, version: u32) -> OpenError {
    OpenError::Version(format!(
        "version {} of the program cannot read the {what} version {version} wrote",
        P::VERSION
    ))
}

/// `file` was written by a later version.
fn later<P: Program>(file: &str, version: u32) -> OpenError {
    OpenError::Version(format!(
        "{file} was written by version {version} of the program, later than this one, {}",
        P::VERSION
    ))
}

/// Changes in `file` were made by another version, so they are not read.
fn not_closed(file: &str, version: u32) -> OpenError {
    OpenError::Version(format!(
        "{file} holds changes made by version {version} of the program: \
         open it with version {version} and close it with `Engine::close` first"
    ))
}

/// IDs made before this are refused for the settings `window`.
fn check_window(head: &Head, window: Option<u64>) -> Result<(), OpenError> {
    // IDs it left out could be applied again if nothing refused them.
    if head.window != 0 && window.is_none() {
        return Err(OpenError::Settings(
            "this database forgets request IDs; open it with a retry window".into(),
        ));
    }
    Ok(())
}

/// The request IDs of one log, and their replies, as an ID file. A delta
/// snapshot made without a window holds records in the same form.
struct IdFile {
    body: Vec<u8>,
    count: u64,
    oldest: u64,
    newest: u64,
}

impl IdFile {
    fn new() -> Self {
        IdFile {
            body: Vec::new(),
            count: 0,
            oldest: u64::MAX,
            newest: 0,
        }
    }

    fn push<P: Program>(&mut self, entry: &Entry<P>) {
        self.add::<P>(
            entry.request_id,
            entry.command_hash,
            entry.seq,
            &entry.reply,
        );
    }

    fn add<P: Program>(&mut self, id: u128, command_hash: u128, seq: u64, reply: &P::Reply) {
        put_record::<P>(&mut self.body, id, command_hash, seq, reply);
        self.count += 1;
        let time = key_time(id);
        self.oldest = self.oldest.min(time);
        self.newest = self.newest.max(time);
    }

    /// The file for these records, as `version` of the program encoded them.
    fn encode(&self, generation: u64, version: u32) -> Vec<u8> {
        let mut out = Vec::with_capacity(IDS_HEADER + self.body.len() + 4);
        put_u64(&mut out, IDS_MAGIC);
        put_u64(&mut out, generation);
        put_u64(&mut out, self.oldest);
        put_u64(&mut out, self.newest);
        put_u64(&mut out, self.count);
        put_u64(&mut out, self.body.len() as u64);
        put_u64(&mut out, u64::from(version));
        let crc = crc32c::crc32c(&out);
        put_u32(&mut out, crc);
        out.extend_from_slice(&self.body);
        let crc = crc32c::crc32c(&out);
        put_u32(&mut out, crc);
        // Whole blocks, as every write is.
        out.resize(out.len().next_multiple_of(BLOCK), 0);
        out
    }
}

fn write_id_file<P: Program, D: Dir>(
    dir: &D,
    generation: u64,
    ids: &IdFile,
    faults: Faults,
) -> io::Result<()> {
    let mut file = dir.create("ids.tmp")?;
    file.write_at(0, &ids.encode(generation, P::VERSION))?;
    if !faults.id_file_no_flush {
        file.flush()?;
    }
    dir.rename("ids.tmp", &ids_name(generation))
}

/// When the oldest and newest request IDs in an ID file were made.
fn id_file_range<D: Dir>(dir: &D, generation: u64) -> Result<(u64, u64), OpenError> {
    let mut file = dir.open(&ids_name(generation))?;
    let damaged = || OpenError::Corrupt(format!("ID file {generation} is damaged"));
    if file.len()? < IDS_HEADER as u64 {
        return Err(damaged());
    }
    let mut head = [0; IDS_HEADER];
    file.read_at(0, &mut head)?;
    let mut r = Reader::new(&head);
    let (magic, g, oldest, newest) = (r.u64(), r.u64(), r.u64(), r.u64());
    let (_count, _len, _version, crc) = (r.u64(), r.u64(), r.u64(), r.u32());
    if magic == Some(OLD_IDS_MAGIC) {
        return Err(OpenError::Corrupt(
            "it was made by an earlier version of dimeDB".into(),
        ));
    }
    if magic != Some(IDS_MAGIC)
        || g != Some(generation)
        || crc != Some(crc32c::crc32c(&head[..IDS_HEADER - 4]))
    {
        return Err(damaged());
    }
    Ok((oldest.unwrap_or(0), newest.unwrap_or(0)))
}

/// Hands every record in an ID file to `each`.
fn read_id_file<P: Program, D: Dir>(
    dir: &D,
    generation: u64,
    mut each: impl FnMut(u128, Recorded<P::Reply>),
) -> Result<(), OpenError> {
    let damaged = || OpenError::Corrupt(format!("ID file {generation} is damaged"));
    let bytes = read_whole(&mut dir.open(&ids_name(generation))?)?;
    let mut r = Reader::new(&bytes);
    let (magic, g, _oldest, _newest) = (r.u64(), r.u64(), r.u64(), r.u64());
    let (count, len, version, _) = (r.u64(), r.u64(), r.u64(), r.u32());
    let (Some(count), Some(len), Some(Ok(version))) = (count, len, version.map(u32::try_from))
    else {
        return Err(damaged());
    };
    let end = usize::try_from(len)
        .ok()
        .and_then(|len| IDS_HEADER.checked_add(len))
        .filter(|&end| end + 4 <= bytes.len())
        .ok_or_else(damaged)?;
    let crc = Reader::new(&bytes[end..]).u32();
    if magic != Some(IDS_MAGIC)
        || g != Some(generation)
        || crc != Some(crc32c::crc32c(&bytes[..end]))
        || bytes.len() != (end + 4).next_multiple_of(BLOCK)
    {
        return Err(damaged());
    }
    if version > P::VERSION {
        return Err(later::<P>(&format!("ID file {generation}"), version));
    }
    let unreadable = || {
        if version == P::VERSION {
            damaged()
        } else {
            cannot_read::<P>("replies", version)
        }
    };
    let mut r = Reader::new(&bytes[IDS_HEADER..end]);
    for _ in 0..count {
        let (id, recorded) = read_record::<P>(&mut r, version).ok_or_else(unreadable)?;
        each(id, recorded);
    }
    if !r.is_empty() {
        return Err(unreadable());
    }
    Ok(())
}

/// Everything the stored changes add up to.
pub(crate) struct Image<P: Program> {
    pub state: P::State,
    pub ids: Ids<P::Reply>,
    /// The last change included.
    pub seq: u64,
    pub now_ms: u64,
}

impl<P: Program> Image<P> {
    fn new(window: Option<u64>) -> Self {
        Image {
            state: P::State::default(),
            ids: Ids::new(window),
            seq: 0,
            now_ms: 0,
        }
    }

    fn apply(&mut self, entry: Entry<P>, faults: Faults) {
        self.advance(&entry);
        self.remember(entry, faults);
    }

    /// Applies an entry's changes, without its request ID.
    fn advance(&mut self, entry: &Entry<P>) {
        for change in &entry.changes {
            P::apply(&mut self.state, change);
        }
        self.seq = entry.seq;
        self.now_ms = self.now_ms.max(entry.now_ms);
    }

    /// Keeps an entry's request ID, without applying its changes.
    fn remember(&mut self, entry: Entry<P>, faults: Faults) {
        if !faults.forget_ids {
            self.ids.insert(
                entry.request_id,
                Recorded {
                    command_hash: entry.command_hash,
                    seq: entry.seq,
                    reply: entry.reply,
                },
            );
        }
    }

    /// The file holding this as the whole snapshot of `generation`, with the
    /// request IDs remembered here that have not expired.
    fn encode(&self, generation: u64, head: &Head) -> Vec<u8> {
        let head = Head {
            seq: self.seq,
            now_ms: self.now_ms,
            prev: None,
            prev_seq: 0,
            version: P::VERSION,
            ..*head
        };
        let mut out = head.start(generation);
        P::encode_state(&self.state, &mut out);
        let count_at = out.len();
        put_u64(&mut out, 0); // How many IDs, filled in below.
        let mut count = 0u64;
        for (&id, r) in self.ids.iter() {
            if head.window != 0 && key_time(id) < head.horizon {
                continue;
            }
            put_record::<P>(&mut out, id, r.command_hash, r.seq, &r.reply);
            count += 1;
        }
        out[count_at..count_at + 8].copy_from_slice(&count.to_le_bytes());
        seal(&mut out);
        out
    }

    /// An intact whole snapshot of `generation`, to be read with this retry
    /// window, and what it says besides the state.
    fn decode(
        bytes: &[u8],
        generation: u64,
        window: Option<u64>,
        threads: usize,
        faults: Faults,
    ) -> Result<(Self, Head), OpenError> {
        let damaged = || OpenError::Corrupt(format!("snapshot {generation} is damaged"));
        let (head, end) = check_snapshot(bytes, generation).ok_or_else(damaged)?;
        if head.prev.is_some() {
            return Err(damaged());
        }
        check_window(&head, window)?;
        let mut image = Self::new(window);
        image.ids.forget_before(head.horizon);
        image.seq = head.seq;
        image.now_ms = head.now_ms;
        image
            .read(&bytes[SNAPSHOT_HEADER..end], head.version, threads, faults)
            .ok_or_else(|| {
                if head.version == P::VERSION {
                    damaged()
                } else {
                    cannot_read::<P>("state", head.version)
                }
            })?;
        Ok((image, head))
    }

    /// Fills this in from the body of a whole snapshot that `version` of the
    /// program wrote.
    fn read(&mut self, body: &[u8], version: u32, threads: usize, faults: Faults) -> Option<()> {
        let mut r = Reader::new(body);
        self.state = if version == P::VERSION {
            P::decode_state(&mut r)?
        } else {
            P::upgrade_state(version, &mut r)?
        };
        let count = r.u64()?;
        self.ids.insert_many(threads, |insert| {
            for _ in 0..count {
                let (id, recorded) = read_record::<P>(&mut r, version)?;
                if !faults.forget_ids {
                    insert(id, recorded);
                }
            }
            Some(())
        })?;
        r.is_empty().then_some(())
    }
}

/// Reads the delta snapshot of `generation`, which must build on one ending at
/// change `after`. Hands on its changes, then its request IDs.
fn read_delta<P: Program, D: Dir>(
    dir: &D,
    generation: u64,
    after: u64,
    window: Option<u64>,
    mut change: impl FnMut(P::Change),
    mut id: impl FnMut(u128, Recorded<P::Reply>),
) -> Result<Head, OpenError> {
    let damaged = || OpenError::Corrupt(format!("snapshot {generation} is damaged"));
    let bytes = read_whole(&mut dir.open(&snapshot_name(generation))?)?;
    let (head, end) = check_snapshot(&bytes, generation).ok_or_else(damaged)?;
    check_window(&head, window)?;
    if head.version != P::VERSION {
        return Err(not_closed(&format!("snapshot {generation}"), head.version));
    }
    if head.prev.is_none() || head.prev_seq != after {
        return Err(OpenError::Corrupt(format!(
            "snapshot {generation} does not follow the one it builds on"
        )));
    }
    let mut r = Reader::new(&bytes[SNAPSHOT_HEADER..end]);
    for _ in 0..r.u64().ok_or_else(damaged)? {
        change(P::decode_change(&mut r).ok_or_else(damaged)?);
    }
    for _ in 0..r.u64().ok_or_else(damaged)? {
        let (request_id, recorded) = read_record::<P>(&mut r, head.version).ok_or_else(damaged)?;
        id(request_id, recorded);
    }
    if !r.is_empty() {
        return Err(damaged());
    }
    Ok(head)
}

/// What the header of the snapshot of `generation` says, and the file's size.
/// The checksum is not looked at.
fn snapshot_header<D: Dir>(dir: &D, generation: u64) -> Result<(Head, u64), OpenError> {
    let damaged = || OpenError::Corrupt(format!("snapshot {generation} is damaged"));
    let mut file = dir.open(&snapshot_name(generation))?;
    let len = file.len()?;
    if len < SNAPSHOT_HEADER as u64 {
        return Err(damaged());
    }
    let mut bytes = [0; SNAPSHOT_HEADER];
    file.read_at(0, &mut bytes)?;
    if OLD_SNAPSHOT_MAGICS.iter().any(|m| bytes.starts_with(m)) {
        return Err(OpenError::Corrupt(
            "it was made by an earlier version of dimeDB".into(),
        ));
    }
    let (head, _) = Head::parse(&bytes, generation).ok_or_else(damaged)?;
    Ok((head, len))
}

/// One snapshot of a chain.
#[derive(Debug, Clone, Copy)]
struct Link {
    generation: u64,
    head: Head,
    bytes: u64,
}

/// The snapshot of `newest` and those it builds on, the whole one first.
fn chain<D: Dir>(dir: &D, newest: u64) -> Result<Vec<Link>, OpenError> {
    let mut links: Vec<Link> = Vec::new();
    let mut next = Some(newest);
    // Each builds on an older one, so this ends.
    while let Some(generation) = next {
        let (head, bytes) = match snapshot_header(dir, generation) {
            Ok(found) => found,
            Err(OpenError::Io(e)) if e.kind() == io::ErrorKind::NotFound => {
                let Some(on) = links.last() else {
                    return Err(e.into());
                };
                return Err(OpenError::Corrupt(format!(
                    "snapshot {generation}, which snapshot {} builds on, is missing",
                    on.generation
                )));
            }
            Err(e) => return Err(e),
        };
        links.push(Link {
            generation,
            head,
            bytes,
        });
        next = head.prev;
    }
    links.reverse();
    Ok(links)
}

/// The newest snapshot before `limit`, put together with those it builds on, or
/// nothing at all, which is generation 0. Also returns what that newest one
/// says besides the state. `threads` threads may file its request IDs.
fn load<P: Program, D: Dir>(
    dir: &D,
    names: &[String],
    limit: u64,
    window: Option<u64>,
    threads: usize,
    faults: Faults,
) -> Result<(u64, Image<P>, Option<Head>), OpenError> {
    let newest = names
        .iter()
        .filter_map(|n| generation(n, "snapshot-"))
        .filter(|&g| g < limit)
        .max();
    let Some(found) = newest else {
        return Ok((0, Image::new(window), None));
    };
    let links = chain(dir, found)?;
    if let Some(link) = links.iter().find(|l| l.head.version > P::VERSION) {
        let file = format!("snapshot {}", link.generation);
        return Err(later::<P>(&file, link.head.version));
    }
    // Before the whole one is read: the deltas are what stands in the way.
    if links.len() > 1
        && let Some(link) = links.iter().rfind(|l| l.head.version != P::VERSION)
    {
        let file = format!("snapshot {}", link.generation);
        return Err(not_closed(&file, link.head.version));
    }
    let whole = links[0].generation;
    let bytes = read_whole(&mut dir.open(&snapshot_name(whole))?)?;
    // It was flushed before it was given its name, so no crash damages it.
    let (mut image, mut head) = Image::<P>::decode(&bytes, whole, window, threads, faults)?;
    drop(bytes);
    for link in &links[1..] {
        let after = image.seq;
        head = image.ids.insert_many(threads, |insert| {
            read_delta::<P, D>(
                dir,
                link.generation,
                after,
                window,
                |change| P::apply(&mut image.state, &change),
                |id, recorded| {
                    if !faults.forget_ids {
                        insert(id, recorded);
                    }
                },
            )
        })?;
        image.ids.forget_before(head.horizon);
        image.seq = head.seq;
        image.now_ms = head.now_ms;
    }
    Ok((found, image, Some(head)))
}

fn read_whole(file: &mut impl Disk) -> Result<Vec<u8>, OpenError> {
    let len = usize::try_from(file.len()?)
        .map_err(|_| OpenError::Corrupt("a file is too large".into()))?;
    let mut bytes = vec![0; len];
    file.read_at(0, &mut bytes)?;
    Ok(bytes)
}

/// What the snapshot of `generation` says besides the state, checked before
/// anything is removed on the strength of it.
fn snapshot_head<D: Dir>(dir: &D, generation: u64) -> Result<Head, OpenError> {
    let (head, _) = snapshot_header(dir, generation)?;
    // Without a window, only logs and snapshots it replaces are removed.
    if head.window == 0 {
        return Ok(head);
    }
    // Files are removed on the strength of what it says, so check all of it.
    let damaged = || OpenError::Corrupt(format!("snapshot {generation} is damaged"));
    let bytes = read_whole(&mut dir.open(&snapshot_name(generation))?)?;
    let (head, _) = check_snapshot(&bytes, generation).ok_or_else(damaged)?;
    Ok(head)
}

/// For a snapshot made without a window and read with one: what became of an ID
/// made before this is not on record once it has left memory, since no ID file
/// holds it.
fn switch_floor<P: Program>(image: &Image<P>) -> u64 {
    let newest = image
        .ids
        .iter()
        .map(|(&id, _)| key_time(id).saturating_add(1));
    newest.max().unwrap_or(0).max(image.now_ms)
}

/// Where a request ID was recorded, and its reply, if a log or ID file holds
/// it. May run beside the writer and the housekeeper. A request still being
/// stored may or may not be found.
pub fn find<P: Program, D: Dir>(
    dir: &D,
    request_id: u128,
    faults: Faults,
) -> Result<Option<(u64, P::Reply)>, OpenError> {
    let gone = |e: &io::Error| e.kind() == io::ErrorKind::NotFound;
    // Logs first: one removed meanwhile has an ID file by then, and the second
    // listing finds it.
    let mut logs: Vec<u64> = dir
        .list()?
        .iter()
        .filter_map(|n| generation(n, "log-"))
        .collect();
    logs.sort_unstable();
    for g in logs {
        let mut file = match dir.open(&log_name(g)) {
            Ok(file) => file,
            Err(e) if gone(&e) => continue,
            Err(e) => return Err(e.into()),
        };
        let first_seq = log::first_seq(&mut file)?;
        // An earlier version's log with changes in it is only here because a
        // removal was cut short: its IDs are in an ID file, or older than what
        // is on record.
        if log::version(&mut file)? < P::VERSION {
            continue;
        }
        let mut found = None;
        Log::open::<P>(file, faults, g, first_seq, false, |entry| {
            if entry.request_id == request_id && found.is_none() {
                found = Some((entry.seq, entry.reply));
            }
        })?;
        if found.is_some() {
            return Ok(found);
        }
    }
    let time = key_time(request_id);
    let mut files: Vec<u64> = dir
        .list()?
        .iter()
        .filter_map(|n| generation(n, "ids-"))
        .collect();
    files.sort_unstable();
    for g in files {
        let (oldest, newest) = match id_file_range(dir, g) {
            Ok(range) => range,
            Err(OpenError::Io(e)) if gone(&e) => continue,
            Err(e) => return Err(e),
        };
        if time < oldest || time > newest {
            continue;
        }
        let mut found = None;
        match read_id_file::<P, D>(dir, g, |id, recorded| {
            if id == request_id && found.is_none() {
                found = Some((recorded.seq, recorded.reply));
            }
        }) {
            Ok(()) => {}
            Err(OpenError::Io(e)) if gone(&e) => continue,
            Err(e) => return Err(e),
        }
        if found.is_some() {
            return Ok(found);
        }
    }
    Ok(None)
}

/// Bytes in the database's files.
pub fn disk_use<D: Dir>(dir: &D) -> io::Result<u64> {
    let mut total = 0;
    for name in dir.list()? {
        match dir.open(&name) {
            Ok(mut file) => total += file.len()?,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
    }
    Ok(total)
}

/// Fills a new file with zeros, so that later flushes change no file metadata,
/// puts `header` at the front, and flushes it.
fn zeroed<D: Dir>(dir: &D, name: &str, len: u64, header: &[u8]) -> io::Result<D::File> {
    let mut file = dir.create(name)?;
    let zeros = vec![0u8; (1 << 20).min(len as usize)];
    let mut at = 0;
    while at < len {
        let n = (len - at).min(zeros.len() as u64) as usize;
        file.write_at(at, &zeros[..n])?;
        at += n as u64;
    }
    if !header.is_empty() {
        file.write_at(0, header)?;
    }
    file.flush()?;
    Ok(file)
}

/// The log being written, and the means to start the next.
pub struct Store<D: Dir> {
    dir: D,
    log: Log<D::File>,
    generation: u64,
    log_size: u64,
    max_batch: usize,
    /// Of the program, which new logs record.
    version: u32,
    faults: Faults,
    /// Starting a new log failed.
    failed: bool,
    rotations: u64,
    inline_logs: u64,
    /// From the snapshot recovered from.
    kept_from: u64,
    /// The newest time on disk, which recovery will start from.
    stored_ms: u64,
    opening: OpenTimes,
}

/// Where the time went in opening a database, in microseconds. Only measured
/// and reported: nothing depends on it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OpenTimes {
    /// Listing the files, removing unfinished ones and syncing the directory.
    pub files_us: u64,
    /// Reading the snapshots and putting the state together from them,
    /// request IDs included.
    pub snapshots_us: u64,
    /// Reading the ID files that hold IDs not yet expired.
    pub id_files_us: u64,
    /// Reading and applying the logs after the snapshot, but the newest.
    pub logs_us: u64,
    /// The newest log: reading it, looking for frames in the rest of it,
    /// writing zeros there and flushing. Or starting a log, if it is not to
    /// be written to.
    pub newest_log_us: u64,
    /// Copying the state for readers.
    pub copy_us: u64,
    /// All of it.
    pub total_us: u64,
}

fn micros(since: Instant) -> u64 {
    since.elapsed().as_micros() as u64
}

pub(crate) struct Recovered<P: Program, D: Dir> {
    pub store: Store<D>,
    pub image: Image<P>,
}

/// Recovers a database, creating an empty one if there is none. On success,
/// everything in the image is on stable storage.
pub(crate) fn open<P: Program, D: Dir>(
    dir: D,
    log_size: u64,
    window: Option<u64>,
    faults: Faults,
) -> Result<Recovered<P, D>, OpenError> {
    let mut times = OpenTimes::default();
    let begin = Instant::now();
    let log_size = whole_blocks(log_size);
    let max_batch = (log_size - BLOCK as u64).min(MAX_BATCH as u64) as usize;
    let names = dir.list()?;
    if names.iter().any(|n| n == "log") {
        return Err(OpenError::Corrupt(
            "it was made by an earlier version of dimeDB".into(),
        ));
    }
    for name in names.iter().filter(|n| n.ends_with(".tmp")) {
        dir.remove(name)?;
    }
    // What was listed may not be sure to last yet.
    dir.sync()?;
    times.files_us = micros(begin);

    let at = Instant::now();
    // Nothing else is waiting for the processors yet.
    let threads = load_threads();
    let (from, mut image, head) = load::<P, D>(&dir, &names, u64::MAX, window, threads, faults)?;
    times.snapshots_us = micros(at);
    let at = Instant::now();
    let kept_from = match head {
        Some(h) if h.window == 0 && window.is_some() => switch_floor(&image),
        Some(h) => h.kept_from,
        None => 0,
    };
    if let Some(head) = head.filter(|h| h.window != 0) {
        let present: HashSet<u64> = names.iter().filter_map(|n| generation(n, "ids-")).collect();
        let horizon = image.ids.horizon();
        image
            .ids
            .insert_many(threads, |insert| -> Result<(), OpenError> {
                for g in head.ids_from..from {
                    if !present.contains(&g) {
                        return Err(OpenError::Corrupt(format!("ID file {g} is missing")));
                    }
                    // Older ones are only there to be looked up.
                    if faults.skip_id_files || id_file_range(&dir, g)?.1 < horizon {
                        continue;
                    }
                    read_id_file::<P, D>(&dir, g, |id, recorded| {
                        if !faults.forget_ids {
                            insert(id, recorded);
                        }
                    })?;
                }
                Ok(())
            })?;
    }
    times.id_files_us = micros(at);
    let mut logs: Vec<u64> = names.iter().filter_map(|n| generation(n, "log-")).collect();
    let empty = logs.is_empty() && !names.iter().any(|n| n.starts_with("snapshot-"));
    // Older ones were left by a removal that a crash cut short.
    logs.retain(|&g| g >= from);
    logs.sort_unstable();
    if !empty && (logs.is_empty() || logs.iter().zip(from..).any(|(&g, want)| g != want)) {
        return Err(OpenError::Corrupt(format!(
            "a log is missing at or after generation {from}"
        )));
    }

    let mut current = None;
    let mut at = Instant::now();
    for (i, &g) in logs.iter().enumerate() {
        let newest = i + 1 == logs.len();
        if newest {
            times.logs_us = micros(at);
            at = Instant::now();
        }
        let skip = faults.skip_log && i == 0 && !newest;
        let file = dir.open(&log_name(g))?;
        let first_seq = image.seq + 1;
        let (log, next_seq) = Log::open::<P>(file, faults, g, first_seq, newest, |entry| {
            if skip {
                image.seq = entry.seq;
            } else {
                image.apply(entry, faults);
            }
        })?;
        debug_assert_eq!(next_seq, image.seq + 1);
        image.now_ms = image.now_ms.max(log.time_ms());
        current = Some((g, log));
    }

    if let Some(window) = window {
        image.ids.forget_before(image.now_ms.saturating_sub(window));
    }

    let (generation, log, inline) = match current {
        Some((g, log)) if log.version() == P::VERSION => (g, log, 0),
        // There is none yet, or the newest was left empty by an earlier
        // version, and stays as it is.
        older => {
            let g = older.map_or(0, |(g, _)| g + 1);
            let (log, inline) = start_log(
                &dir,
                g,
                image.seq + 1,
                log_size,
                max_batch,
                P::VERSION,
                faults,
            )?;
            (g, log, u64::from(inline))
        }
    };
    times.newest_log_us = micros(at);
    times.total_us = micros(begin);
    Ok(Recovered {
        store: Store {
            dir,
            log,
            generation,
            log_size,
            max_batch,
            version: P::VERSION,
            faults,
            failed: false,
            rotations: 0,
            inline_logs: inline,
            kept_from,
            stored_ms: image.now_ms,
            opening: times,
        },
        image,
    })
}

/// Creates log `generation`, from the spare if there is one. Says whether it
/// had to make the file there and then.
fn start_log<D: Dir>(
    dir: &D,
    generation: u64,
    first_seq: u64,
    log_size: u64,
    max_batch: usize,
    version: u32,
    faults: Faults,
) -> io::Result<(Log<D::File>, bool)> {
    let id = dir.new_id()?;
    let header = log::header(id, generation, first_seq, log_size, max_batch, version);
    let spare = match dir.open(SPARE) {
        // One of another size was left by other settings, or by a crash.
        Ok(mut file) => (file.len()? == log_size).then_some(file),
        Err(e) if e.kind() == io::ErrorKind::NotFound => None,
        Err(e) => return Err(e),
    };
    let (file, from, inline) = match spare {
        Some(mut file) => {
            file.write_at(0, &header)?;
            file.flush()?;
            (file, SPARE, false)
        }
        None => {
            let file = zeroed(dir, "inline.tmp", log_size, &header)?;
            (file, "inline.tmp", true)
        }
    };
    dir.rename(from, &log_name(generation))?;
    // Before anything is written to it that a reply will rest on.
    if !faults.rotate_no_sync {
        dir.sync()?;
    }
    let log = Log::fresh(file, id, log_size, max_batch, version, faults);
    Ok((log, inline))
}

impl<D: Dir> Store<D> {
    /// The generation of the log being written.
    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// The largest batch that [`Self::append`] takes.
    pub fn max_batch(&self) -> usize {
        self.max_batch
    }

    /// Logs started since opening.
    pub fn rotations(&self) -> u64 {
        self.rotations
    }

    /// Logs that had to be made while a batch waited, there being no spare.
    pub fn inline_logs(&self) -> u64 {
        self.inline_logs
    }

    /// True once a write or flush has failed.
    pub fn is_poisoned(&self) -> bool {
        self.failed || self.log.is_poisoned()
    }

    /// What became of a request ID made since this is on record, as of
    /// opening.
    /// Where the time went in opening.
    pub fn open_times(&self) -> OpenTimes {
        self.opening
    }

    /// Counts the time taken to copy the state for readers.
    pub(crate) fn note_copy(&mut self, copy_us: u64) {
        self.opening.copy_us = copy_us;
        self.opening.total_us += copy_us;
    }

    pub fn kept_from(&self) -> u64 {
        self.kept_from
    }

    /// Writes one batch, judged by times up to `time_ms`, and flushes it,
    /// starting a new log first if need be.
    pub fn append(
        &mut self,
        first_seq: u64,
        count: u32,
        payload: &[u8],
        time_ms: u64,
    ) -> io::Result<()> {
        if self.is_poisoned() {
            return Err(io::Error::other("an earlier write or flush failed"));
        }
        if !self.log.fits(payload.len()) {
            self.rotate(first_seq)?;
        }
        self.log.append(first_seq, count, payload, time_ms)?;
        self.stored_ms = self.stored_ms.max(time_ms);
        Ok(())
    }

    /// The newest time on disk: a recovery starts from no earlier one.
    pub fn stored_ms(&self) -> u64 {
        self.stored_ms
    }

    /// Starts the next log now. `first_seq` is the next change's.
    pub fn rotate(&mut self, first_seq: u64) -> io::Result<()> {
        if self.is_poisoned() {
            return Err(io::Error::other("an earlier write or flush failed"));
        }
        let next = self.generation + 1;
        match start_log(
            &self.dir,
            next,
            first_seq,
            self.log_size,
            self.max_batch,
            self.version,
            self.faults,
        ) {
            Ok((log, inline)) => {
                self.log = log;
                self.generation = next;
                self.rotations += 1;
                self.inline_logs += u64::from(inline);
                Ok(())
            }
            Err(e) => {
                self.failed = true;
                Err(e)
            }
        }
    }
}

/// Makes the file the next log will use, unless there is one.
pub fn ensure_spare<D: Dir>(dir: &D, log_size: u64) -> io::Result<()> {
    let log_size = whole_blocks(log_size);
    match dir.open(SPARE) {
        Ok(mut file) => {
            if file.len()? == log_size {
                return Ok(());
            }
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    zeroed(dir, "spare.tmp", log_size, &[])?;
    // Whoever uses it syncs the directory.
    dir.rename("spare.tmp", SPARE)
}

/// A snapshot just made.
#[derive(Debug, Clone, Copy)]
pub struct Built {
    /// The size of its file.
    pub bytes: u64,
    /// The size of the whole snapshot it is, or builds on: about what the next
    /// whole one will need.
    pub room: u64,
    /// It was made now, and holds all the state.
    pub full: bool,
    /// It was made now, and holds what changed.
    pub delta: bool,
    /// What became of a request ID made since this is on record.
    pub kept_from: u64,
}

/// Changes, without those that a later one to the same part stands in for.
struct Compacted<P: Program> {
    /// In the order they were made, with `None` where one was left out.
    changes: Vec<Option<P::Change>>,
    /// Where the latest change to each part is.
    latest: HashMap<P::Part, usize>,
}

impl<P: Program> Compacted<P> {
    fn new() -> Self {
        Compacted {
            changes: Vec::new(),
            latest: HashMap::new(),
        }
    }

    fn push(&mut self, change: P::Change, faults: Faults) {
        if let Some(part) = P::part(&change) {
            let here = self.changes.len();
            match self.latest.entry(part) {
                Latest::Occupied(mut at) => {
                    if faults.keep_first_change {
                        return;
                    }
                    self.changes[at.insert(here)] = None;
                }
                Latest::Vacant(at) => {
                    at.insert(here);
                }
            }
        }
        self.changes.push(Some(change));
    }

    fn encode(&self, out: &mut Vec<u8>) {
        let kept = self.changes.iter().flatten();
        put_u64(out, kept.clone().count() as u64);
        for change in kept {
            P::encode_change(change, out);
        }
    }
}

/// The ID files of these logs, each with when its newest ID was made.
fn id_file_ranges<D: Dir>(dir: &D, logs: Range<u64>) -> Result<Vec<(u64, u64)>, OpenError> {
    logs.map(|g| Ok((g, id_file_range(dir, g)?.1))).collect()
}

/// Reads the closed logs `logs`, which follow change `seq`, handing every entry
/// to `each`. With a window, writes each log's ID file and notes it in `files`.
/// Returns the last change in them, having checked that the next log starts
/// where they end, and the newest time their frames record.
fn read_closed_logs<P: Program, D: Dir>(
    dir: &D,
    logs: Range<u64>,
    mut seq: u64,
    window: Option<u64>,
    faults: Faults,
    files: &mut Vec<(u64, u64)>,
    mut each: impl FnMut(Entry<P>),
) -> Result<(u64, u64), OpenError> {
    let mut time_ms = 0;
    for g in logs.clone() {
        let file = dir.open(&log_name(g))?;
        let mut ids = IdFile::new();
        let (log, next) = Log::open::<P>(file, faults, g, seq + 1, false, |entry| {
            if window.is_some() {
                ids.push(&entry);
            }
            each(entry)
        })?;
        seq = next - 1;
        time_ms = time_ms.max(log.time_ms());
        if window.is_some() {
            write_id_file::<P, D>(dir, g, &ids, faults)?;
            files.push((g, ids.newest));
        }
    }
    // The next log says where it starts. If the closed logs do not reach that
    // far, something is lost, and they must not be removed.
    let up_to = logs.end;
    let mut next = dir.open(&log_name(up_to))?;
    let starts = log::first_seq(&mut next)?;
    if starts != seq + 1 {
        return Err(OpenError::Corrupt(format!(
            "log {up_to} starts at change {starts}, but those before it end at {seq}"
        )));
    }
    // The ID files' names must last before a snapshot names them.
    if window.is_some() && !logs.is_empty() {
        dir.sync()?;
    }
    Ok((seq, time_ms))
}

/// What the snapshot of `up_to` says about request IDs with a window. `so_far`
/// holds the horizon, time and kept-from of what it is made from, and `files`
/// the ID files it might rely on.
fn expiring(
    window: u64,
    limits: &Limits,
    times: Times,
    faults: Faults,
    so_far: &Head,
    files: &[(u64, u64)],
    up_to: u64,
) -> Head {
    let mut horizon = (so_far.horizon)
        .max(so_far.now_ms.saturating_sub(window))
        .max(times.horizon)
        .max(times.now_ms.saturating_sub(window));
    if faults.forget_early {
        horizon = horizon.max(so_far.now_ms);
    }
    let keep = limits.lookup_window_ms.unwrap_or(window).max(window);
    let kept_from = so_far
        .kept_from
        .max(times.now_ms.max(so_far.now_ms).saturating_sub(keep));
    // Files older than both are no longer needed.
    let needed = kept_from.min(horizon);
    let ids_from = files
        .iter()
        .find(|&&(_, newest)| newest >= needed)
        .map_or(up_to, |&(g, _)| g);
    Head {
        window,
        horizon,
        ids_from,
        kept_from,
        ..*so_far
    }
}

/// Puts a finished snapshot in place, and waits until it is sure to last.
fn write_snapshot<D: Dir>(
    dir: &D,
    generation: u64,
    bytes: &[u8],
    faults: Faults,
) -> Result<(), OpenError> {
    let mut file = dir.create("snapshot.tmp")?;
    file.write_at(0, bytes)?;
    if !faults.snapshot_no_flush {
        file.flush()?;
    }
    dir.rename("snapshot.tmp", &snapshot_name(generation))?;
    if faults.prune_early {
        remove_unneeded(dir, generation, faults, &mut |_| {})?;
    }
    dir.sync()?;
    Ok(())
}

/// Writes the snapshot of `up_to`, which must be the generation of a log that
/// has been started: the state after every log before it, whole or as what
/// changed, as `policy` has it. Returns `None` if there is already one that
/// new, unless `refresh` asks for what it says about request IDs to be brought
/// up to date, as time has passed. `limits` must be those the database was
/// opened with, and `times` from its writer.
pub fn build_snapshot<P: Program, D: Dir>(
    dir: &D,
    up_to: u64,
    limits: &Limits,
    times: Times,
    faults: Faults,
    refresh: bool,
    policy: SnapshotPolicy,
) -> Result<Option<Built>, OpenError> {
    let names = dir.list()?;
    let newest = names
        .iter()
        .filter_map(|n| generation(n, "snapshot-"))
        .max();
    if up_to == 0 || newest.is_some_and(|g| g > up_to || (g == up_to && !refresh)) {
        return Ok(None);
    }
    let window = limits.retry_window_ms;
    if newest == Some(up_to) {
        let (head, _) = snapshot_header(dir, up_to)?;
        match window {
            // Time changes nothing in it.
            None if head.window == 0 => return Ok(None),
            Some(w) if head.window == w => {
                return renew(dir, up_to, limits, times, faults).map(Some);
            }
            // The settings changed: write it whole.
            _ => {}
        }
    } else if let Some(newest) = newest
        && policy.max_deltas > 0
    {
        let links = chain(dir, newest)?;
        // A change of window or of the program's version starts again from
        // the whole state.
        let same = links
            .last()
            .is_some_and(|l| l.head.window == window.unwrap_or(0))
            && links.iter().all(|l| l.head.version == P::VERSION);
        if same
            && let Some(built) =
                build_delta::<P, D>(dir, up_to, limits, times, faults, policy, &links)?
        {
            return Ok(Some(built));
        }
    }
    write_whole::<P, D>(dir, &names, up_to, limits, times, faults).map(Some)
}

/// Writes the whole state as the snapshot of `up_to`, as [`build_snapshot`]
/// does when one is due, also in place of a delta of `up_to`. Returns `None`
/// if that snapshot is already whole, and made with these settings by this
/// version of the program.
pub fn build_whole<P: Program, D: Dir>(
    dir: &D,
    up_to: u64,
    limits: &Limits,
    times: Times,
    faults: Faults,
) -> Result<Option<Built>, OpenError> {
    let names = dir.list()?;
    if names
        .iter()
        .any(|n| generation(n, "snapshot-") == Some(up_to))
    {
        let (head, _) = snapshot_header(dir, up_to)?;
        if head.prev.is_none()
            && head.version == P::VERSION
            && head.window == limits.retry_window_ms.unwrap_or(0)
        {
            return Ok(None);
        }
    }
    write_whole::<P, D>(dir, &names, up_to, limits, times, faults).map(Some)
}

/// The whole state after every log before `up_to`, put together from the
/// files, and written as its snapshot.
fn write_whole<P: Program, D: Dir>(
    dir: &D,
    names: &[String],
    up_to: u64,
    limits: &Limits,
    times: Times,
    faults: Faults,
) -> Result<Built, OpenError> {
    let window = limits.retry_window_ms;
    // On one thread: this runs beside the application.
    let (from, mut image, base) = load::<P, D>(dir, names, up_to + 1, window, 1, faults)?;
    let switched = window.is_some() && base.is_some_and(|b| b.window == 0);
    let floor = if switched { switch_floor(&image) } else { 0 };
    // The ID files this one may rely on, and when the newest ID in each was
    // made.
    let mut files = match base.filter(|b| b.window != 0) {
        Some(base) => id_file_ranges(dir, base.ids_from..from)?,
        None => Vec::new(),
    };
    let seq = image.seq;
    let (_, time_ms) =
        read_closed_logs::<P, D>(dir, from..up_to, seq, window, faults, &mut files, |entry| {
            match window {
                // The IDs go to an ID file instead.
                Some(_) => image.advance(&entry),
                None => image.apply(entry, faults),
            }
        })?;
    image.now_ms = image.now_ms.max(time_ms);

    let head = match window {
        None => Head {
            ids_from: up_to,
            ..Head::default()
        },
        Some(w) => {
            let so_far = Head {
                horizon: image.ids.horizon(),
                now_ms: image.now_ms,
                kept_from: base.map_or(0, |b| b.kept_from).max(floor),
                ..Head::default()
            };
            expiring(w, limits, times, faults, &so_far, &files, up_to)
        }
    };
    let bytes = image.encode(up_to, &head);
    write_snapshot(dir, up_to, &bytes, faults)?;
    Ok(Built {
        bytes: bytes.len() as u64,
        room: bytes.len() as u64,
        full: true,
        delta: false,
        kept_from: head.kept_from,
    })
}

/// Writes the snapshot of `up_to` as the changes since the last of `links`, or,
/// if that chain is as long as it may get, since its whole snapshot, taking in
/// the deltas between. `None`, with nothing written, if the whole state is due.
fn build_delta<P: Program, D: Dir>(
    dir: &D,
    up_to: u64,
    limits: &Limits,
    times: Times,
    faults: Faults,
    policy: SnapshotPolicy,
    links: &[Link],
) -> Result<Option<Built>, OpenError> {
    let (Some(&whole), Some(&last)) = (links.first(), links.last()) else {
        return Ok(None);
    };
    let window = limits.retry_window_ms;
    let deltas = &links[1..];
    let merge = deltas.len() >= policy.max_deltas;
    let mut changes = Compacted::<P>::new();
    let mut ids = IdFile::new();
    if merge {
        let mut seq = whole.head.seq;
        for link in deltas {
            let head = read_delta::<P, D>(
                dir,
                link.generation,
                seq,
                window,
                |change| changes.push(change, faults),
                |id, r| ids.add::<P>(id, r.command_hash, r.seq, &r.reply),
            )?;
            seq = head.seq;
        }
    }
    let mut files = match window {
        Some(_) => id_file_ranges(dir, last.head.ids_from..last.generation)?,
        None => Vec::new(),
    };
    let mut now_ms = last.head.now_ms;
    let (seq, time_ms) = read_closed_logs::<P, D>(
        dir,
        last.generation..up_to,
        last.head.seq,
        window,
        faults,
        &mut files,
        |entry| {
            now_ms = now_ms.max(entry.now_ms);
            // With a window they go to ID files instead.
            if window.is_none() && !faults.delta_no_ids {
                ids.push(&entry);
            }
            for change in entry.changes {
                changes.push(change, faults);
            }
        },
    )?;
    now_ms = now_ms.max(time_ms);

    let on = if merge { whole } else { last };
    let about_ids = match window {
        None => Head {
            ids_from: up_to,
            ..Head::default()
        },
        Some(w) => {
            let so_far = Head {
                now_ms,
                ..last.head
            };
            expiring(w, limits, times, faults, &so_far, &files, up_to)
        }
    };
    let head = Head {
        seq,
        now_ms,
        prev: Some(on.generation),
        prev_seq: on.head.seq,
        version: P::VERSION,
        ..about_ids
    };
    let mut bytes = head.start(up_to);
    changes.encode(&mut bytes);
    put_u64(&mut bytes, ids.count);
    bytes.extend_from_slice(&ids.body);
    seal(&mut bytes);

    let others: u64 = if merge {
        0
    } else {
        deltas.iter().map(|l| l.bytes).sum()
    };
    let total = others + bytes.len() as u64;
    if u128::from(total) * 100 > u128::from(whole.bytes) * u128::from(policy.full_percent) {
        return Ok(None);
    }
    write_snapshot(dir, up_to, &bytes, faults)?;
    Ok(Some(Built {
        bytes: bytes.len() as u64,
        room: whole.bytes,
        full: false,
        delta: true,
        kept_from: head.kept_from,
    }))
}

/// Writes the snapshot of `up_to` again, with what it says about request IDs
/// brought up to date. Its changes or state stay as they are.
fn renew<D: Dir>(
    dir: &D,
    up_to: u64,
    limits: &Limits,
    times: Times,
    faults: Faults,
) -> Result<Built, OpenError> {
    let damaged = || OpenError::Corrupt(format!("snapshot {up_to} is damaged"));
    let old = read_whole(&mut dir.open(&snapshot_name(up_to))?)?;
    let (was, end) = check_snapshot(&old, up_to).ok_or_else(damaged)?;
    let files = id_file_ranges(dir, was.ids_from..up_to)?;
    let head = expiring(was.window, limits, times, faults, &was, &files, up_to);
    let mut bytes = head.start(up_to);
    bytes.extend_from_slice(&old[SNAPSHOT_HEADER..end]);
    seal(&mut bytes);
    write_snapshot(dir, up_to, &bytes, faults)?;
    let room = chain(dir, up_to)?[0].bytes;
    Ok(Built {
        bytes: bytes.len() as u64,
        room,
        full: false,
        delta: false,
        kept_from: head.kept_from,
    })
}

/// What [`backup`] copied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Copied {
    /// The log the copy starts writing to, empty in it: it holds every change
    /// stored before that log.
    pub generation: u64,
    /// Files written.
    pub files: u64,
    /// Bytes in them.
    pub bytes: u64,
}

/// The name a backup's file has until it is complete.
const BACKUP_TMP: &str = "backup.tmp";

/// Copies to `to`, which must be empty, what recovery needs of the state before
/// log `up_to`, which must have been started: the newest snapshot up to it and
/// those it builds on, the ID files it names, the logs from it to `up_to`, and
/// log `up_to` with nothing in it. Opened, the copy is the database as it was
/// when that log was started.
///
/// Only reads `dir`. Must not run beside [`build_snapshot`], [`build_whole`]
/// or [`prune`], which replace and remove what it copies; [`Store::append`] and
/// [`Store::rotate`] may run beside it.
///
/// Every file is flushed and its name synced before the next is written, the
/// empty log first and the newest snapshot last. Cut short, the copy refuses to
/// open, or opens empty if not even the first file lasted.
pub fn backup<D: Dir, B: Dir>(
    dir: &D,
    to: &B,
    up_to: u64,
    faults: Faults,
) -> Result<Copied, OpenError> {
    if to.list()?.iter().any(|n| n != "LOCK") {
        return Err(OpenError::Settings(
            "a backup must be made in an empty directory".into(),
        ));
    }
    let newest = dir
        .list()?
        .iter()
        .filter_map(|n| generation(n, "snapshot-"))
        .filter(|&g| g <= up_to)
        .max();
    let links = match newest {
        Some(g) => chain(dir, g)?,
        None => Vec::new(),
    };
    let from = newest.unwrap_or(0);
    let mut copied = Copied {
        generation: up_to,
        files: 0,
        bytes: 0,
    };

    // The log to go on with, as it was started. Every later file is needed to
    // reach it, so until the last is there, the copy does not open.
    let mut log = dir.open(&log_name(up_to))?;
    let len = log.len()?.next_multiple_of(BLOCK as u64);
    let mut header = vec![0; BLOCK];
    log.read_at(0, &mut header)?;
    let mut file = to.create(BACKUP_TMP)?;
    file.write_at(0, &header)?;
    // Unwritten space reads as zeros.
    if len > BLOCK as u64 {
        file.write_at(len - BLOCK as u64, &[0; BLOCK])?;
    }
    finish(to, file, &log_name(up_to), faults)?;
    copied.files += 1;
    copied.bytes += len;

    let mut names: Vec<String> = (from..up_to).map(log_name).collect();
    if let Some(head) = links.last().map(|l| l.head).filter(|h| h.window != 0) {
        names.extend((head.ids_from..from).map(ids_name));
    }
    // The whole one first, and the newest last.
    names.extend(links.iter().map(|l| snapshot_name(l.generation)));
    for name in names {
        copied.bytes += copy_file(dir, to, &name, faults)?;
        copied.files += 1;
    }
    if !faults.backup_no_sync {
        to.sync()?;
    }
    Ok(copied)
}

/// Copies one file of `dir` to `to`, and says how long it is.
fn copy_file<D: Dir, B: Dir>(
    dir: &D,
    to: &B,
    name: &str,
    faults: Faults,
) -> Result<u64, OpenError> {
    let mut from = dir.open(name)?;
    let len = from.len()?;
    let mut file = to.create(BACKUP_TMP)?;
    let mut chunk = vec![0; (1 << 20).min(len as usize)];
    let mut at = 0;
    while at < len {
        let n = (len - at).min(chunk.len() as u64) as usize;
        from.read_at(at, &mut chunk[..n])?;
        file.write_at(at, &chunk[..n])?;
        at += n as u64;
    }
    finish(to, file, name, faults)?;
    Ok(len)
}

/// Gives a copied file its name, once it is sure to last, and makes sure the
/// name lasts before anything else is copied.
fn finish<B: Dir>(to: &B, mut file: B::File, name: &str, faults: Faults) -> io::Result<()> {
    file.flush()?;
    to.rename(BACKUP_TMP, name)?;
    if !faults.backup_no_sync {
        to.sync()?;
    }
    Ok(())
}

/// Removes what the newest snapshot up to `up_to` makes unnecessary. Only call
/// this once [`build_snapshot`] has succeeded for `up_to`, or [`Dir::sync`] has
/// since found that snapshot there. Before removing anything, tells `note` from
/// when that snapshot keeps request IDs on record.
pub fn prune<D: Dir>(
    dir: &D,
    up_to: u64,
    faults: Faults,
    note: &mut dyn FnMut(u64),
) -> Result<(), OpenError> {
    if remove_unneeded(dir, up_to, faults, note)? {
        dir.sync()?;
    }
    Ok(())
}

/// [`prune`] without the sync. Says whether anything was removed.
fn remove_unneeded<D: Dir>(
    dir: &D,
    up_to: u64,
    faults: Faults,
    note: &mut dyn FnMut(u64),
) -> Result<bool, OpenError> {
    let names = dir.list()?;
    let snapshots = names.iter().filter_map(|n| generation(n, "snapshot-"));
    let Some(newest) = snapshots.filter(|&g| g <= up_to).max() else {
        return Ok(false);
    };
    let head = snapshot_head(dir, newest)?;
    note(head.kept_from);
    let ids_from = if faults.drop_id_files {
        newest
    } else {
        head.ids_from
    };
    // The newest needs every snapshot it builds on.
    let built_on: HashSet<u64> = if faults.drop_chain {
        HashSet::new()
    } else {
        chain(dir, newest)?.iter().map(|l| l.generation).collect()
    };
    let mut removed = false;
    for name in &names {
        let unneeded = if let Some(g) = generation(name, "snapshot-") {
            g < newest && !built_on.contains(&g)
        } else if let Some(g) = generation(name, "log-") {
            g < newest
        } else if let Some(g) = generation(name, "ids-") {
            g < ids_from
        } else {
            false
        };
        if unneeded {
            dir.remove(name)?;
            removed = true;
        }
    }
    Ok(removed)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The simulator's databases are too small to fill a batch or start
    /// threads, so this does.
    #[test]
    fn filing_ids_together_keeps_what_one_at_a_time_would() {
        // More than a batch, then enough again to be worth threads.
        const COUNT: u64 = (LOAD_BATCH + 3 * LOAD_ALONE) as u64;
        // The last IDs repeat the first, which the later must replace.
        const KEYS: u64 = COUNT - 1000;
        let id = |n: u64| {
            let key = n % KEYS;
            u128::from(1000 + key / 50_000 * 10) << 80 | u128::from(key)
        };
        let recorded = |n: u64| Recorded {
            command_hash: id(n),
            seq: n,
            reply: n,
        };
        // Without a window, and with one whose horizon is past some of them.
        for window in [None, Some(320)] {
            let mut one: Ids<u64> = Ids::new(window);
            one.forget_before(1055);
            for n in 0..COUNT {
                one.insert(id(n), recorded(n));
            }
            for threads in [1, 3, 8] {
                let mut many: Ids<u64> = Ids::new(window);
                many.forget_before(1055);
                many.insert_many(threads, |insert| {
                    for n in 0..COUNT {
                        insert(id(n), recorded(n));
                    }
                });
                for n in 0..KEYS {
                    assert_eq!(
                        many.get(id(n)).map(|r| r.seq),
                        one.get(id(n)).map(|r| r.seq),
                        "ID {n}, {threads} threads, window {window:?}"
                    );
                }
                assert_eq!(many.iter().count(), one.iter().count());
            }
            let kept = one.iter().count() as u64;
            match window {
                None => assert_eq!(kept, KEYS),
                Some(_) => assert!(0 < kept && kept < KEYS, "{kept}"),
            }
        }
    }
}

//! The database's files: a run of logs, and snapshots that let recovery start
//! part of the way along it.
//!
//! ```text
//! log-G        the changes of generation G
//! snapshot-G   the state after every log before generation G
//! ids-G        the request IDs of log G, and their replies (with a window)
//! spare        zeros, ready to become the next log
//! *.tmp        unfinished; removed on open
//! ```
//!
//! A new log is started when a batch does not fit in the current one, which
//! means after the current one's last batch was flushed. So only the newest log
//! can end in an unfinished write.
//!
//! A snapshot is made from the older snapshot and the closed logs, not from the
//! state in use, so making it holds up nothing. It costs a third copy of the
//! state for as long as it takes. Old files are removed only once the snapshot
//! is sure to last.
//!
//! Without a retry window, a snapshot holds every request ID, and replaces all
//! the logs before it.
//!
//! With one, a snapshot records the horizon: IDs made before it are refused from
//! then on, whatever the clock or the window later say. It does not store the
//! IDs in the logs before it. Each log's IDs and replies are copied to an ID
//! file before the snapshot is written, and the log is removed after. An ID file
//! is kept as long as its IDs can be retried or looked up
//! ([`Limits::lookup_window_ms`]). A snapshot names the first ID file it relies
//! on, so opening finds out if one is missing. It reads those that hold IDs
//! newer than the horizon. Only IDs already stored in an older snapshot made
//! without a window, which no ID file holds, are copied to the next until they
//! expire.
//!
//! Nothing here starts a thread. [`Store::append`] belongs to whoever commits;
//! [`ensure_spare`], [`build_snapshot`] and [`prune`] may run beside it, on
//! one other thread.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::hash::{BuildHasher, RandomState};
use std::io;

use crate::core::{Faults, Limits, key_time};
use crate::disk::{Dir, Disk};
use crate::log::{self, BLOCK, Entry, Log, MAX_BATCH, OpenError};
use crate::program::Program;
use crate::wire::{Reader, put_u32, put_u64, put_u128};

/// The smallest log: a header, and one block to write batches in.
pub const MIN_LOG: u64 = 2 * BLOCK as u64;

const SNAPSHOT_MAGIC: u64 = u64::from_le_bytes(*b"somesna3");
/// Before request IDs could expire, and before ID files.
const OLD_SNAPSHOT_MAGICS: [[u8; 8]; 2] = [*b"somesnap", *b"somesna2"];
/// magic, generation, last change, time, retry window, horizon, first ID file,
/// kept from, body length
const SNAPSHOT_HEADER: usize = 9 * 8;
const IDS_MAGIC: u64 = u64::from_le_bytes(*b"someids1");
/// magic, generation, oldest key, newest key, count, body length, and a
/// checksum of those
const IDS_HEADER: usize = 6 * 8 + 4;
const SPARE: &str = "spare";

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

    /// The group and table for an ID.
    fn place(&self, id: u128) -> (u64, usize) {
        let (group, tables) = match self.slice {
            Some(slice) => (key_time(id) / slice, Self::GROUP_TABLES),
            None => (0, Self::TABLES),
        };
        (group, self.pick.hash_one(id) as usize % tables)
    }

    pub fn get(&self, id: u128) -> Option<&Recorded<R>> {
        let (group, table) = self.place(id);
        self.groups.get(&group)?[table].get(&id)
    }

    /// An ID older than the horizon is not kept: it can only come from an old
    /// log, and is refused whether it is remembered or not.
    pub fn insert(&mut self, id: u128, recorded: Recorded<R>) {
        if self.slice.is_some() && key_time(id) < self.horizon {
            return;
        }
        let (group, table) = self.place(id);
        let tables = match self.slice {
            Some(_) => Self::GROUP_TABLES,
            None => Self::TABLES,
        };
        self.groups
            .entry(group)
            .or_insert_with(|| (0..tables).map(|_| HashMap::new()).collect())[table]
            .insert(id, recorded);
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

/// What the writer knows of the time, which a snapshot may rely on.
#[derive(Debug, Clone, Copy, Default)]
pub struct Times {
    /// The newest time it has judged anything by.
    pub now_ms: u64,
    /// It refuses IDs made before this.
    pub horizon: u64,
}

/// What a snapshot says besides the state.
#[derive(Debug, Clone, Copy, Default)]
struct Head {
    /// The retry window it was made with, or 0.
    window: u64,
    /// IDs made before this are refused.
    horizon: u64,
    /// The first ID file it relies on: all from here to its generation exist.
    ids_from: u64,
    /// What became of a request ID made since this is still on record.
    kept_from: u64,
}

/// The request IDs of one log, and their replies, as an ID file.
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
        put_u128(&mut self.body, entry.request_id);
        put_u128(&mut self.body, entry.command_hash);
        put_u64(&mut self.body, entry.seq);
        P::encode_reply(&entry.reply, &mut self.body);
        self.count += 1;
        let time = key_time(entry.request_id);
        self.oldest = self.oldest.min(time);
        self.newest = self.newest.max(time);
    }

    fn encode(&self, generation: u64) -> Vec<u8> {
        let mut out = Vec::with_capacity(IDS_HEADER + self.body.len() + 4);
        put_u64(&mut out, IDS_MAGIC);
        put_u64(&mut out, generation);
        put_u64(&mut out, self.oldest);
        put_u64(&mut out, self.newest);
        put_u64(&mut out, self.count);
        put_u64(&mut out, self.body.len() as u64);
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

fn write_id_file<D: Dir>(dir: &D, generation: u64, ids: &IdFile, faults: Faults) -> io::Result<()> {
    let mut file = dir.create("ids.tmp")?;
    file.write_at(0, &ids.encode(generation))?;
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
    let (_count, _len, crc) = (r.u64(), r.u64(), r.u32());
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
    let (count, len, _) = (r.u64(), r.u64(), r.u32());
    let (Some(count), Some(len)) = (count, len) else {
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
    let mut r = Reader::new(&bytes[IDS_HEADER..end]);
    for _ in 0..count {
        let mut read = || -> Option<(u128, Recorded<P::Reply>)> {
            let id = r.u128()?;
            Some((
                id,
                Recorded {
                    command_hash: r.u128()?,
                    seq: r.u64()?,
                    reply: P::decode_reply(&mut r)?,
                },
            ))
        };
        let (id, recorded) = read().ok_or_else(damaged)?;
        each(id, recorded);
    }
    if !r.is_empty() {
        return Err(damaged());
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

    /// The file holding this as the snapshot of `generation`, with the request
    /// IDs remembered here that have not expired.
    fn encode(&self, generation: u64, head: &Head) -> Vec<u8> {
        let mut out = Vec::new();
        put_u64(&mut out, SNAPSHOT_MAGIC);
        put_u64(&mut out, generation);
        put_u64(&mut out, self.seq);
        put_u64(&mut out, self.now_ms);
        put_u64(&mut out, head.window);
        put_u64(&mut out, head.horizon);
        put_u64(&mut out, head.ids_from);
        put_u64(&mut out, head.kept_from);
        put_u64(&mut out, 0); // The body's length, filled in below.
        P::encode_state(&self.state, &mut out);
        let count_at = out.len();
        put_u64(&mut out, 0); // How many IDs, likewise.
        let mut count = 0u64;
        for (&id, r) in self.ids.iter() {
            if head.window != 0 && key_time(id) < head.horizon {
                continue;
            }
            put_u128(&mut out, id);
            put_u128(&mut out, r.command_hash);
            put_u64(&mut out, r.seq);
            P::encode_reply(&r.reply, &mut out);
            count += 1;
        }
        out[count_at..count_at + 8].copy_from_slice(&count.to_le_bytes());
        let body = (out.len() - SNAPSHOT_HEADER) as u64;
        out[SNAPSHOT_HEADER - 8..SNAPSHOT_HEADER].copy_from_slice(&body.to_le_bytes());
        let crc = crc32c::crc32c(&out);
        put_u32(&mut out, crc);
        out.resize(out.len().next_multiple_of(BLOCK), 0);
        out
    }

    /// An intact snapshot of `generation`, to be read with this retry window,
    /// and what it says besides the state.
    fn decode(
        bytes: &[u8],
        generation: u64,
        window: Option<u64>,
        faults: Faults,
    ) -> Result<(Self, Head), OpenError> {
        let damaged = || OpenError::Corrupt(format!("snapshot {generation} is damaged"));
        if OLD_SNAPSHOT_MAGICS.iter().any(|m| bytes.starts_with(m)) {
            return Err(OpenError::Corrupt(
                "it was made by an earlier version of somedb".into(),
            ));
        }
        let (head, body) = Self::check(bytes, generation).ok_or_else(damaged)?;
        // IDs it left out could be applied again if nothing refused them.
        if head.window != 0 && window.is_none() {
            return Err(OpenError::Settings(
                "this database forgets request IDs; open it with a retry window".into(),
            ));
        }
        let mut image = Self::new(window);
        image.ids.forget_before(head.horizon);
        image.read(bytes, body, faults).ok_or_else(damaged)?;
        Ok((image, head))
    }

    /// The header, and where the body ends, if the header and checksum are
    /// right.
    fn check(bytes: &[u8], generation: u64) -> Option<(Head, usize)> {
        let mut r = Reader::new(bytes);
        if r.u64()? != SNAPSHOT_MAGIC || r.u64()? != generation {
            return None;
        }
        let (_seq, _now) = (r.u64()?, r.u64()?);
        let (window, horizon) = (r.u64()?, r.u64()?);
        let (ids_from, kept_from) = (r.u64()?, r.u64()?);
        let body = usize::try_from(r.u64()?).ok()?;
        let end = SNAPSHOT_HEADER.checked_add(body)?;
        let crc = Reader::new(bytes.get(end..)?).u32()?;
        let head = Head {
            window,
            horizon,
            ids_from,
            kept_from,
        };
        (crc == crc32c::crc32c(&bytes[..end]) && ids_from <= generation).then_some((head, end))
    }

    /// Fills this in from a snapshot that [`Self::check`] has passed.
    fn read(&mut self, bytes: &[u8], end: usize, faults: Faults) -> Option<()> {
        // After the magic and the generation.
        let mut r = Reader::new(&bytes[2 * 8..]);
        self.seq = r.u64()?;
        self.now_ms = r.u64()?;
        let mut r = Reader::new(&bytes[SNAPSHOT_HEADER..end]);
        self.state = P::decode_state(&mut r)?;
        for _ in 0..r.u64()? {
            let id = r.u128()?;
            let recorded = Recorded {
                command_hash: r.u128()?,
                seq: r.u64()?,
                reply: P::decode_reply(&mut r)?,
            };
            if !faults.forget_ids {
                self.ids.insert(id, recorded);
            }
        }
        r.is_empty().then_some(())
    }
}

/// The newest snapshot before `limit`, or nothing at all, which is generation 0.
/// Also returns what the snapshot says besides the state.
fn load<P: Program, D: Dir>(
    dir: &D,
    names: &[String],
    limit: u64,
    window: Option<u64>,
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
    let bytes = read_whole(&mut dir.open(&snapshot_name(found))?)?;
    // It was flushed before it was given its name, so no crash damages it.
    let (image, head) = Image::decode(&bytes, found, window, faults)?;
    Ok((found, image, Some(head)))
}

fn read_whole(file: &mut impl Disk) -> Result<Vec<u8>, OpenError> {
    let len = usize::try_from(file.len()?)
        .map_err(|_| OpenError::Corrupt("a file is too large".into()))?;
    let mut bytes = vec![0; len];
    file.read_at(0, &mut bytes)?;
    Ok(bytes)
}

/// What the snapshot of `generation` says besides the state.
fn snapshot_head<P: Program, D: Dir>(dir: &D, generation: u64) -> Result<Head, OpenError> {
    let damaged = || OpenError::Corrupt(format!("snapshot {generation} is damaged"));
    let mut file = dir.open(&snapshot_name(generation))?;
    if file.len()? < SNAPSHOT_HEADER as u64 {
        return Err(damaged());
    }
    let mut head = [0; SNAPSHOT_HEADER];
    file.read_at(0, &mut head)?;
    let mut r = Reader::new(&head);
    if r.u64() != Some(SNAPSHOT_MAGIC) || r.u64() != Some(generation) {
        return Err(damaged());
    }
    let (_seq, _now) = (r.u64(), r.u64());
    if r.u64() == Some(0) {
        // Without a window it holds every ID, and needs no ID file.
        return Ok(Head {
            ids_from: generation,
            ..Head::default()
        });
    }
    // Files are removed on the strength of what it says, so check all of it.
    let bytes = read_whole(&mut file)?;
    let (head, _) = Image::<P>::check(&bytes, generation).ok_or_else(damaged)?;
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
    faults: Faults,
    /// Starting a new log failed.
    failed: bool,
    rotations: u64,
    inline_logs: u64,
    /// From the snapshot recovered from.
    kept_from: u64,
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
    let log_size = whole_blocks(log_size);
    let max_batch = (log_size - BLOCK as u64).min(MAX_BATCH as u64) as usize;
    let names = dir.list()?;
    if names.iter().any(|n| n == "log") {
        return Err(OpenError::Corrupt(
            "it was made by an earlier version of somedb".into(),
        ));
    }
    for name in names.iter().filter(|n| n.ends_with(".tmp")) {
        dir.remove(name)?;
    }
    // What was listed may not be sure to last yet.
    dir.sync()?;

    let (from, mut image, head) = load::<P, D>(&dir, &names, u64::MAX, window, faults)?;
    let kept_from = match head {
        Some(h) if h.window == 0 && window.is_some() => switch_floor(&image),
        Some(h) => h.kept_from,
        None => 0,
    };
    if let Some(head) = head.filter(|h| h.window != 0) {
        let present: HashSet<u64> = names.iter().filter_map(|n| generation(n, "ids-")).collect();
        for g in head.ids_from..from {
            if !present.contains(&g) {
                return Err(OpenError::Corrupt(format!("ID file {g} is missing")));
            }
            // Older ones are only there to be looked up.
            if faults.skip_id_files || id_file_range(&dir, g)?.1 < image.ids.horizon() {
                continue;
            }
            read_id_file::<P, D>(&dir, g, |id, recorded| {
                if !faults.forget_ids {
                    image.ids.insert(id, recorded);
                }
            })?;
        }
    }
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
    for (i, &g) in logs.iter().enumerate() {
        let newest = i + 1 == logs.len();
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
        current = Some((g, log));
    }

    if let Some(window) = window {
        image.ids.forget_before(image.now_ms.saturating_sub(window));
    }

    let (generation, log, inline) = match current {
        Some((g, log)) => (g, log, 0),
        None => {
            let (log, inline) = start_log(&dir, 0, 1, log_size, max_batch, faults)?;
            (0, log, u64::from(inline))
        }
    };
    Ok(Recovered {
        store: Store {
            dir,
            log,
            generation,
            log_size,
            max_batch,
            faults,
            failed: false,
            rotations: 0,
            inline_logs: inline,
            kept_from,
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
    faults: Faults,
) -> io::Result<(Log<D::File>, bool)> {
    let id = dir.new_id()?;
    let header = log::header(id, generation, first_seq, log_size, max_batch);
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
    Ok((Log::fresh(file, id, log_size, max_batch, faults), inline))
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
    pub fn kept_from(&self) -> u64 {
        self.kept_from
    }

    /// Writes one batch and flushes it, starting a new log first if need be.
    pub fn append(&mut self, first_seq: u64, count: u32, payload: &[u8]) -> io::Result<()> {
        if self.is_poisoned() {
            return Err(io::Error::other("an earlier write or flush failed"));
        }
        if !self.log.fits(payload.len()) {
            let next = self.generation + 1;
            match start_log(
                &self.dir,
                next,
                first_seq,
                self.log_size,
                self.max_batch,
                self.faults,
            ) {
                Ok((log, inline)) => {
                    self.log = log;
                    self.generation = next;
                    self.rotations += 1;
                    self.inline_logs += u64::from(inline);
                }
                Err(e) => {
                    self.failed = true;
                    return Err(e);
                }
            }
        }
        self.log.append(first_seq, count, payload)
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
    pub bytes: u64,
    /// What became of a request ID made since this is on record.
    pub kept_from: u64,
}

/// Writes the snapshot of `up_to`, which must be the generation of a log that
/// has been started: the state after every log before it. Returns `None` if
/// there is already one that new, unless `refresh` asks for that one to be made
/// again, as time has passed. `limits` must be those the database was opened
/// with, and `times` from its writer.
pub fn build_snapshot<P: Program, D: Dir>(
    dir: &D,
    up_to: u64,
    limits: &Limits,
    times: Times,
    faults: Faults,
    refresh: bool,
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
    let (from, mut image, base) = load::<P, D>(dir, &names, up_to + 1, window, faults)?;
    let switched = window.is_some() && base.is_some_and(|b| b.window == 0);
    let floor = if switched { switch_floor(&image) } else { 0 };
    // The ID files this one may rely on, and when the newest ID in each was
    // made.
    let mut files = Vec::new();
    if let Some(base) = base.filter(|b| b.window != 0) {
        for g in base.ids_from..from {
            files.push((g, id_file_range(dir, g)?.1));
        }
    }
    for g in from..up_to {
        let file = dir.open(&log_name(g))?;
        let first_seq = image.seq + 1;
        let mut ids = IdFile::new();
        Log::open::<P>(file, faults, g, first_seq, false, |entry| match window {
            // The IDs go to an ID file instead.
            Some(_) => {
                image.advance(&entry);
                ids.push(&entry);
            }
            None => image.apply(entry, faults),
        })?;
        if window.is_some() {
            write_id_file(dir, g, &ids, faults)?;
            files.push((g, ids.newest));
        }
    }
    // The next log says where it starts. If the closed logs do not reach that
    // far, something is lost, and they must not be removed.
    let mut next = dir.open(&log_name(up_to))?;
    let starts = log::first_seq(&mut next)?;
    if starts != image.seq + 1 {
        return Err(OpenError::Corrupt(format!(
            "log {up_to} starts at change {starts}, but those before it end at {}",
            image.seq
        )));
    }
    // The ID files' names must last before a snapshot names them.
    if window.is_some() && from < up_to {
        dir.sync()?;
    }

    let head = match window {
        None => Head {
            ids_from: up_to,
            ..Head::default()
        },
        Some(w) => {
            let mut horizon = (image.ids.horizon())
                .max(image.now_ms.saturating_sub(w))
                .max(times.horizon)
                .max(times.now_ms.saturating_sub(w));
            if faults.forget_early {
                horizon = horizon.max(image.now_ms);
            }
            let keep = limits.lookup_window_ms.unwrap_or(w).max(w);
            let kept_from = base
                .map_or(0, |b| b.kept_from)
                .max(floor)
                .max(times.now_ms.max(image.now_ms).saturating_sub(keep));
            // Files older than both are no longer needed.
            let needed = kept_from.min(horizon);
            let ids_from = files
                .iter()
                .find(|&&(_, newest)| newest >= needed)
                .map_or(up_to, |&(g, _)| g);
            Head {
                window: w,
                horizon,
                ids_from,
                kept_from,
            }
        }
    };
    let bytes = image.encode(up_to, &head);
    let mut file = dir.create("snapshot.tmp")?;
    file.write_at(0, &bytes)?;
    if !faults.snapshot_no_flush {
        file.flush()?;
    }
    dir.rename("snapshot.tmp", &snapshot_name(up_to))?;
    if faults.prune_early {
        remove_unneeded::<P, D>(dir, up_to, faults, &mut |_| {})?;
    }
    dir.sync()?;
    Ok(Some(Built {
        bytes: bytes.len() as u64,
        kept_from: head.kept_from,
    }))
}

/// Removes what the newest snapshot up to `up_to` makes unnecessary. Only call
/// this once [`build_snapshot`] has succeeded for `up_to`, or [`Dir::sync`] has
/// since found that snapshot there. Before removing anything, tells `note` from
/// when that snapshot keeps request IDs on record.
pub fn prune<P: Program, D: Dir>(
    dir: &D,
    up_to: u64,
    faults: Faults,
    note: &mut dyn FnMut(u64),
) -> Result<(), OpenError> {
    if remove_unneeded::<P, D>(dir, up_to, faults, note)? {
        dir.sync()?;
    }
    Ok(())
}

/// [`prune`] without the sync. Says whether anything was removed.
fn remove_unneeded<P: Program, D: Dir>(
    dir: &D,
    up_to: u64,
    faults: Faults,
    note: &mut dyn FnMut(u64),
) -> Result<bool, OpenError> {
    let names = dir.list()?;
    let snapshots = || names.iter().filter_map(|n| generation(n, "snapshot-"));
    let Some(newest) = snapshots().filter(|&g| g <= up_to).max() else {
        return Ok(false);
    };
    let head = snapshot_head::<P, D>(dir, newest)?;
    note(head.kept_from);
    let ids_from = if faults.drop_id_files {
        newest
    } else {
        head.ids_from
    };
    let mut removed = false;
    for name in &names {
        let unneeded = if let Some(g) = generation(name, "snapshot-") {
            g < newest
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

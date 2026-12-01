//! The database's files: a run of logs, copies of parts of the state that let
//! recovery start part of the way along it, and a manifest that says which of
//! those make the state up.
//!
//! ```text
//! log-G        the changes of generation G
//! ids-G        the request IDs of log G, and their replies
//! slice-G      rows of the state, copied once the logs before G were closed
//! whole-G      the whole state before log G, as a clean close writes it
//! manifest     the state files that count, and where recovery starts
//! spare        zeros, ready to become the next log
//! *.tmp        unfinished; removed on open
//! ```
//!
//! A new log is started when a batch does not fit in the current one, which
//! means after the current one's last batch was flushed. So only the newest log
//! can end in an unfinished write.
//!
//! The state is saved a **slice** at a time ([`Slicer`]). After a log is closed,
//! the next rows, in the order of tables and keys, are copied from the state
//! readers see, a chunk at a time, while writes go on. A step copies the share
//! of the rows that makes a **pass** over all of them every
//! [`SnapshotPolicy::pass_logs`] logs, so each log costs about the same. A step
//! goes no further in a table than the last row it had when the step got to it,
//! so rows added meanwhile do not keep it there: the logs hold those. A step
//! that is that many logs behind, or a pass that has taken longer, copies every
//! row at once and does without the earlier slices. So what a recovery replays
//! stays within about twice `pass_logs` logs, whatever rows come and go.
//!
//! The rows of a slice are not from one moment. Recovery loads every listed
//! slice, then makes every write after the earliest change any of them was
//! copied at. That gives the exact state, because a write replaces a whole row:
//! a row written since is put right by its last write, and a row not written
//! since is the same in every slice that holds it. A slice is listed until a
//! later pass has copied every part of the tables it holds again. Until the
//! first pass is over, the slices do not hold every row, and recovery makes
//! every write from the first log.
//!
//! The request IDs and replies of every closed log are copied to an ID file
//! before a manifest lets the log go. Without a retry window those are kept for
//! ever. With one, the manifest records the horizon: IDs made before it are
//! refused from then on, whatever the clock or the window later say. An ID file
//! is kept as long as its IDs can be retried or looked up
//! ([`Limits::lookup_window_ms`]). The manifest names the first ID file it
//! relies on, so opening finds out if one is missing, and reads those that hold
//! IDs newer than the horizon.
//!
//! A file is listed only once it is sure to last, and removed only once a
//! manifest that does without it is. The manifest holds the length and checksum
//! of every state file it lists, so an old one, or one from another database, is
//! not taken for it.
//!
//! Every file records the [`Program::VERSION`] that wrote it, and none written
//! by a later version is read. A later version reads an earlier one's whole
//! state and stored replies, never its changes, so it opens only a database
//! whose manifest lists one whole state and whose logs after it hold nothing of
//! that version. That is how a clean close leaves it: [`Store::rotate`], then
//! [`write_closed_whole`]. An empty log of an earlier version is left as it is
//! and the next one started, and the first step after that copies every row, so
//! no versions are mixed.
//!
//! Only opening starts threads, to put request IDs in their tables, and they end
//! before it returns. [`Store::append`] and [`Store::rotate`] belong to whoever
//! commits; [`ensure_spare`], [`Slicer`], [`write_closed_whole`] and [`prune`]
//! may run beside it, on one other thread.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::hash::{BuildHasher, Hasher, RandomState};
use std::io;
use std::marker::PhantomData;
use std::ops::Range;
use std::sync::{Arc, OnceLock, RwLock};
use std::thread;
use std::time::Instant;

use crate::core::{Faults, Limits, key_time};
use crate::disk::{Dir, Disk};
use crate::log::{self, BLOCK, Log, MAX_BATCH, OpenError};
use crate::program::{Program, Write};
use crate::table::Tables;
use crate::wire::{Reader, put_u32, put_u64, put_u128};
use crate::{Decode, Encode};

/// The smallest log: a header, and one block to write batches in.
pub const MIN_LOG: u64 = 2 * BLOCK as u64;

const STATE_MAGIC: u64 = u64::from_le_bytes(*b"dimesta1");
const MANIFEST_MAGIC: u64 = u64::from_le_bytes(*b"dimeman1");
const SCHEMA_MAGIC: u64 = u64::from_le_bytes(*b"dimesch1");
/// The magic and the length of the body, in front of it.
const SEALED_HEADER: usize = 16;
/// Sorted, 4 KiB block-indexed ID file format.
const IDS_MAGIC: u64 = u64::from_le_bytes(*b"dimeids3");
/// Earlier unindexed ID file format (read-only compatibility).
const LEGACY_IDS_MAGIC_V2: u64 = u64::from_le_bytes(*b"dimeids2");
/// Before the program's version.
const OLD_IDS_MAGIC: u64 = u64::from_le_bytes(*b"dimeids1");
/// magic, generation, oldest key, newest key, count, body length, program
/// version, and a checksum of those
const IDS_HEADER: usize = 7 * 8 + 4;
/// Target block size (including trailing 4-byte block CRC) for `dimeids3`.
const IDS_BLOCK_TARGET: usize = BLOCK;
/// One `dimeids3` block-index entry: `first_id (16), last_id (16),
/// block_offset (8), block_len (4), record_count (4)`.
const IDS_INDEX_ENTRY: usize = 16 + 16 + 8 + 4 + 4;
/// `dimeids3` trailer at end of body: `index_offset (8), num_blocks (4), index_crc (4)`.
const IDS_TRAILER: usize = 8 + 4 + 4;
const MANIFEST: &str = "manifest";
pub const SCHEMA_FILE: &str = "schema";
const SPARE: &str = "spare";
/// Request IDs held back while opening, to be put in their tables together.
const LOAD_BATCH: usize = 1 << 20;
/// Fewer than this are not worth starting threads for.
const LOAD_ALONE: usize = 1 << 14;
/// The most threads that fill tables while opening.
const LOAD_THREADS: usize = 8;
/// A large file is flushed this much at a time, so that flushing a log does not
/// wait behind all of it.
const FLUSH_EVERY: usize = 8 << 20;
/// Writes held back while replaying logs, to be made in the order of their rows.
const REPLAY_BATCH: usize = 1 << 20;

fn log_name(generation: u64) -> String {
    format!("log-{generation:016x}")
}

fn slice_name(generation: u64) -> String {
    format!("slice-{generation:016x}")
}

fn whole_name(generation: u64) -> String {
    format!("whole-{generation:016x}")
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

/// Fast per-instance seeded hasher for `u128` request IDs (2-instruction
/// 64×64→128 multiply-fold instead of SipHash-1-3).
#[derive(Clone, Copy)]
pub(crate) struct IdBuildHasher {
    seed1: u64,
    seed2: u64,
}

impl IdBuildHasher {
    fn from_random(pick: &RandomState) -> Self {
        let seed1 = pick.hash_one(0x243f_6a88_85a3_08d3u64);
        let seed2 = pick.hash_one(0x1319_8a2e_0370_7344u64) | 1;
        IdBuildHasher { seed1, seed2 }
    }

    #[inline]
    fn mix_u128(&self, id: u128) -> u64 {
        let lo = (id as u64) ^ self.seed1;
        let hi = ((id >> 64) as u64) ^ self.seed2;
        let m = u128::from(lo).wrapping_mul(u128::from(hi | 1));
        (m as u64) ^ ((m >> 64) as u64)
    }
}

pub(crate) struct IdHasher {
    seed1: u64,
    seed2: u64,
    hash: u64,
}

impl Hasher for IdHasher {
    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.hash = (self.hash ^ u64::from(b)).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        }
    }

    #[inline]
    fn write_u128(&mut self, i: u128) {
        let lo = (i as u64) ^ self.seed1;
        let hi = ((i >> 64) as u64) ^ self.seed2;
        let m = u128::from(lo).wrapping_mul(u128::from(hi | 1));
        self.hash = (m as u64) ^ ((m >> 64) as u64);
    }

    #[inline]
    fn finish(&self) -> u64 {
        self.hash
    }
}

impl BuildHasher for IdBuildHasher {
    type Hasher = IdHasher;

    #[inline]
    fn build_hasher(&self) -> IdHasher {
        IdHasher {
            seed1: self.seed1,
            seed2: self.seed2,
            hash: self.seed1,
        }
    }
}

pub(crate) type IdTable<R> = HashMap<u128, Recorded<R>, IdBuildHasher>;

type Table<R> = IdTable<R>;

/// The tables one thread fills while opening: some of each group's, in the
/// order of the groups.
type Share<'a, R> = Vec<(u64, &'a mut [Table<R>])>;

/// Disk-backed loader invoked on cold Bloom-filter hits to recover the full
/// [`Recorded`] entry from `ids-*` (or not-yet-indexed `log-*`) files.
pub type IdLoader<R> =
    Arc<dyn Fn(u128) -> Result<Option<Recorded<R>>, OpenError> + Send + Sync>;

/// Cache-line-blocked Bloom filter: 512-bit (64-byte) blocks, 8 bits per key
/// (one per `u64` lane), sized at 16 bits/key (2.0 bytes/ID, ~0.09% FPR,
/// 0% false negatives, single cache-line probe).
struct BloomFilter {
    blocks: Vec<[u64; 8]>,
    seed1: u64,
    seed2: u64,
    len: usize,
    capacity: usize,
}

impl BloomFilter {
    /// Target keys per 512-bit block: `512 / 32 = 16 bits/key` = 2.0 bytes/ID.
    const KEYS_PER_BLOCK: usize = 32;

    fn with_capacity(expected: usize, seed1: u64, seed2: u64) -> Self {
        let num_blocks = expected.div_ceil(Self::KEYS_PER_BLOCK).max(1);
        BloomFilter {
            blocks: vec![[0u64; 8]; num_blocks],
            seed1,
            seed2,
            len: 0,
            capacity: num_blocks * Self::KEYS_PER_BLOCK,
        }
    }

    #[inline]
    fn mix64(mut x: u64) -> u64 {
        x ^= x >> 30;
        x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
        x ^= x >> 27;
        x = x.wrapping_mul(0x94d0_49bb_1331_11eb);
        x ^ (x >> 31)
    }

    #[inline]
    fn hash_id(&self, id: u128) -> (usize, u64) {
        let lo = id as u64;
        let hi = (id >> 64) as u64;
        let h1 = Self::mix64(lo ^ self.seed1 ^ Self::mix64(hi ^ self.seed2));
        let h2 = Self::mix64(
            hi ^ self.seed1.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ Self::mix64(lo ^ self.seed2),
        );
        let idx = ((u128::from(h1) * (self.blocks.len() as u128)) >> 64) as usize;
        (idx, h2)
    }

    #[inline]
    fn insert(&mut self, id: u128) {
        let (idx, h2) = self.hash_id(id);
        let block = &mut self.blocks[idx];
        for (i, word) in block.iter_mut().enumerate() {
            *word |= 1u64 << ((h2 >> (i * 6)) & 63);
        }
        self.len += 1;
    }

    #[inline]
    fn might_contain(&self, id: u128) -> bool {
        let (idx, h2) = self.hash_id(id);
        let block = &self.blocks[idx];
        let mut hit = true;
        for (i, &word) in block.iter().enumerate() {
            hit &= (word & (1u64 << ((h2 >> (i * 6)) & 63))) != 0;
        }
        hit
    }

    fn bytes(&self) -> usize {
        self.blocks.len() * std::mem::size_of::<[u64; 8]>()
    }

    fn has_room(&self, extra: usize) -> bool {
        self.len.saturating_add(extra) <= self.capacity
    }
}

enum Group<R> {
    /// Active hot bucket: full `HashMap<u128, Recorded<R>>` shards in RAM.
    Hot {
        tables: Vec<Table<R>>,
        len: usize,
        max_seq: u64,
    },
    /// Hot bucket incrementally compacting its shards (`0..next_shard` already
    /// in `filter`, `next_shard..` still in `tables`) so demotion never stalls
    /// the writer mutex for milliseconds on large buckets.
    Demoting {
        tables: Vec<Table<R>>,
        next_shard: usize,
        hot_count: usize,
        cold_count: usize,
        filter: BloomFilter,
        overlay: Table<R>,
        overlay_max_seq: u64,
    },
    /// Older durable bucket in the retry window: guarded by compact in-memory
    /// Bloom filters (~2 bytes/ID) backed by `ids-*` / `log-*` files on disk.
    Cold {
        filters: Vec<Arc<BloomFilter>>,
        count: usize,
        /// Late/backdated IDs inserted after demotion, kept in RAM until
        /// durable (`overlay_max_seq <= durable_seq`).
        overlay: Table<R>,
        overlay_max_seq: u64,
    },
}

impl<R> Group<R> {
    fn len(&self) -> usize {
        match self {
            Group::Hot { len, .. } => *len,
            Group::Demoting {
                hot_count,
                cold_count,
                overlay,
                ..
            } => *hot_count + *cold_count + overlay.len(),
            Group::Cold { count, .. } => *count,
        }
    }
}

impl<R: Clone> Clone for Group<R> {
    fn clone(&self) -> Self {
        match self {
            Group::Hot {
                tables,
                len,
                max_seq,
            } => Group::Hot {
                tables: tables.clone(),
                len: *len,
                max_seq: *max_seq,
            },
            Group::Demoting {
                tables,
                next_shard,
                hot_count,
                cold_count,
                filter,
                overlay,
                overlay_max_seq,
            } => Group::Demoting {
                tables: tables.clone(),
                next_shard: *next_shard,
                hot_count: *hot_count,
                cold_count: *cold_count,
                filter: BloomFilter {
                    blocks: filter.blocks.clone(),
                    seed1: filter.seed1,
                    seed2: filter.seed2,
                    len: filter.len,
                    capacity: filter.capacity,
                },
                overlay: overlay.clone(),
                overlay_max_seq: *overlay_max_seq,
            },
            Group::Cold {
                filters,
                count,
                overlay,
                overlay_max_seq,
            } => Group::Cold {
                filters: filters.clone(),
                count: *count,
                overlay: overlay.clone(),
                overlay_max_seq: *overlay_max_seq,
            },
        }
    }
}

/// Request IDs, in many small tables: a table that grows has to move all it
/// holds, and one big one would keep every request waiting meanwhile.
///
/// With a retry window, IDs are grouped into time buckets so whole buckets can
/// be forgotten at once. Only the newest few seconds of buckets stay hot in
/// RAM; older durable buckets within the retry window are compacted into
/// cache-line-blocked Bloom filters (~2 bytes/ID) backed by the `ids-*` (and
/// not-yet-indexed `log-*`) files on disk.
pub struct Ids<R> {
    /// By `key_time / slice`. Without a window there is only group 0.
    groups: BTreeMap<u64, Group<R>>,
    /// Keys of currently `Hot` groups, for O(1) demotion checks.
    hot_groups: BTreeSet<u64>,
    /// Key of the group currently in incremental `Group::Demoting`, if any.
    demoting_group: Option<u64>,
    /// Keys of `Cold` groups with non-empty `overlay` maps.
    cold_overlays: BTreeSet<u64>,
    /// The span of time one group covers, if IDs expire.
    slice: Option<u64>,
    /// How many milliseconds of newest buckets stay hot in RAM.
    hot_window_ms: u64,
    /// IDs made before this may have been forgotten.
    horizon: u64,
    /// Total IDs held across hot and cold groups.
    len: usize,
    /// Forgotten or demoted tables, freed one at a time: freeing them all at
    /// once would keep requests waiting.
    dying: Vec<Table<R>>,
    /// Random, so that the tables fill unevenly and do not all grow at once,
    /// and Bloom filters use independent per-filter seeds.
    pick: RandomState,
    /// Fast per-instance seeded `u128` hasher for shard selection and `IdTable`s.
    id_hasher: IdBuildHasher,
    /// Fast-path guards to skip redundant per-request `demote_hot` scans.
    last_demote_ms: u64,
    last_demote_durable: u64,
    /// Counter mixed into `pick` to derive fresh seeds for each Bloom filter.
    seed_seq: u64,
    /// Monotonic counter bumped whenever a hot bucket is demoted or a cold
    /// overlay is compacted into Bloom filters. Used by off-lock cold-ID
    /// checks to detect ABA races without holding the writer mutex during I/O.
    cold_epoch: u64,
    /// Disk-backed loader for cold Bloom-filter hits.
    loader: Option<IdLoader<R>>,
}

#[derive(Clone)]
pub struct Recorded<R> {
    pub command_hash: u128,
    pub seq: u64,
    pub reply: R,
}

impl<R: Clone> Clone for Ids<R> {
    fn clone(&self) -> Self {
        Ids {
            groups: self.groups.clone(),
            hot_groups: self.hot_groups.clone(),
            demoting_group: self.demoting_group,
            cold_overlays: self.cold_overlays.clone(),
            slice: self.slice,
            hot_window_ms: self.hot_window_ms,
            horizon: self.horizon,
            len: self.len,
            dying: Vec::new(),
            pick: self.pick.clone(),
            id_hasher: self.id_hasher,
            last_demote_ms: self.last_demote_ms,
            last_demote_durable: self.last_demote_durable,
            seed_seq: self.seed_seq,
            cold_epoch: self.cold_epoch,
            loader: self.loader.clone(),
        }
    }
}

/// A request ID on its way to its table.
struct Placed<R> {
    group: u64,
    table: usize,
    id: u128,
    recorded: Recorded<R>,
}

/// Non-blocking in-memory probe result for [`Ids::lookup_memory`].
pub(crate) enum MemoryLookup<'a, R> {
    /// Found in hot RAM or a cold bucket's in-memory overlay.
    Found(&'a Recorded<R>),
    /// Definitely absent from all tracked buckets (or rejected by cold Bloom filters).
    Absent,
    /// Cold bucket Bloom filter matched; if present, the record is durable on disk.
    ColdHit,
}

impl<R> Ids<R> {
    /// Tables in the only group, without a window.
    const TABLES: usize = 4096;
    /// Tables in each hot group, with one.
    const GROUP_TABLES: usize = 64;
    /// Minimum groups a window is divided into.
    const GROUPS: u64 = 32;
    /// Maximum span (ms) of a single time bucket so long windows still demote
    /// frequently instead of accumulating minutes in one hot bucket.
    const MAX_SLICE_MS: u64 = 2_000;
    /// Newest buckets kept hot in RAM before demoting to Bloom filters.
    const DEFAULT_HOT_WINDOW_MS: u64 = 5_000;
    /// Maximum IDs hashed into a Bloom filter per incremental `demote_hot` call.
    /// Small buckets finish in a single call (skipping empty shards cheaply),
    /// while huge 400k-ID buckets are bounded to ~15 µs per call under lock.
    const DEMOTE_IDS_PER_CALL: usize = 1024;

    fn new(window: Option<u64>) -> Self {
        let slice = window.map(|w| (w / Self::GROUPS).clamp(1, Self::MAX_SLICE_MS));
        let hot_window_ms = match (window, slice) {
            (Some(w), Some(s)) => Self::DEFAULT_HOT_WINDOW_MS.min(w / 4).max(s),
            _ => 0,
        };
        let pick = RandomState::new();
        let id_hasher = IdBuildHasher::from_random(&pick);
        Ids {
            groups: BTreeMap::new(),
            hot_groups: BTreeSet::new(),
            demoting_group: None,
            cold_overlays: BTreeSet::new(),
            slice,
            hot_window_ms,
            horizon: 0,
            len: 0,
            dying: Vec::new(),
            pick,
            id_hasher,
            last_demote_ms: 0,
            last_demote_durable: 0,
            seed_seq: 1,
            cold_epoch: 0,
            loader: None,
        }
    }

    pub(crate) fn cold_epoch(&self) -> u64 {
        self.cold_epoch
    }

    pub(crate) fn has_dying(&self) -> bool {
        !self.dying.is_empty()
    }

    /// Transfers forgotten/demoted hash tables out so callers can deallocate
    /// them off the writer mutex.
    pub(crate) fn take_dying(&mut self) -> Vec<IdTable<R>> {
        std::mem::take(&mut self.dying)
    }

    #[cfg(test)]
    pub(crate) fn new_for_test(window: Option<u64>) -> Self {
        Self::new(window)
    }

    /// Attaches the disk-backed loader used to resolve cold Bloom-filter hits.
    pub(crate) fn set_loader(&mut self, loader: IdLoader<R>) {
        self.loader = Some(loader);
    }

    fn next_seeds(&mut self) -> (u64, u64) {
        let n = self.seed_seq;
        self.seed_seq = self.seed_seq.wrapping_add(1);
        let s1 = self.pick.hash_one((n, 0x1111_2222_3333_4444u64));
        let s2 = self.pick.hash_one((n, 0x5555_6666_7777_8888u64));
        (s1, s2)
    }

    fn hot_window_ms(&self) -> u64 {
        self.hot_window_ms
    }

    /// Tables in each hot group.
    fn tables(&self) -> usize {
        match self.slice {
            Some(_) => Self::GROUP_TABLES,
            None => Self::TABLES,
        }
    }

    /// The group and table for an ID.
    #[inline]
    fn place(&self, id: u128) -> (u64, usize) {
        let group = match self.slice {
            Some(slice) => key_time(id) / slice,
            None => 0,
        };
        let mask = self.tables() - 1;
        debug_assert!(self.tables().is_power_of_two());
        (group, (self.id_hasher.mix_u128(id) as usize) & mask)
    }

    /// Ensures a hot group exists for `group`.
    fn ensure_hot_group(&mut self, group: u64) {
        if !self.groups.contains_key(&group) {
            let tables = self.tables();
            let hasher = self.id_hasher;
            self.groups.insert(
                group,
                Group::Hot {
                    tables: (0..tables)
                        .map(|_| HashMap::with_hasher(hasher))
                        .collect(),
                    len: 0,
                    max_seq: 0,
                },
            );
            self.hot_groups.insert(group);
        }
    }

    /// True if an ID is older than the horizon, and so not kept.
    fn past(&self, id: u128) -> bool {
        self.slice.is_some() && key_time(id) < self.horizon
    }

    /// Probes only in-memory tables and Bloom filters without performing disk I/O.
    pub(crate) fn lookup_memory(&self, id: u128) -> MemoryLookup<'_, R> {
        let (group, table) = self.place(id);
        match self.groups.get(&group) {
            None => MemoryLookup::Absent,
            Some(Group::Hot { tables, .. }) => match tables[table].get(&id) {
                Some(rec) => MemoryLookup::Found(rec),
                None => MemoryLookup::Absent,
            },
            Some(Group::Demoting {
                tables,
                next_shard,
                filter,
                overlay,
                ..
            }) => {
                if !overlay.is_empty()
                    && let Some(rec) = overlay.get(&id)
                {
                    return MemoryLookup::Found(rec);
                }
                if table >= *next_shard {
                    return match tables[table].get(&id) {
                        Some(rec) => MemoryLookup::Found(rec),
                        None => MemoryLookup::Absent,
                    };
                }
                if self.loader.is_none() || !filter.might_contain(id) {
                    return MemoryLookup::Absent;
                }
                MemoryLookup::ColdHit
            }
            Some(Group::Cold {
                filters, overlay, ..
            }) => {
                if !overlay.is_empty()
                    && let Some(rec) = overlay.get(&id)
                {
                    return MemoryLookup::Found(rec);
                }
                if self.loader.is_none() || !filters.iter().any(|f| f.might_contain(id)) {
                    return MemoryLookup::Absent;
                }
                MemoryLookup::ColdHit
            }
        }
    }

    /// Looks up `id` in hot RAM first; for older buckets guarded by a Bloom
    /// filter, probes the filter and reads `ids-*` / `log-*` only on a hit.
    pub fn lookup(&self, id: u128) -> Result<Option<Cow<'_, Recorded<R>>>, OpenError>
    where
        R: Clone,
    {
        let (group, table) = self.place(id);
        match self.groups.get(&group) {
            None => Ok(None),
            Some(Group::Hot { tables, .. }) => Ok(tables[table].get(&id).map(Cow::Borrowed)),
            Some(Group::Demoting {
                tables,
                next_shard,
                filter,
                overlay,
                ..
            }) => {
                if !overlay.is_empty()
                    && let Some(rec) = overlay.get(&id)
                {
                    return Ok(Some(Cow::Borrowed(rec)));
                }
                if table >= *next_shard {
                    return Ok(tables[table].get(&id).map(Cow::Borrowed));
                }
                if !filter.might_contain(id) {
                    return Ok(None);
                }
                let Some(loader) = &self.loader else {
                    return Ok(None);
                };
                Ok(loader(id)?.map(Cow::Owned))
            }
            Some(Group::Cold {
                filters, overlay, ..
            }) => {
                if !overlay.is_empty()
                    && let Some(rec) = overlay.get(&id)
                {
                    return Ok(Some(Cow::Borrowed(rec)));
                }
                if !filters.iter().any(|f| f.might_contain(id)) {
                    return Ok(None);
                }
                let Some(loader) = &self.loader else {
                    return Ok(None);
                };
                Ok(loader(id)?.map(Cow::Owned))
            }
        }
    }

    /// Convenience wrapper over [`Ids::lookup`] returning `None` on disk error.
    pub fn get(&self, id: u128) -> Option<Cow<'_, Recorded<R>>>
    where
        R: Clone,
    {
        self.lookup(id).ok().flatten()
    }

    /// An ID older than the horizon is not kept: it can only come from an old
    /// log, and is refused whether it is remembered or not.
    pub fn insert(&mut self, id: u128, recorded: Recorded<R>) {
        if self.past(id) {
            return;
        }
        let (group, table) = self.place(id);
        let seq = recorded.seq;
        if let Some(existing) = self.groups.get_mut(&group) {
            match existing {
                Group::Hot {
                    tables,
                    len,
                    max_seq,
                } => {
                    *max_seq = (*max_seq).max(seq);
                    if tables[table].insert(id, recorded).is_none() {
                        *len += 1;
                        self.len += 1;
                    }
                }
                Group::Demoting {
                    overlay,
                    overlay_max_seq,
                    ..
                } => {
                    *overlay_max_seq = (*overlay_max_seq).max(seq);
                    if overlay.insert(id, recorded).is_none() {
                        self.len += 1;
                    }
                }
                Group::Cold {
                    count,
                    overlay,
                    overlay_max_seq,
                    ..
                } => {
                    *overlay_max_seq = (*overlay_max_seq).max(seq);
                    if overlay.insert(id, recorded).is_none() {
                        *count += 1;
                        self.len += 1;
                    }
                    self.cold_overlays.insert(group);
                }
            }
            return;
        }
        self.ensure_hot_group(group);
        if let Some(Group::Hot {
            tables,
            len,
            max_seq,
        }) = self.groups.get_mut(&group)
        {
            *max_seq = seq;
            if tables[table].insert(id, recorded).is_none() {
                *len += 1;
                self.len += 1;
            }
        }
    }

    /// Adds durable request IDs belonging to `group` directly into a cold Bloom
    /// filter without allocating hot `HashMap` entries (used during recovery of
    /// older `ids-*` files).
    fn insert_cold_keys(&mut self, group: u64, keys: &[u128]) {
        if keys.is_empty() || self.slice.is_none() || self.loader.is_none() {
            return;
        }
        let mut added = 0usize;
        let (s1, s2) = self.next_seeds();
        let mut filter = BloomFilter::with_capacity(keys.len(), s1, s2);
        for &id in keys {
            if !self.past(id) {
                filter.insert(id);
                added += 1;
            }
        }
        if added == 0 {
            return;
        }
        let filter = Arc::new(filter);
        match self.groups.get_mut(&group) {
            Some(Group::Cold { filters, count, .. }) => {
                filters.push(filter);
                *count += added;
                self.len += added;
            }
            Some(Group::Hot { .. } | Group::Demoting { .. }) => {
                // Only called for groups wholly older than `hot_cutoff`, which
                // are never created as `Hot` during recovery.
                unreachable!("insert_cold_keys called on a hot/demoting group");
            }
            None => {
                let hasher = self.id_hasher;
                self.groups.insert(
                    group,
                    Group::Cold {
                        filters: vec![filter],
                        count: added,
                        overlay: HashMap::with_hasher(hasher),
                        overlay_max_seq: 0,
                    },
                );
                self.len += added;
            }
        }
    }

    /// Advances the currently demoting group until at least `max_ids` IDs have
    /// been hashed into the Bloom filter (skipping empty shards in the same
    /// call), finalizing it into `Group::Cold` once all shards are compacted.
    fn step_demoting(&mut self, max_ids: usize) {
        let Some(g) = self.demoting_group else {
            return;
        };
        let hasher = self.id_hasher;
        let finished = match self.groups.get_mut(&g) {
            Some(Group::Demoting {
                tables,
                next_shard,
                hot_count,
                cold_count,
                filter,
                ..
            }) => {
                let mut hashed = 0usize;
                let mut i = *next_shard;
                while i < tables.len() {
                    let moved = std::mem::replace(&mut tables[i], HashMap::with_hasher(hasher));
                    let n = moved.len();
                    for &id in moved.keys() {
                        filter.insert(id);
                    }
                    *hot_count = hot_count.saturating_sub(n);
                    *cold_count += n;
                    if moved.capacity() > 0 {
                        self.dying.push(moved);
                    }
                    hashed += n;
                    i += 1;
                    if hashed >= max_ids {
                        break;
                    }
                }
                *next_shard = i;
                self.cold_epoch = self.cold_epoch.wrapping_add(1);
                i >= tables.len()
            }
            _ => {
                self.demoting_group = None;
                return;
            }
        };
        if finished {
            self.demoting_group = None;
            if let Some(Group::Demoting {
                cold_count,
                filter,
                overlay,
                overlay_max_seq,
                ..
            }) = self.groups.remove(&g)
            {
                let has_overlay = !overlay.is_empty();
                let count = cold_count + overlay.len();
                self.groups.insert(
                    g,
                    Group::Cold {
                        filters: vec![Arc::new(filter)],
                        count,
                        overlay,
                        overlay_max_seq,
                    },
                );
                if has_overlay {
                    self.cold_overlays.insert(g);
                }
                self.cold_epoch = self.cold_epoch.wrapping_add(1);
            }
        }
    }

    /// Demotes hot buckets wholly older than `now_ms - hot_window_ms` whose
    /// entries are already durable on disk (`max_seq <= durable_seq`) into
    /// compact Bloom filters (~2 bytes/ID).
    ///
    /// When `max_groups == usize::MAX` (recovery / bulk compaction), finishes
    /// all eligible buckets immediately; otherwise bounds per-call work to
    /// `DEMOTE_IDS_PER_CALL` IDs so the writer mutex never stalls
    /// for milliseconds on large buckets.
    pub fn demote_hot(&mut self, now_ms: u64, durable_seq: u64, max_groups: usize) {
        let Some(slice) = self.slice else {
            return;
        };
        if self.loader.is_none() {
            return;
        }
        let bulk = max_groups == usize::MAX;
        if !bulk
            && self.demoting_group.is_none()
            && self.cold_overlays.is_empty()
            && now_ms == self.last_demote_ms
            && durable_seq == self.last_demote_durable
        {
            return;
        }
        self.last_demote_ms = now_ms;
        self.last_demote_durable = durable_seq;
        let hasher = self.id_hasher;

        // First compact ready cold-group overlays without heap allocation.
        while !self.cold_overlays.is_empty() {
            let ready = self.cold_overlays.iter().copied().find(|g| {
                matches!(
                    self.groups.get(g),
                    Some(Group::Cold {
                        overlay_max_seq, ..
                    }) if *overlay_max_seq <= durable_seq
                )
            });
            let Some(g) = ready else {
                break;
            };
            let (s1, s2) = self.next_seeds();
            if let Some(Group::Cold {
                filters,
                overlay,
                overlay_max_seq,
                ..
            }) = self.groups.get_mut(&g)
            {
                let extra = overlay.len();
                if extra > 0 {
                    let reused = filters
                        .last_mut()
                        .and_then(Arc::get_mut)
                        .filter(|f| f.has_room(extra));
                    if let Some(filter) = reused {
                        for &id in overlay.keys() {
                            filter.insert(id);
                        }
                    } else {
                        let mut filter = BloomFilter::with_capacity(extra, s1, s2);
                        for &id in overlay.keys() {
                            filter.insert(id);
                        }
                        filters.push(Arc::new(filter));
                    }
                    let old = std::mem::replace(overlay, HashMap::with_hasher(hasher));
                    if old.capacity() > 0 {
                        self.dying.push(old);
                    }
                }
                *overlay_max_seq = 0;
                self.cold_epoch = self.cold_epoch.wrapping_add(1);
            }
            self.cold_overlays.remove(&g);
            if !bulk {
                break;
            }
        }

        if max_groups == 0 {
            if self.dying.len() > 512 {
                self.dying.pop();
            }
            return;
        }

        if bulk {
            self.step_demoting(usize::MAX);
            let hot_cutoff = now_ms.saturating_sub(self.hot_window_ms);
            loop {
                let next = self.hot_groups.iter().copied().find(|&g| {
                    let end = g.saturating_add(1).saturating_mul(slice);
                    end <= hot_cutoff
                        && matches!(
                            self.groups.get(&g),
                            Some(Group::Hot { max_seq, .. }) if *max_seq <= durable_seq
                        )
                });
                let Some(g) = next else {
                    break;
                };
                let (s1, s2) = self.next_seeds();
                self.hot_groups.remove(&g);
                if let Some(Group::Hot { tables, len, .. }) = self.groups.remove(&g) {
                    let mut filter = BloomFilter::with_capacity(len, s1, s2);
                    for table in &tables {
                        for &id in table.keys() {
                            filter.insert(id);
                        }
                    }
                    self.groups.insert(
                        g,
                        Group::Cold {
                            filters: vec![Arc::new(filter)],
                            count: len,
                            overlay: HashMap::with_hasher(hasher),
                            overlay_max_seq: 0,
                        },
                    );
                    self.dying
                        .extend(tables.into_iter().filter(|t| t.capacity() > 0));
                    self.cold_epoch = self.cold_epoch.wrapping_add(1);
                }
            }
            self.dying.clear();
            return;
        }

        // Incremental path: advance active demotion, or start one new eligible group.
        if self.demoting_group.is_some() {
            self.step_demoting(Self::DEMOTE_IDS_PER_CALL);
        } else if !self.hot_groups.is_empty() {
            let hot_cutoff = now_ms.saturating_sub(self.hot_window_ms);
            let mut candidate = None;
            for &g in &self.hot_groups {
                let end = g.saturating_add(1).saturating_mul(slice);
                if end > hot_cutoff {
                    break;
                }
                if let Some(Group::Hot { max_seq, .. }) = self.groups.get(&g)
                    && *max_seq <= durable_seq
                {
                    candidate = Some(g);
                    break;
                }
            }
            if let Some(g) = candidate {
                let (s1, s2) = self.next_seeds();
                self.hot_groups.remove(&g);
                if let Some(Group::Hot { tables, len, .. }) = self.groups.remove(&g) {
                    let filter = BloomFilter::with_capacity(len, s1, s2);
                    self.groups.insert(
                        g,
                        Group::Demoting {
                            tables,
                            next_shard: 0,
                            hot_count: len,
                            cold_count: 0,
                            filter,
                            overlay: HashMap::with_hasher(hasher),
                            overlay_max_seq: 0,
                        },
                    );
                    self.demoting_group = Some(g);
                    self.step_demoting(Self::DEMOTE_IDS_PER_CALL);
                }
            }
        }
        // Keep `dying` bounded for direct `Writer` callers that do not drain it
        // off-lock via `take_dying`.
        if self.dying.len() > 512 {
            self.dying.pop();
        }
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
            let seq = recorded.seq;
            if let Some(Group::Cold {
                count,
                overlay,
                overlay_max_seq,
                ..
            }) = self.groups.get_mut(&group)
            {
                *overlay_max_seq = (*overlay_max_seq).max(seq);
                if overlay.insert(id, recorded).is_none() {
                    *count += 1;
                }
                self.cold_overlays.insert(group);
                return;
            }
            // Made here, where one thread has all of them.
            self.ensure_hot_group(group);
            if let Some(Group::Hot { max_seq, .. }) = self.groups.get_mut(&group) {
                *max_seq = (*max_seq).max(seq);
            }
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
        // Counted afterwards: the threads fill their tables apart.
        let mut total = 0;
        for group in self.groups.values_mut() {
            if let Group::Hot { tables, len, .. } = group {
                *len = tables.iter().map(HashMap::len).sum();
            }
            total += group.len();
        }
        self.len = total;
        result
    }

    /// Puts the `held` IDs of `shares` in their tables, `each` tables to a
    /// share, and leaves the shares empty. Their groups must exist.
    fn file(&mut self, shares: &mut [Vec<Placed<R>>], each: usize, held: usize)
    where
        R: Send,
    {
        if held == 0 {
            return;
        }
        // For each share, its tables in every hot group, in the order of groups.
        let mut owned: Vec<Share<'_, R>> = shares.iter().map(|_| Vec::new()).collect();
        for (&group, entry) in &mut self.groups {
            let Group::Hot { tables, .. } = entry else {
                continue;
            };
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

    /// How many IDs are held (hot + cold).
    pub fn len(&self) -> usize {
        self.len
    }

    /// How many IDs are currently held in hot RAM tables.
    pub fn hot_len(&self) -> usize {
        self.groups
            .values()
            .map(|g| match g {
                Group::Hot { len, .. } => *len,
                Group::Demoting {
                    hot_count, overlay, ..
                } => *hot_count + overlay.len(),
                Group::Cold { overlay, .. } => overlay.len(),
            })
            .sum()
    }

    /// How many IDs are currently guarded by compact cold Bloom filters.
    pub fn cold_len(&self) -> usize {
        self.groups
            .values()
            .map(|g| match g {
                Group::Hot { .. } => 0,
                Group::Demoting { cold_count, .. } => *cold_count,
                Group::Cold { count, overlay, .. } => count.saturating_sub(overlay.len()),
            })
            .sum()
    }

    /// Total RAM bytes used by cold Bloom filters.
    pub fn bloom_bytes(&self) -> usize {
        self.groups
            .values()
            .map(|g| match g {
                Group::Hot { .. } => 0,
                Group::Demoting { filter, .. } => filter.bytes(),
                Group::Cold { filters, .. } => filters.iter().map(|f| f.bytes()).sum(),
            })
            .sum()
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Raises the horizon, and forgets every group that lies wholly before it.
    /// Does nothing to IDs that never expire. Cheap enough to call often.
    pub fn forget_before(&mut self, time: u64) {
        let Some(slice) = self.slice else {
            return;
        };
        if time <= self.horizon {
            return;
        }
        self.horizon = time;
        while let Some(oldest) = self.groups.first_entry() {
            let group_key = *oldest.key();
            let end = group_key.saturating_add(1).saturating_mul(slice);
            if end > self.horizon {
                break;
            }
            match oldest.remove() {
                Group::Hot { tables, len, .. } => {
                    self.hot_groups.remove(&group_key);
                    self.len -= len;
                    self.dying
                        .extend(tables.into_iter().filter(|t| t.capacity() > 0));
                }
                Group::Demoting {
                    tables,
                    hot_count,
                    cold_count,
                    overlay,
                    ..
                } => {
                    if self.demoting_group == Some(group_key) {
                        self.demoting_group = None;
                    }
                    self.len -= hot_count + cold_count + overlay.len();
                    self.dying
                        .extend(tables.into_iter().filter(|t| t.capacity() > 0));
                    if overlay.capacity() > 0 {
                        self.dying.push(overlay);
                    }
                }
                Group::Cold { count, overlay, .. } => {
                    self.cold_overlays.remove(&group_key);
                    self.len -= count;
                    if overlay.capacity() > 0 {
                        self.dying.push(overlay);
                    }
                }
            }
        }
        if self.dying.len() > 512 {
            self.dying.pop();
        }
    }

    #[cfg(test)]
    fn iter(&self) -> impl Iterator<Item = (&u128, &Recorded<R>)> {
        self.groups.values().flat_map(|g| match g {
            Group::Hot { tables, .. } => tables
                .iter()
                .flat_map(HashMap::iter)
                .collect::<Vec<_>>()
                .into_iter(),
            Group::Demoting {
                tables, overlay, ..
            } => tables
                .iter()
                .flat_map(HashMap::iter)
                .chain(overlay.iter())
                .collect::<Vec<_>>()
                .into_iter(),
            Group::Cold { overlay, .. } => overlay.iter().collect::<Vec<_>>().into_iter(),
        })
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

/// How the state is saved: a share of it after each closed log.
#[derive(Debug, Clone, Copy)]
pub struct SnapshotPolicy {
    /// Closed logs over which a pass copies every row. Fewer make opening
    /// quicker, as less is replayed, and write more: each log costs about one
    /// part in this many of the state. Opening replays up to about twice this
    /// many logs.
    pub pass_logs: u64,
    /// Rows copied at a time. Changes wait to be shown to readers meanwhile.
    pub chunk_rows: usize,
}

impl Default for SnapshotPolicy {
    fn default() -> Self {
        SnapshotPolicy {
            pass_logs: 4,
            chunk_rows: 4096,
        }
    }
}

/// Which files make the state up, and what is known besides.
#[derive(Debug, Clone, Default, Encode, Decode)]
struct Manifest {
    /// The version of the program that wrote it.
    version: u32,
    /// The retry window it was made with, or 0.
    window: u64,
    /// IDs made before this are refused.
    horizon: u64,
    /// The newest time recorded in the logs before `generation`.
    now_ms: u64,
    /// The first ID file it relies on: all from here to `generation` exist.
    ids_from: u64,
    /// What became of a request ID made since this is still on record.
    kept_from: u64,
    /// The logs before this one are closed and have their ID files.
    generation: u64,
    /// The last change in them.
    seq: u64,
    /// The pass the oldest rows listed were first copied in. Once the cursor is
    /// past it, the files hold every row.
    since: u64,
    /// How far the current pass has got.
    cursor: Cursor,
    /// The tags of the tables the passes go over.
    tags: Vec<u8>,
    /// How many rows there were at the last step.
    rows: u64,
    /// The state files, oldest first.
    files: Vec<StateFile>,
}

impl Manifest {
    /// True once the files listed hold every row.
    fn complete(&self) -> bool {
        self.cursor.pass > self.since
    }

    /// The log recovery replays from.
    fn logs_from(&self) -> u64 {
        let oldest = self.files.iter().map(|f| f.from_log).min();
        oldest.filter(|_| self.complete()).unwrap_or(0)
    }

    /// Recovery makes every write after this change.
    fn cover_seq(&self) -> u64 {
        let oldest = self.files.iter().map(|f| f.seq).min();
        oldest.filter(|_| self.complete()).unwrap_or(0)
    }
}

/// Everything before this place in the order of tables and keys has been copied
/// in the pass `pass`.
#[derive(Debug, Clone, Default, Encode, Decode)]
struct Cursor {
    pass: u64,
    /// The generation of the step that began the pass.
    begun: u64,
    /// The tag of the table it is in.
    table: u8,
    /// The last key copied there, if any has been.
    after: Option<Vec<u8>>,
}

/// A slice, or a whole state.
#[derive(Debug, Clone, Encode, Decode)]
struct StateFile {
    whole: bool,
    generation: u64,
    version: u32,
    /// The length of the file, and the checksum it ends with.
    len: u64,
    crc: u32,
    /// Every change up to this one was made before any of its rows were copied.
    seq: u64,
    /// The logs before this one hold no later change than `seq`.
    from_log: u64,
    /// What it holds, a table of a pass at a time.
    pieces: Vec<Piece>,
}

impl StateFile {
    fn name(&self) -> String {
        match self.whole {
            true => whole_name(self.generation),
            false => slice_name(self.generation),
        }
    }
}

/// The rows of one table that one pass put in a file, up to the key `upto`, or
/// to the end of the table.
#[derive(Debug, Clone, Encode, Decode)]
struct Piece {
    pass: u64,
    table: u8,
    upto: Option<Vec<u8>>,
}

impl Piece {
    /// True once a later pass has copied every part of the table this holds.
    fn covered<S: Tables>(&self, cursor: &Cursor) -> bool {
        if cursor.pass != self.pass + 1 {
            return cursor.pass > self.pass + 1;
        }
        if cursor.table != self.table {
            return cursor.table > self.table;
        }
        match (&self.upto, &cursor.after) {
            (Some(upto), Some(after)) => {
                S::key_cmp(self.table, after, upto).is_some_and(|order| order.is_ge())
            }
            _ => false,
        }
    }
}

/// The start of a state file or manifest: the body goes after it, and [`seal`]
/// finishes it.
fn sealed(magic: u64) -> Vec<u8> {
    let mut out = Vec::new();
    put_u64(&mut out, magic);
    put_u64(&mut out, 0); // The body's length, filled in by `seal`.
    out
}

/// Fills in the length of the body, and adds the checksum, which is returned.
fn seal(out: &mut Vec<u8>) -> u32 {
    let body = (out.len() - SEALED_HEADER) as u64;
    out[8..SEALED_HEADER].copy_from_slice(&body.to_le_bytes());
    let crc = crc32c::crc32c(out);
    put_u32(out, crc);
    // Whole blocks, as every write is.
    out.resize(out.len().next_multiple_of(BLOCK), 0);
    crc
}

/// The body of an intact file that begins with `magic`, and its checksum.
fn unseal(bytes: &[u8], magic: u64) -> Option<(&[u8], u32)> {
    let mut r = Reader::new(bytes);
    if r.u64()? != magic {
        return None;
    }
    let len = usize::try_from(r.u64()?).ok()?;
    let end = SEALED_HEADER.checked_add(len)?;
    let crc = Reader::new(bytes.get(end..)?).u32()?;
    let whole = bytes.len() == (end + 4).next_multiple_of(BLOCK);
    (whole && crc == crc32c::crc32c(&bytes[..end])).then(|| (&bytes[SEALED_HEADER..end], crc))
}

/// Layout fingerprints and optional `dimedb.toml` schema stored in the
/// database directory so format changes are caught automatically on open.
#[derive(Debug, Clone, PartialEq, Eq, Encode, Decode)]
pub struct StoredSchema {
    pub version: u32,
    pub reply_layout: u64,
    pub tables: Vec<(u8, u64)>,
    pub schema_toml: Option<String>,
}

/// RAII thread-local scope guard trait used by dynamic engines so background
/// threads (`flush_loop`, `house_loop`, lookup workers) share the engine's
/// schema context without global state.
#[doc(hidden)]
pub trait ScopeGuard {}
impl<T> ScopeGuard for T {}

/// Enters a per-thread schema scope for the lifetime of the returned guard.
#[doc(hidden)]
pub type ScopeEnter = std::sync::Arc<dyn Fn() -> Box<dyn ScopeGuard> + Send + Sync>;

/// Reads the stored schema metadata file, if present.
pub fn read_schema<D: Dir>(dir: &D) -> Result<Option<StoredSchema>, OpenError> {
    let mut file = match dir.open(SCHEMA_FILE) {
        Ok(file) => file,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let bytes = read_whole(&mut file)?;
    let damaged = || OpenError::Corrupt("the schema file is damaged".into());
    let (body, _) = unseal(&bytes, SCHEMA_MAGIC).ok_or_else(damaged)?;
    let mut r = Reader::new(body);
    let schema = StoredSchema::decode(&mut r)
        .filter(|_| r.is_empty())
        .ok_or_else(damaged)?;
    Ok(Some(schema))
}

fn current_schema<P: Program>() -> StoredSchema {
    if let Some(s) = P::runtime_schema() {
        return s;
    }
    StoredSchema {
        version: P::runtime_version(),
        reply_layout: P::Reply::LAYOUT_HASH,
        tables: P::State::TABLE_LAYOUTS.to_vec(),
        schema_toml: P::SCHEMA.map(str::to_owned),
    }
}

fn verify_schema<P: Program>(stored: &StoredSchema, current: &StoredSchema) -> Result<(), OpenError> {
    if stored.version > current.version {
        return Err(later::<P>("the schema", stored.version));
    }
    if stored.version < current.version {
        // An upgrade will run through `upgrade_state` / `upgrade_reply`.
        return Ok(());
    }
    if stored.reply_layout != 0
        && current.reply_layout != 0
        && stored.reply_layout != current.reply_layout
    {
        return Err(OpenError::Schema(format!(
            "reply wire layout changed without raising Program::VERSION \
             (stored {:#018x}, current {:#018x})",
            stored.reply_layout, current.reply_layout
        )));
    }
    for &(tag, stored_hash) in &stored.tables {
        if stored_hash == 0 {
            continue;
        }
        match current.tables.iter().find(|&&(t, _)| t == tag) {
            None => {
                return Err(OpenError::Schema(format!(
                    "table {tag} was removed without raising Program::VERSION"
                )));
            }
            Some(&(_, cur_hash)) if cur_hash != 0 && cur_hash != stored_hash => {
                return Err(OpenError::Schema(format!(
                    "table {tag} changed its wire layout without raising Program::VERSION \
                     (stored {stored_hash:#018x}, current {cur_hash:#018x})"
                )));
            }
            _ => {}
        }
    }
    Ok(())
}

fn write_schema<D: Dir>(dir: &D, schema: &StoredSchema) -> io::Result<()> {
    let mut bytes = sealed(SCHEMA_MAGIC);
    schema.encode(&mut bytes);
    seal(&mut bytes);
    write_file(dir, "schema.tmp", SCHEMA_FILE, &bytes, true)?;
    dir.sync()
}

/// The manifest, if there is one.
fn read_manifest<D: Dir>(dir: &D) -> Result<Option<Manifest>, OpenError> {
    let mut file = match dir.open(MANIFEST) {
        Ok(file) => file,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let bytes = read_whole(&mut file)?;
    let damaged = || OpenError::Corrupt("the manifest is damaged".into());
    let (body, _) = unseal(&bytes, MANIFEST_MAGIC).ok_or_else(damaged)?;
    let mut r = Reader::new(body);
    let manifest = Manifest::decode(&mut r)
        .filter(|_| r.is_empty())
        .ok_or_else(damaged)?;
    // Files are removed on the strength of these.
    let ordered = manifest.ids_from <= manifest.generation
        && (manifest.files.iter())
            .all(|f| f.from_log <= manifest.generation && f.generation <= manifest.generation);
    if !ordered {
        return Err(damaged());
    }
    Ok(Some(manifest))
}

/// Buffer size for streaming sealed/ID file writes.
const STREAM_BUF: usize = 256 << 10;
/// Read chunk size for streaming `slice-*` files during recovery.
const SLICE_READ_BUF: usize = 1 << 20;
/// Static zero buffer used when `Disk::zero_range` is unsupported.
static ZEROS: [u8; 64 << 10] = [0u8; 64 << 10];

/// Streams a header-prefixed, CRC32C-sealed, block-padded file straight to disk
/// without double-buffering the whole file in RAM. Holds block 0 until the
/// header is finalized so every `write_at` is strictly `BLOCK`-aligned in both
/// offset and length. Throttles writeback with non-blocking `flush_range_async`
/// every `FLUSH_EVERY` bytes and issues a single `fdatasync` before `rename`.
struct StreamDisk<F> {
    file: F,
    header_len: usize,
    first_block: [u8; BLOCK],
    first_len: usize,
    first_ready: bool,
    buf: Vec<u8>,
    file_pos: u64,
    flushed_async: u64,
    body_len: u64,
    body_crc: u32,
}

impl<F: Disk> StreamDisk<F> {
    fn new(file: F, header_len: usize) -> Self {
        debug_assert!(header_len < BLOCK);
        StreamDisk {
            file,
            header_len,
            first_block: [0u8; BLOCK],
            first_len: header_len,
            first_ready: false,
            buf: Vec::with_capacity(STREAM_BUF),
            file_pos: BLOCK as u64,
            flushed_async: BLOCK as u64,
            body_len: 0,
            body_crc: 0,
        }
    }

    fn flush_aligned(&mut self) -> io::Result<()> {
        let aligned = self.buf.len() / BLOCK * BLOCK;
        if aligned == 0 {
            return Ok(());
        }
        self.file.write_at(self.file_pos, &self.buf[..aligned])?;
        self.file_pos += aligned as u64;
        let rem = self.buf.len() - aligned;
        if rem > 0 {
            self.buf.copy_within(aligned.., 0);
        }
        self.buf.truncate(rem);
        if self.file_pos - self.flushed_async >= FLUSH_EVERY as u64 {
            self.file
                .flush_range_async(self.flushed_async, self.file_pos - self.flushed_async);
            self.flushed_async = self.file_pos;
        }
        Ok(())
    }

    fn write_body(&mut self, mut data: &[u8]) -> io::Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        self.body_crc = crc32c::crc32c_append(self.body_crc, data);
        self.body_len += data.len() as u64;
        if !self.first_ready {
            let room = BLOCK - self.first_len;
            let take = room.min(data.len());
            self.first_block[self.first_len..self.first_len + take]
                .copy_from_slice(&data[..take]);
            self.first_len += take;
            data = &data[take..];
            if self.first_len == BLOCK {
                self.first_ready = true;
            }
        }
        if !data.is_empty() {
            self.buf.extend_from_slice(data);
            if self.buf.len() >= STREAM_BUF {
                self.flush_aligned()?;
            }
        }
        Ok(())
    }

    fn finish_with_header(mut self, header: &[u8], flush: bool) -> io::Result<(u64, u32)> {
        debug_assert_eq!(header.len(), self.header_len);
        self.first_block[..self.header_len].copy_from_slice(header);
        let head_crc = crc32c::crc32c(header);
        let full_crc = crc32c::crc32c_combine(head_crc, self.body_crc, self.body_len as usize);
        let crc_bytes = full_crc.to_le_bytes();
        let mut rem_crc = &crc_bytes[..];
        if !self.first_ready {
            let room = BLOCK - self.first_len;
            let take = room.min(rem_crc.len());
            self.first_block[self.first_len..self.first_len + take]
                .copy_from_slice(&rem_crc[..take]);
            self.first_len += take;
            rem_crc = &rem_crc[take..];
            if self.first_len == BLOCK {
                self.first_ready = true;
            }
        }
        if !rem_crc.is_empty() {
            self.buf.extend_from_slice(rem_crc);
        }
        if !self.buf.is_empty() {
            let padded = self.buf.len().next_multiple_of(BLOCK);
            self.buf.resize(padded, 0);
            self.file.write_at(self.file_pos, &self.buf)?;
            self.file_pos += padded as u64;
        }
        self.file.write_at(0, &self.first_block)?;
        let total_len = self.file_pos;
        debug_assert_eq!(
            total_len,
            (self.header_len as u64 + self.body_len + 4).next_multiple_of(BLOCK as u64)
        );
        if flush {
            self.file.flush()?;
            if total_len >= FLUSH_EVERY as u64 {
                self.file.advise_dontneed(0, total_len);
            }
        }
        Ok((total_len, full_crc))
    }

    fn finish_sealed<D: Dir<File = F>>(
        self,
        dir: &D,
        magic: u64,
        tmp: &str,
        name: &str,
        flush: bool,
    ) -> io::Result<(u64, u32)> {
        let mut header = [0u8; SEALED_HEADER];
        header[..8].copy_from_slice(&magic.to_le_bytes());
        header[8..16].copy_from_slice(&self.body_len.to_le_bytes());
        let res = self.finish_with_header(&header, flush)?;
        dir.rename(tmp, name)?;
        Ok(res)
    }
}

/// Writes a file under another name, throttling writeback asynchronously every
/// `FLUSH_EVERY` bytes with a single final `fdatasync`, and gives it `name`.
/// The name is not yet sure to last.
fn write_file<D: Dir>(dir: &D, tmp: &str, name: &str, bytes: &[u8], flush: bool) -> io::Result<()> {
    let mut file = dir.create(tmp)?;
    for (i, part) in bytes.chunks(FLUSH_EVERY).enumerate() {
        let off = (i * FLUSH_EVERY) as u64;
        file.write_at(off, part)?;
        if flush && bytes.len() > FLUSH_EVERY {
            file.flush_range_async(off, part.len() as u64);
        }
    }
    if flush {
        file.flush()?;
        if bytes.len() >= FLUSH_EVERY {
            file.advise_dontneed(0, bytes.len() as u64);
        }
    }
    dir.rename(tmp, name)
}

/// A record written by version `version` of the program (legacy `dimeids2`).
fn read_record<P: Program>(r: &mut Reader<'_>, version: u32) -> Option<(u128, Recorded<P::Reply>)> {
    let id = r.u128()?;
    let recorded = Recorded {
        command_hash: r.u128()?,
        seq: r.u64()?,
        reply: if version == P::runtime_version() {
            P::Reply::decode(r)?
        } else {
            P::upgrade_reply(version, r)?
        },
    };
    Some((id, recorded))
}

fn decode_reply_exact<P: Program>(raw: &[u8], version: u32) -> Option<P::Reply> {
    let mut r = Reader::new(raw);
    let reply = if version == P::runtime_version() {
        P::Reply::decode(&mut r)?
    } else {
        P::upgrade_reply(version, &mut r)?
    };
    r.is_empty().then_some(reply)
}

/// `what` was written by an earlier version, and the program cannot read it.
fn cannot_read<P: Program>(what: &str, version: u32) -> OpenError {
    OpenError::Version(format!(
        "version {} of the program cannot read the {what} version {version} wrote",
        P::runtime_version()
    ))
}

/// `file` was written by a later version.
fn later<P: Program>(file: &str, version: u32) -> OpenError {
    OpenError::Version(format!(
        "{file} was written by version {version} of the program, later than this one, {}",
        P::runtime_version()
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
fn check_window(made_with: u64, window: Option<u64>) -> Result<(), OpenError> {
    // IDs it let go could be applied again if nothing refused them.
    if made_with != 0 && window.is_none() {
        return Err(OpenError::Settings(
            "this database forgets request IDs; open it with a retry window".into(),
        ));
    }
    Ok(())
}

struct IdRecordMeta {
    id: u128,
    command_hash: u128,
    seq: u64,
    reply_start: usize,
    reply_len: u32,
}

/// The request IDs of one log, and their replies, as a sorted 4 KiB
/// block-indexed `dimeids3` ID file.
struct IdFile {
    records: Vec<IdRecordMeta>,
    replies: Vec<u8>,
    oldest: u64,
    newest: u64,
}

impl IdFile {
    fn new() -> Self {
        IdFile {
            records: Vec::new(),
            replies: Vec::new(),
            oldest: u64::MAX,
            newest: 0,
        }
    }

    fn push_raw(&mut self, id: u128, command_hash: u128, seq: u64, raw_reply: &[u8]) {
        let reply_start = self.replies.len();
        self.replies.extend_from_slice(raw_reply);
        self.records.push(IdRecordMeta {
            id,
            command_hash,
            seq,
            reply_start,
            reply_len: raw_reply.len() as u32,
        });
        let time = key_time(id);
        self.oldest = self.oldest.min(time);
        self.newest = self.newest.max(time);
    }

    /// Streams all records sorted by `request_id` into 4 KiB CRC-protected
    /// blocks followed by a compact block-index footer (`dimeids3`) directly to
    /// `file` via [`StreamDisk`], without double-buffering the whole file in RAM.
    fn write_to<F: Disk>(
        &mut self,
        file: F,
        generation: u64,
        version: u32,
        flush: bool,
    ) -> io::Result<()> {
        self.records.sort_unstable_by_key(|r| (r.id, r.seq));
        let mut stream = StreamDisk::new(file, IDS_HEADER);
        let mut block: Vec<u8> = Vec::with_capacity(IDS_BLOCK_TARGET);
        let mut index: Vec<(u128, u128, u64, u32, u32)> = Vec::new();
        let mut block_offset = IDS_HEADER as u64;
        let mut first_id = 0u128;
        let mut last_id = 0u128;
        let mut record_count = 0u32;

        for rec in &self.records {
            let rec_bytes = 16 + 16 + 8 + 4 + rec.reply_len as usize;
            if record_count > 0 && block.len() + rec_bytes + 4 > IDS_BLOCK_TARGET {
                let block_crc = crc32c::crc32c(&block);
                put_u32(&mut block, block_crc);
                let block_len = block.len() as u32;
                stream.write_body(&block)?;
                index.push((first_id, last_id, block_offset, block_len, record_count));
                block_offset += u64::from(block_len);
                block.clear();
                record_count = 0;
            }
            if record_count == 0 {
                first_id = rec.id;
            }
            last_id = rec.id;
            record_count += 1;
            put_u128(&mut block, rec.id);
            put_u128(&mut block, rec.command_hash);
            put_u64(&mut block, rec.seq);
            put_u32(&mut block, rec.reply_len);
            let reply = &self.replies[rec.reply_start..rec.reply_start + rec.reply_len as usize];
            block.extend_from_slice(reply);
        }
        if record_count > 0 {
            let block_crc = crc32c::crc32c(&block);
            put_u32(&mut block, block_crc);
            let block_len = block.len() as u32;
            stream.write_body(&block)?;
            index.push((first_id, last_id, block_offset, block_len, record_count));
            block_offset += u64::from(block_len);
        }

        let index_offset = block_offset;
        let mut index_bytes = Vec::with_capacity(index.len() * IDS_INDEX_ENTRY + IDS_TRAILER);
        for &(first, last, offset, len, count) in &index {
            put_u128(&mut index_bytes, first);
            put_u128(&mut index_bytes, last);
            put_u64(&mut index_bytes, offset);
            put_u32(&mut index_bytes, len);
            put_u32(&mut index_bytes, count);
        }
        let index_crc = crc32c::crc32c(&index_bytes);
        put_u64(&mut index_bytes, index_offset);
        put_u32(&mut index_bytes, index.len() as u32);
        put_u32(&mut index_bytes, index_crc);
        stream.write_body(&index_bytes)?;

        let mut head = Vec::with_capacity(IDS_HEADER);
        put_u64(&mut head, IDS_MAGIC);
        put_u64(&mut head, generation);
        put_u64(&mut head, self.oldest);
        put_u64(&mut head, self.newest);
        put_u64(&mut head, self.records.len() as u64);
        put_u64(&mut head, stream.body_len);
        put_u64(&mut head, u64::from(version));
        let head_crc = crc32c::crc32c(&head);
        put_u32(&mut head, head_crc);
        let _ = stream.finish_with_header(&head, flush)?;
        Ok(())
    }
}

fn write_id_file<P: Program, D: Dir>(
    dir: &D,
    generation: u64,
    ids: &mut IdFile,
    faults: Faults,
) -> io::Result<()> {
    let file = dir.create("ids.tmp")?;
    ids.write_to(file, generation, P::runtime_version(), !faults.id_file_no_flush)?;
    dir.rename("ids.tmp", &ids_name(generation))
}

struct IdHeader {
    indexed: bool,
    oldest: u64,
    newest: u64,
    count: u64,
    body_len: u64,
    version: u32,
    file_len: u64,
}

fn parse_id_header(head: &[u8], generation: u64, file_len: u64) -> Result<IdHeader, OpenError> {
    let damaged = || OpenError::Corrupt(format!("ID file {generation} is damaged"));
    if head.len() < IDS_HEADER {
        return Err(damaged());
    }
    let mut r = Reader::new(&head[..IDS_HEADER]);
    let (magic, g, oldest, newest) = (r.u64(), r.u64(), r.u64(), r.u64());
    let (count, body_len, version, crc) = (r.u64(), r.u64(), r.u64(), r.u32());
    if magic == Some(OLD_IDS_MAGIC) {
        return Err(OpenError::Corrupt(
            "it was made by an earlier version of dimeDB".into(),
        ));
    }
    let indexed = match magic {
        Some(m) if m == IDS_MAGIC => true,
        Some(m) if m == LEGACY_IDS_MAGIC_V2 => false,
        _ => return Err(damaged()),
    };
    let (Some(oldest), Some(newest), Some(count), Some(body_len), Some(Ok(version))) = (
        oldest,
        newest,
        count,
        body_len,
        version.map(u32::try_from),
    ) else {
        return Err(damaged());
    };
    if g != Some(generation) || crc != Some(crc32c::crc32c(&head[..IDS_HEADER - 4])) {
        return Err(damaged());
    }
    Ok(IdHeader {
        indexed,
        oldest,
        newest,
        count,
        body_len,
        version,
        file_len,
    })
}

fn read_id_header_from_file(
    file: &mut impl Disk,
    generation: u64,
) -> Result<IdHeader, OpenError> {
    let damaged = || OpenError::Corrupt(format!("ID file {generation} is damaged"));
    let file_len = file.len()?;
    if file_len < IDS_HEADER as u64 {
        return Err(damaged());
    }
    let mut head = [0u8; IDS_HEADER];
    file.read_at(0, &mut head)?;
    parse_id_header(&head, generation, file_len)
}

/// When the oldest and newest request IDs in an ID file were made.
fn id_file_range<D: Dir>(dir: &D, generation: u64) -> Result<(u64, u64), OpenError> {
    let mut file = dir.open(&ids_name(generation))?;
    let head = read_id_header_from_file(&mut file, generation)?;
    Ok((head.oldest, head.newest))
}

/// Hands every record in an ID file to `each`, skipping `P::Reply` decoding
/// on `dimeids3` files whenever `version == P::runtime_version()` and
/// `need_reply(id)` is false.
fn read_id_file_with<P: Program, D: Dir>(
    dir: &D,
    generation: u64,
    mut need_reply: impl FnMut(u128) -> bool,
    mut each: impl FnMut(u128, Option<Recorded<P::Reply>>),
) -> Result<(), OpenError> {
    let damaged = || OpenError::Corrupt(format!("ID file {generation} is damaged"));
    let bytes = read_whole(&mut dir.open(&ids_name(generation))?)?;
    let head = parse_id_header(&bytes, generation, bytes.len() as u64)?;
    let end = usize::try_from(head.body_len)
        .ok()
        .and_then(|len| IDS_HEADER.checked_add(len))
        .filter(|&end| end.checked_add(4).is_some_and(|total| total <= bytes.len()))
        .ok_or_else(damaged)?;
    let crc = Reader::new(&bytes[end..]).u32();
    let expected_len = end
        .checked_add(4)
        .and_then(|n| n.checked_next_multiple_of(BLOCK));
    if crc != Some(crc32c::crc32c(&bytes[..end])) || expected_len != Some(bytes.len()) {
        return Err(damaged());
    }
    if head.version > P::runtime_version() {
        return Err(later::<P>(&format!("ID file {generation}"), head.version));
    }
    let unreadable = || {
        if head.version == P::runtime_version() {
            damaged()
        } else {
            cannot_read::<P>("replies", head.version)
        }
    };
    if !head.indexed {
        let mut r = Reader::new(&bytes[IDS_HEADER..end]);
        for _ in 0..head.count {
            let (id, recorded) = read_record::<P>(&mut r, head.version).ok_or_else(unreadable)?;
            each(id, Some(recorded));
        }
        if !r.is_empty() {
            return Err(unreadable());
        }
        return Ok(());
    }

    if end < IDS_HEADER + IDS_TRAILER {
        return Err(damaged());
    }
    let trailer_at = end - IDS_TRAILER;
    let mut tr = Reader::new(&bytes[trailer_at..end]);
    let (Some(index_offset), Some(num_blocks), Some(index_crc)) = (tr.u64(), tr.u32(), tr.u32())
    else {
        return Err(damaged());
    };
    let index_start = usize::try_from(index_offset).map_err(|_| damaged())?;
    let index_len = (num_blocks as usize)
        .checked_mul(IDS_INDEX_ENTRY)
        .ok_or_else(damaged)?;
    if index_start < IDS_HEADER || index_start.checked_add(index_len) != Some(trailer_at) {
        return Err(damaged());
    }
    if crc32c::crc32c(&bytes[index_start..trailer_at]) != index_crc {
        return Err(damaged());
    }
    let must_decode = head.version != P::runtime_version();
    let mut ir = Reader::new(&bytes[index_start..trailer_at]);
    let mut expected_block_start = IDS_HEADER;
    let mut seen = 0u64;
    for _ in 0..num_blocks {
        let (Some(_first_id), Some(_last_id), Some(block_off), Some(block_len), Some(rec_count)) =
            (ir.u128(), ir.u128(), ir.u64(), ir.u32(), ir.u32())
        else {
            return Err(damaged());
        };
        let b_start = usize::try_from(block_off).map_err(|_| damaged())?;
        let b_len = block_len as usize;
        if b_start != expected_block_start || b_len < 4 {
            return Err(damaged());
        }
        let b_end = b_start.checked_add(b_len).ok_or_else(damaged)?;
        if b_end > index_start {
            return Err(damaged());
        }
        let payload_end = b_end - 4;
        // Full-file `file_crc` already verified `bytes[..end]`, covering every
        // block payload and its trailing `block_crc`; skip redundant per-block
        // CRC recomputation on startup recovery.
        let mut br = Reader::new(&bytes[b_start..payload_end]);
        for _ in 0..rec_count {
            let (Some(id), Some(command_hash), Some(seq), Some(reply_len)) =
                (br.u128(), br.u128(), br.u64(), br.u32())
            else {
                return Err(damaged());
            };
            let raw_reply = br.take(reply_len as usize).ok_or_else(damaged)?;
            seen += 1;
            if must_decode || need_reply(id) {
                let reply =
                    decode_reply_exact::<P>(raw_reply, head.version).ok_or_else(unreadable)?;
                each(
                    id,
                    Some(Recorded {
                        command_hash,
                        seq,
                        reply,
                    }),
                );
            } else {
                each(id, None);
            }
        }
        if !br.is_empty() {
            return Err(damaged());
        }
        expected_block_start = b_end;
    }
    if expected_block_start != index_start || seen != head.count {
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

/// Bounded streaming reader for `slice-*` files that verifies the running
/// CRC32C against both the file's trailing checksum and the manifest's `crc`
/// without buffering the entire slice file in RAM.
fn load_slice_streaming<P: Program, D: Dir>(
    dir: &D,
    file: &StateFile,
    state: &mut P::State,
) -> Result<(), OpenError> {
    let name = file.name();
    let damaged = || OpenError::Corrupt(format!("{name} is damaged"));
    let mut disk = match dir.open(&name) {
        Ok(found) => found,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            return Err(OpenError::Corrupt(format!("{name} is missing")));
        }
        Err(e) => return Err(e.into()),
    };
    let file_len = disk.len()?;
    if file_len != file.len || file_len < (SEALED_HEADER + 4) as u64 {
        return Err(damaged());
    }
    let mut head = [0u8; SEALED_HEADER];
    disk.read_at(0, &mut head)?;
    let mut hr = Reader::new(&head);
    let (Some(magic), Some(body_len)) = (hr.u64(), hr.u64()) else {
        return Err(damaged());
    };
    if magic != STATE_MAGIC {
        return Err(damaged());
    }
    let body_end = body_len
        .checked_add(SEALED_HEADER as u64)
        .filter(|&end| {
            end.checked_add(4)
                .and_then(|n| n.checked_next_multiple_of(BLOCK as u64))
                == Some(file_len)
        })
        .ok_or_else(damaged)?;

    let mut crc = crc32c::crc32c(&head);
    let mut buf: Vec<u8> = Vec::with_capacity(SLICE_READ_BUF.min(body_len as usize).max(4096));
    let mut pos = 0usize;
    let mut file_off = SEALED_HEADER as u64;

    let ensure = |disk: &mut D::File,
                  buf: &mut Vec<u8>,
                  pos: &mut usize,
                  file_off: &mut u64,
                  crc: &mut u32,
                  need: usize|
     -> Result<bool, OpenError> {
        let avail = buf.len() - *pos;
        if avail >= need {
            return Ok(true);
        }
        let left_in_file = (body_end - *file_off) as usize;
        if avail + left_in_file < need {
            return Ok(false);
        }
        if *pos > 0 {
            buf.copy_within(*pos.., 0);
            buf.truncate(avail);
            *pos = 0;
        }
        let target_cap = need.max(SLICE_READ_BUF).min(avail + left_in_file);
        let to_read = (target_cap - avail).min(left_in_file);
        let old_len = buf.len();
        buf.resize(old_len + to_read, 0);
        disk.read_at(*file_off, &mut buf[old_len..])?;
        *crc = crc32c::crc32c_append(*crc, &buf[old_len..]);
        *file_off += to_read as u64;
        Ok(true)
    };

    while (buf.len() - pos) > 0 || file_off < body_end {
        if !ensure(&mut disk, &mut buf, &mut pos, &mut file_off, &mut crc, 17)? {
            return Err(damaged());
        }
        let mut ch = Reader::new(&buf[pos..pos + 17]);
        let (Some(table), Some(rows), Some(chunk_len)) = (ch.u8(), ch.u64(), ch.u64()) else {
            return Err(damaged());
        };
        pos += 17;
        let chunk_len_usize = usize::try_from(chunk_len).map_err(|_| damaged())?;
        if !ensure(
            &mut disk,
            &mut buf,
            &mut pos,
            &mut file_off,
            &mut crc,
            chunk_len_usize,
        )? {
            return Err(damaged());
        }
        let mut chunk = Reader::new(&buf[pos..pos + chunk_len_usize]);
        state
            .load_rows_bulk(table, rows, &mut chunk)
            .filter(|_| chunk.is_empty())
            .ok_or_else(damaged)?;
        pos += chunk_len_usize;
    }

    let mut crc_bytes = [0u8; 4];
    disk.read_at(body_end, &mut crc_bytes)?;
    let stored_crc = u32::from_le_bytes(crc_bytes);
    if stored_crc != crc || stored_crc != file.crc {
        return Err(damaged());
    }
    Ok(())
}

/// Puts the rows of the state files a manifest lists into `state`, which must be
/// empty. Slices are put right only by the writes since.
fn load_state<P: Program, D: Dir>(
    dir: &D,
    manifest: &Manifest,
    state: &mut P::State,
) -> Result<(), OpenError> {
    if let Some(file) = manifest.files.iter().find(|f| f.version > P::runtime_version()) {
        return Err(later::<P>(&file.name(), file.version));
    }
    // An earlier version's state is read only as one whole.
    if let Some(file) = manifest.files.iter().find(|f| f.version != P::runtime_version())
        && (manifest.files.len() > 1 || !file.whole)
    {
        return Err(not_closed(&file.name(), file.version));
    }
    // A whole state replaces what is there, so it goes first.
    let mut loaded_slices = false;
    for file in manifest.files.iter().filter(|f| f.whole) {
        let name = file.name();
        let damaged = || OpenError::Corrupt(format!("{name} is damaged"));
        let bytes = match dir.open(&name) {
            Ok(mut found) => read_whole(&mut found)?,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                return Err(OpenError::Corrupt(format!("{name} is missing")));
            }
            Err(e) => return Err(e.into()),
        };
        // It was flushed before it was listed, so no crash damages it.
        let (body, _) = unseal(&bytes, STATE_MAGIC)
            .filter(|&(_, crc)| crc == file.crc && bytes.len() as u64 == file.len)
            .ok_or_else(damaged)?;
        let mut r = Reader::new(body);
        let read = if file.version == P::runtime_version() {
            P::State::decode(&mut r)
        } else {
            P::upgrade_state(file.version, &mut r)
        };
        *state = read.filter(|_| r.is_empty()).ok_or_else(|| {
            if file.version == P::runtime_version() {
                damaged()
            } else {
                cannot_read::<P>("state", file.version)
            }
        })?;
    }
    for file in manifest.files.iter().filter(|f| !f.whole) {
        load_slice_streaming::<P, D>(dir, file, state)?;
        loaded_slices = true;
    }
    if loaded_slices {
        state.finish_bulk_load();
    }
    Ok(())
}

/// Makes the writes held, in the order of their rows, which is easier on the
/// memory and gives the same: a write replaces its row, whatever was there.
fn replay<S: Tables>(state: &mut S, held: &mut Vec<S::Write>) {
    // Stable, so that writes to one row stay in order.
    held.sort_by(S::order);
    for write in held.drain(..) {
        state.apply(&write);
    }
}

fn read_whole(file: &mut impl Disk) -> Result<Vec<u8>, OpenError> {
    let len = usize::try_from(file.len()?)
        .map_err(|_| OpenError::Corrupt("a file is too large".into()))?;
    let mut bytes = vec![0; len];
    file.read_at(0, &mut bytes)?;
    Ok(bytes)
}

/// Searches one ID file for `request_id`, opening the file at most once and
/// reading/CRC-checking only the single matching 4 KiB block on `dimeids3`.
/// When `range_known` is true, the caller already checked `cache` and confirmed
/// `time` falls within this file's cached `(oldest, newest)` range.
fn find_in_id_file_cached<P: Program, D: Dir>(
    dir: &D,
    generation: u64,
    time: u64,
    request_id: u128,
    cache: Option<&RwLock<IdFileCache>>,
    range_known: bool,
) -> Result<Option<Recorded<P::Reply>>, OpenError> {
    let mut cached = range_known;
    if !cached
        && let Some((oldest, newest)) = cache
            .and_then(|c| c.read().ok())
            .and_then(|c| c.ranges.get(&generation).copied())
    {
        cached = true;
        if time < oldest || time > newest {
            return Ok(None);
        }
    }
    let gone = |e: &io::Error| e.kind() == io::ErrorKind::NotFound;
    let damaged = || OpenError::Corrupt(format!("ID file {generation} is damaged"));
    let mut file = match dir.open(&ids_name(generation)) {
        Ok(file) => file,
        Err(e) if gone(&e) => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let head = match read_id_header_from_file(&mut file, generation) {
        Ok(h) => h,
        Err(OpenError::Io(e)) if gone(&e) => return Ok(None),
        Err(e) => return Err(e),
    };
    if !cached
        && let Some(c) = cache
        && let Ok(mut guard) = c.write()
    {
        guard.ranges.insert(generation, (head.oldest, head.newest));
    }
    if time < head.oldest || time > head.newest || head.count == 0 {
        return Ok(None);
    }
    let end = head
        .body_len
        .checked_add(IDS_HEADER as u64)
        .filter(|&end| end.checked_add(4).is_some_and(|total| total <= head.file_len))
        .ok_or_else(damaged)?;
    let expected_len = end
        .checked_add(4)
        .and_then(|n| n.checked_next_multiple_of(BLOCK as u64));
    if expected_len != Some(head.file_len) {
        return Err(damaged());
    }
    if head.version > P::runtime_version() {
        return Err(later::<P>(&format!("ID file {generation}"), head.version));
    }
    let unreadable = || {
        if head.version == P::runtime_version() {
            damaged()
        } else {
            cannot_read::<P>("replies", head.version)
        }
    };

    if !head.indexed {
        // Legacy `dimeids2` fallback on the already-open file handle.
        let bytes = match read_whole(&mut file) {
            Ok(bytes) => bytes,
            Err(OpenError::Io(e)) if gone(&e) => return Ok(None),
            Err(e) => return Err(e),
        };
        let end_usize = usize::try_from(end).map_err(|_| damaged())?;
        if bytes.len() as u64 != head.file_len {
            return Err(damaged());
        }
        let crc = Reader::new(&bytes[end_usize..]).u32();
        if crc != Some(crc32c::crc32c(&bytes[..end_usize])) {
            return Err(damaged());
        }
        let mut r = Reader::new(&bytes[IDS_HEADER..end_usize]);
        for _ in 0..head.count {
            let (id, recorded) = read_record::<P>(&mut r, head.version).ok_or_else(unreadable)?;
            if id == request_id {
                return Ok(Some(recorded));
            }
        }
        if !r.is_empty() {
            return Err(unreadable());
        }
        return Ok(None);
    }

    // Indexed `dimeids3`: read 16-byte trailer + CRC-verified block index,
    // binary-search for the single 4 KiB block covering `request_id`, and
    // read/CRC only that one block.
    if end < (IDS_HEADER + IDS_TRAILER) as u64 {
        return Err(damaged());
    }
    let trailer_at = end - IDS_TRAILER as u64;
    let mut trailer = [0u8; IDS_TRAILER];
    match file.read_at(trailer_at, &mut trailer) {
        Ok(()) => {}
        Err(e) if gone(&e) => return Ok(None),
        Err(e) => return Err(e.into()),
    }
    let mut tr = Reader::new(&trailer);
    let (Some(index_offset), Some(num_blocks), Some(index_crc)) = (tr.u64(), tr.u32(), tr.u32())
    else {
        return Err(damaged());
    };
    let index_len = (num_blocks as u64)
        .checked_mul(IDS_INDEX_ENTRY as u64)
        .ok_or_else(damaged)?;
    if index_offset < IDS_HEADER as u64 || index_offset.checked_add(index_len) != Some(trailer_at) {
        return Err(damaged());
    }
    if num_blocks == 0 {
        return Ok(None);
    }
    let index_len_usize = usize::try_from(index_len).map_err(|_| damaged())?;
    let mut index_buf = vec![0u8; index_len_usize];
    match file.read_at(index_offset, &mut index_buf) {
        Ok(()) => {}
        Err(e) if gone(&e) => return Ok(None),
        Err(e) => return Err(e.into()),
    }
    if crc32c::crc32c(&index_buf) != index_crc {
        return Err(damaged());
    }

    let mut lo = 0usize;
    let mut hi = num_blocks as usize;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let off = mid * IDS_INDEX_ENTRY;
        let last_id = u128::from_le_bytes(index_buf[off + 16..off + 32].try_into().unwrap());
        if last_id < request_id {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    if lo == num_blocks as usize {
        return Ok(None);
    }
    let off = lo * IDS_INDEX_ENTRY;
    let mut er = Reader::new(&index_buf[off..off + IDS_INDEX_ENTRY]);
    let (Some(first_id), Some(_last_id), Some(block_off), Some(block_len), Some(rec_count)) =
        (er.u128(), er.u128(), er.u64(), er.u32(), er.u32())
    else {
        return Err(damaged());
    };
    if request_id < first_id {
        return Ok(None);
    }
    let b_len = block_len as usize;
    if b_len < 4
        || block_off < IDS_HEADER as u64
        || block_off
            .checked_add(u64::from(block_len))
            .is_none_or(|b_end| b_end > index_offset)
    {
        return Err(damaged());
    }
    let mut block = vec![0u8; b_len];
    match file.read_at(block_off, &mut block) {
        Ok(()) => {}
        Err(e) if gone(&e) => return Ok(None),
        Err(e) => return Err(e.into()),
    }
    let payload_end = b_len - 4;
    let stored_crc = Reader::new(&block[payload_end..])
        .u32()
        .ok_or_else(damaged)?;
    if crc32c::crc32c(&block[..payload_end]) != stored_crc {
        return Err(damaged());
    }
    let mut br = Reader::new(&block[..payload_end]);
    for _ in 0..rec_count {
        let (Some(id), Some(command_hash), Some(seq), Some(reply_len)) =
            (br.u128(), br.u128(), br.u64(), br.u32())
        else {
            return Err(damaged());
        };
        let raw_reply = br.take(reply_len as usize).ok_or_else(damaged)?;
        if id == request_id {
            let reply =
                decode_reply_exact::<P>(raw_reply, head.version).ok_or_else(unreadable)?;
            return Ok(Some(Recorded {
                command_hash,
                seq,
                reply,
            }));
        }
        if id > request_id {
            return Ok(None);
        }
    }
    if !br.is_empty() {
        return Err(damaged());
    }
    Ok(None)
}

/// Like [`find_recorded`], reusing a shared [`IdFileCache`] to skip `dir.list()`
/// and out-of-range `ids-*` files on cached cold hits.
pub fn find_recorded_with_cache<P: Program, D: Dir>(
    dir: &D,
    request_id: u128,
    faults: Faults,
    cache: Option<&RwLock<IdFileCache>>,
) -> Result<Option<Recorded<P::Reply>>, OpenError> {
    let time = key_time(request_id);
    // Fast path: check cached `ids-*` files whose `(oldest, newest)` range covers
    // `time` directly without calling `dir.list()` (avoiding directory-inode
    // contention with concurrent log rotation and pruning). Since `ids-*` files
    // are immutable once created, a verified hit here is authoritative; misses
    // fall through to the full directory scan below.
    let mut already_checked: Vec<u64> = Vec::new();
    if let Some(c) = cache
        && let Ok(guard) = c.read()
    {
        for (&g, &(oldest, newest)) in guard.ranges.iter().rev() {
            if time >= oldest && time <= newest {
                already_checked.push(g);
            }
        }
    }
    for &g in &already_checked {
        if let Some(found) = find_in_id_file_cached::<P, D>(dir, g, time, request_id, cache, true)?
        {
            return Ok(Some(found));
        }
    }

    let gone = |e: &io::Error| e.kind() == io::ErrorKind::NotFound;
    // Snapshot log generations BEFORE listing `ids-*`: any log pruned before
    // this point already has a durable `ids-*` file visible in step 2.
    let mut logs: Vec<u64> = dir
        .list()?
        .iter()
        .filter_map(|n| generation(n, "log-"))
        .collect();
    logs.sort_unstable();

    let mut id_files: Vec<u64> = dir
        .list()?
        .iter()
        .filter_map(|n| generation(n, "ids-"))
        .collect();
    id_files.sort_unstable();
    let checked_ids: HashSet<u64> = id_files.iter().copied().collect();

    // Filter remaining `id_files` under a single read lock.
    let candidates: Vec<(u64, bool)> = if let Some(c) = cache
        && let Ok(guard) = c.read()
    {
        id_files
            .iter()
            .rev()
            .filter(|&&g| !already_checked.contains(&g))
            .filter_map(|&g| match guard.ranges.get(&g).copied() {
                Some((oldest, newest)) => (time >= oldest && time <= newest).then_some((g, true)),
                None => Some((g, false)),
            })
            .collect()
    } else {
        id_files
            .iter()
            .rev()
            .filter(|&&g| !already_checked.contains(&g))
            .map(|&g| (g, false))
            .collect()
    };
    for (g, range_known) in candidates {
        if let Some(found) =
            find_in_id_file_cached::<P, D>(dir, g, time, request_id, cache, range_known)?
        {
            return Ok(Some(found));
        }
    }

    // Only scan logs that did not already have a compact `ids-*` file. If a
    // log disappears concurrently, its `ids-*` file is now durable.
    for &g in logs.iter().rev() {
        if checked_ids.contains(&g) {
            continue;
        }
        let file = match dir.open(&log_name(g)) {
            Ok(file) => file,
            Err(e) if gone(&e) => {
                if let Some(found) =
                    find_in_id_file_cached::<P, D>(dir, g, time, request_id, cache, false)?
                {
                    return Ok(Some(found));
                }
                continue;
            }
            Err(e) => return Err(e.into()),
        };
        match Log::find_request_id::<P>(file, faults, g, request_id) {
            Ok(Some((command_hash, seq, reply))) => {
                return Ok(Some(Recorded {
                    command_hash,
                    seq,
                    reply,
                }));
            }
            Ok(None) => {}
            Err(OpenError::Io(e)) if gone(&e) => {
                if let Some(found) =
                    find_in_id_file_cached::<P, D>(dir, g, time, request_id, cache, false)?
                {
                    return Ok(Some(found));
                }
            }
            Err(e) => return Err(e),
        }
    }
    Ok(None)
}

/// Like [`find`], returning the full [`Recorded`] entry (`command_hash`, `seq`,
/// and `reply`). Searches compact `ids-*` files whose key-time range covers
/// `request_id` first, and only scans `log-*` files that do not yet have an
/// `ids-*` file.
pub fn find_recorded<P: Program, D: Dir>(
    dir: &D,
    request_id: u128,
    faults: Faults,
) -> Result<Option<Recorded<P::Reply>>, OpenError> {
    find_recorded_with_cache::<P, D>(dir, request_id, faults, None)
}

/// Where a request ID was recorded, and its reply, if a log or ID file holds
/// it. May run beside the writer and the housekeeper. A request still being
/// stored may or may not be found.
pub fn find<P: Program, D: Dir>(
    dir: &D,
    request_id: u128,
    faults: Faults,
) -> Result<Option<(u64, P::Reply)>, OpenError> {
    Ok(find_recorded::<P, D>(dir, request_id, faults)?.map(|r| (r.seq, r.reply)))
}

fn is_db_file(name: &str) -> bool {
    matches!(name, "manifest" | "schema" | "spare" | "LOCK")
        || name.starts_with("log-")
        || name.starts_with("ids-")
        || name.starts_with("slice-")
        || name.starts_with("whole-")
        || name.ends_with(".tmp")
}

/// Bytes in the database's files.
pub fn disk_use<D: Dir>(dir: &D) -> io::Result<u64> {
    let mut total = 0;
    for name in dir.list()? {
        if !is_db_file(&name) {
            continue;
        }
        match dir.open(&name) {
            Ok(mut file) => total += file.len()?,
            Err(e)
                if e.kind() == io::ErrorKind::NotFound
                    || e.kind() == io::ErrorKind::IsADirectory => {}
            Err(e) => return Err(e),
        }
    }
    Ok(total)
}

/// Zeroes `[0..len)` of an open file by writing real zero blocks from the
/// static `ZEROS` buffer with async writeback throttling.
///
/// Intentionally avoids `fallocate(FALLOC_FL_ZERO_RANGE)`: on ext4,
/// `FALLOC_FL_ZERO_RANGE` leaves extents marked unwritten, which forces ext4
/// to split extents and journal metadata on every subsequent WAL `fdatasync`,
/// more than doubling flush latency.
fn zero_file_in_place<F: Disk>(file: &mut F, len: u64, header: &[u8]) -> io::Result<()> {
    let mut at = 0u64;
    let mut flushed_async = 0u64;
    while at < len {
        let n = (len - at).min(ZEROS.len() as u64) as usize;
        file.write_at(at, &ZEROS[..n])?;
        at += n as u64;
        if at - flushed_async >= FLUSH_EVERY as u64 {
            file.flush_range_async(flushed_async, at - flushed_async);
            flushed_async = at;
        }
    }
    if !header.is_empty() {
        file.write_at(0, header)?;
    }
    file.flush()?;
    if len >= FLUSH_EVERY as u64 {
        file.advise_dontneed(0, len);
    }
    Ok(())
}

/// Fills a new file with zeros, so that later flushes change no file metadata,
/// puts `header` at the front, and flushes it.
fn zeroed<D: Dir>(dir: &D, name: &str, len: u64, header: &[u8]) -> io::Result<D::File> {
    let mut file = dir.create(name)?;
    zero_file_in_place(&mut file, len, header)?;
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
    /// From the manifest recovered from.
    kept_from: u64,
    /// The newest time on disk, which recovery will start from.
    stored_ms: u64,
    opening: OpenTimes,
    /// Shared `(oldest, newest)` range cache for `ids-*` files, pre-warmed
    /// during recovery and shared between `house_loop` and cold lookups.
    id_cache: Arc<RwLock<IdFileCache>>,
}

/// Where the time went in opening a database, in microseconds. Only measured
/// and reported: nothing depends on it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OpenTimes {
    /// Listing the files, removing unfinished ones and syncing the directory.
    pub files_us: u64,
    /// Reading the manifest and putting the state together from the files it
    /// lists.
    pub state_us: u64,
    /// Reading the ID files that hold IDs not yet expired.
    pub id_files_us: u64,
    /// Reading the logs after those files, but the newest, and making their
    /// changes.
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

/// Recovered storage and state for read-only log replay (e.g. a standby replica
/// in `dimedb-replication`).
pub struct ReplayStore<P: Program, D: Dir> {
    pub store: Store<D>,
    pub state: P::State,
    pub seq: u64,
}

/// Opens a database directory for log replay without constructing a writer.
pub fn open_for_replay<P: Program, D: Dir + Clone + Send + Sync + 'static>(
    dir: D,
    log_size: u64,
    window: Option<u64>,
) -> Result<ReplayStore<P, D>, OpenError> {
    let Recovered { store, image } = open::<P, D>(dir, log_size, window, Faults::default())?;
    Ok(ReplayStore {
        store,
        state: image.state,
        seq: image.seq,
    })
}

/// Recovered storage, state, and warm request IDs for consensus replicas
/// (e.g. `dimedb-consensus`), enabling instant in-memory `Follower <-> Leader`
/// role transitions without reopening from disk.
pub struct ConsensusStore<P: Program, D: Dir> {
    pub store: Store<D>,
    pub state: P::State,
    pub ids: Ids<P::Reply>,
    pub seq: u64,
    pub now_ms: u64,
}

/// Opens a database directory for consensus replication, returning the
/// recovered store, state, warm request IDs, sequence number, and clock floor.
pub fn open_for_consensus<P: Program, D: Dir + Clone + Send + Sync + 'static>(
    dir: D,
    log_size: u64,
    window: Option<u64>,
) -> Result<ConsensusStore<P, D>, OpenError> {
    let Recovered { store, image } = open::<P, D>(dir, log_size, window, Faults::default())?;
    Ok(ConsensusStore {
        store,
        state: image.state,
        ids: image.ids,
        seq: image.seq,
        now_ms: image.now_ms,
    })
}

/// Recovers a database, creating an empty one if there is none. On success,
/// everything in the image is on stable storage.
pub(crate) fn open<P: Program, D: Dir + Clone + Send + Sync + 'static>(
    dir: D,
    log_size: u64,
    window: Option<u64>,
    faults: Faults,
) -> Result<Recovered<P, D>, OpenError> {
    open_with_scope::<P, D>(dir, log_size, window, faults, None)
}

/// Like [`open`], binding `scope` inside the cold-ID disk loader so dynamic
/// schemas (`DynamicEngine`) decode cold replies cleanly.
pub(crate) fn open_with_scope<P: Program, D: Dir + Clone + Send + Sync + 'static>(
    dir: D,
    log_size: u64,
    window: Option<u64>,
    faults: Faults,
    scope: Option<ScopeEnter>,
) -> Result<Recovered<P, D>, OpenError> {
    let mut times = OpenTimes::default();
    let begin = Instant::now();
    let log_size = whole_blocks(log_size);
    let max_batch = (log_size - BLOCK as u64).min(MAX_BATCH as u64) as usize;
    let names = dir.list()?;
    let earlier = |n: &String| n == "log" || n.starts_with("snapshot-");
    if names.iter().any(earlier) {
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
    let stored_schema = read_schema(&dir)?;
    let current = current_schema::<P>();
    if let Some(stored) = &stored_schema {
        verify_schema::<P>(stored, &current)?;
    }
    let manifest = read_manifest(&dir)?;
    let id_cache = Arc::new(RwLock::new(IdFileCache::default()));
    let mut ids = Ids::new(window);
    {
        let dir = dir.clone();
        let scope = scope.clone();
        let id_cache = id_cache.clone();
        ids.set_loader(Arc::new(move |id| {
            let _g = scope.as_ref().map(|f| f());
            find_recorded_with_cache::<P, D>(&dir, id, faults, Some(&id_cache))
        }));
    }
    let mut image = Image::<P> {
        state: P::State::default(),
        ids,
        seq: 0,
        now_ms: 0,
    };
    if let Some(m) = &manifest {
        if m.version > P::runtime_version() {
            return Err(later::<P>("the manifest", m.version));
        }
        if !P::State::TAGS.is_empty() && !P::State::TAGS.contains(&m.cursor.table) {
            return Err(OpenError::Corrupt(format!(
                "manifest cursor has unknown table {}",
                m.cursor.table
            )));
        }
        if let Some(after) = &m.cursor.after
            && P::State::key_cmp(m.cursor.table, after, after).is_none()
        {
            return Err(OpenError::Corrupt(
                "manifest cursor has unreadable key".into(),
            ));
        }
        check_window(m.window, window)?;
        load_state::<P, D>(&dir, m, &mut image.state)?;
        image.ids.forget_before(m.horizon);
        image.now_ms = m.now_ms;
    }
    let from = manifest.as_ref().map_or(0, Manifest::logs_from);
    let mut cover = manifest.as_ref().map_or(0, Manifest::cover_seq);
    let newest_copy = (manifest.iter().flat_map(|m| &m.files))
        .map(|f| f.seq)
        .max()
        .unwrap_or(0);
    if faults.replay_from_newest {
        cover = newest_copy;
    }
    times.state_us = micros(at);

    let at = Instant::now();
    // Nothing else is waiting for the processors yet.
    let threads = load_threads();
    if let Some(m) = &manifest {
        let present: HashSet<u64> = names.iter().filter_map(|n| generation(n, "ids-")).collect();
        let horizon = image.ids.horizon();
        let forget_ids = faults.forget_ids;
        if let Some(s) = image.ids.slice {
            let hot_cutoff = m.now_ms.saturating_sub(image.ids.hot_window_ms());
            // Stream ID files: buckets wholly older than `hot_cutoff` are loaded
            // directly into compact cold Bloom filters (~2 bytes/ID) without ever
            // allocating hot `HashMap` entries or decoding cold `P::Reply` values.
            let mut hot_records: Vec<(u128, Recorded<P::Reply>)> = Vec::new();
            for g in m.ids_from..from {
                if !present.contains(&g) {
                    return Err(OpenError::Corrupt(format!("ID file {g} is missing")));
                }
                if faults.skip_id_files {
                    continue;
                }
                let range = id_file_range(&dir, g)?;
                if let Ok(mut guard) = id_cache.write() {
                    guard.insert(g, range);
                }
                // Older ones are only there to be looked up.
                if range.1 < horizon {
                    continue;
                }
                let mut cold_buckets: BTreeMap<u64, Vec<u128>> = BTreeMap::new();
                read_id_file_with::<P, D>(
                    &dir,
                    g,
                    |id| {
                        !forget_ids
                            && key_time(id) >= horizon
                            && (key_time(id) / s)
                                .saturating_add(1)
                                .saturating_mul(s)
                                > hot_cutoff
                    },
                    |id, recorded| {
                        if forget_ids || key_time(id) < horizon {
                            return;
                        }
                        let group_end = (key_time(id) / s).saturating_add(1).saturating_mul(s);
                        if group_end <= hot_cutoff {
                            cold_buckets.entry(key_time(id) / s).or_default().push(id);
                        } else if let Some(recorded) = recorded {
                            hot_records.push((id, recorded));
                        }
                    },
                )?;
                for (group, keys) in cold_buckets {
                    image.ids.insert_cold_keys(group, &keys);
                }
            }
            if !hot_records.is_empty() {
                image.ids.insert_many(threads, |insert| {
                    for (id, recorded) in hot_records {
                        insert(id, recorded);
                    }
                });
            }
        } else {
            image
                .ids
                .insert_many(threads, |insert| -> Result<(), OpenError> {
                    for g in m.ids_from..from {
                        if !present.contains(&g) {
                            return Err(OpenError::Corrupt(format!("ID file {g} is missing")));
                        }
                        if faults.skip_id_files {
                            continue;
                        }
                        let range = id_file_range(&dir, g)?;
                        if let Ok(mut guard) = id_cache.write() {
                            guard.insert(g, range);
                        }
                        if range.1 < horizon {
                            continue;
                        }
                        read_id_file_with::<P, D>(
                            &dir,
                            g,
                            |_| !forget_ids,
                            |id, recorded| {
                                if !forget_ids
                                    && let Some(recorded) = recorded
                                {
                                    insert(id, recorded);
                                }
                            },
                        )?;
                    }
                    Ok(())
                })?;
        }
        if let Ok(mut guard) = id_cache.write() {
            guard.min_kept = m.ids_from;
        }
    }
    times.id_files_us = micros(at);
    let mut logs: Vec<u64> = names.iter().filter_map(|n| generation(n, "log-")).collect();
    let empty = logs.is_empty() && manifest.is_none();
    // Older ones were left by a removal that a crash cut short.
    logs.retain(|&g| g >= from);
    logs.sort_unstable();
    if !empty && (logs.is_empty() || logs.iter().zip(from..).any(|(&g, want)| g != want)) {
        return Err(OpenError::Corrupt(format!(
            "a log is missing at or after generation {from}"
        )));
    }
    if manifest.is_some() {
        let mut file = dir.open(&log_name(from))?;
        image.seq = log::first_seq(&mut file)?.saturating_sub(1);
        if image.seq > cover {
            return Err(OpenError::Corrupt(format!(
                "log {from} starts after change {}, but the state is only sure up to {cover}",
                image.seq
            )));
        }
    }

    let mut current_log = None;
    let mut at = Instant::now();
    let mut held: Vec<Write<P>> = Vec::new();
    image
        .ids
        .insert_many(threads, |insert| -> Result<(), OpenError> {
            for (i, &g) in logs.iter().enumerate() {
                let newest = i + 1 == logs.len();
                if newest {
                    times.logs_us = micros(at);
                    at = Instant::now();
                }
                let skip = faults.skip_log && i == 0 && !newest;
                let file = dir.open(&log_name(g))?;
                let first_seq = image.seq + 1;
                let (log, next_seq) =
                    Log::open::<P>(file, faults, g, first_seq, newest, |entry| {
                        image.seq = entry.seq;
                        if skip {
                            return;
                        }
                        image.now_ms = image.now_ms.max(entry.now_ms);
                        if entry.seq > cover {
                            held.extend(entry.changes);
                            if held.len() >= REPLAY_BATCH {
                                replay(&mut image.state, &mut held);
                            }
                        }
                        if !faults.forget_ids {
                            let recorded = Recorded {
                                command_hash: entry.command_hash,
                                seq: entry.seq,
                                reply: entry.reply,
                            };
                            insert(entry.request_id, recorded);
                        }
                    })?;
                debug_assert_eq!(next_seq, image.seq + 1);
                image.now_ms = image.now_ms.max(log.time_ms());
                current_log = Some((g, log));
            }
            Ok(())
        })?;
    replay(&mut image.state, &mut held);
    // A slice may hold changes made while it was copied: the logs must too.
    let stored = manifest.as_ref().map_or(0, |m| m.seq).max(newest_copy);
    if image.seq < stored {
        return Err(OpenError::Corrupt(format!(
            "the logs end at change {}, but the state holds change {stored}",
            image.seq
        )));
    }

    if let Some(window) = window {
        image.ids.forget_before(image.now_ms.saturating_sub(window));
        // Compact any durable buckets older than the hot window into cold Bloom
        // filters immediately after recovery finishes.
        image.ids.demote_hot(image.now_ms, image.seq, usize::MAX);
    }

    let (generation, log, inline) = match current_log {
        Some((g, log)) if log.version() == P::runtime_version() => (g, log, 0),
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
                P::runtime_version(),
                faults,
            )?;
            (g, log, u64::from(inline))
        }
    };
    if stored_schema.as_ref() != Some(&current) {
        write_schema(&dir, &current)?;
    }
    times.newest_log_us = micros(at);
    times.total_us = micros(begin);
    // Without a window, everything is on record.
    let kept_from = match &manifest {
        Some(m) if m.window != 0 => m.kept_from,
        _ => 0,
    };
    Ok(Recovered {
        store: Store {
            dir,
            log,
            generation,
            log_size,
            max_batch,
            version: P::runtime_version(),
            faults,
            failed: false,
            rotations: 0,
            inline_logs: inline,
            kept_from,
            stored_ms: image.now_ms,
            opening: times,
            id_cache,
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

    pub(crate) fn id_cache(&self) -> Arc<RwLock<IdFileCache>> {
        self.id_cache.clone()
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

    /// Like [`Self::append`], stamping the frame header and padding directly
    /// into `frame` (which already holds `FRAME_HEADER` reserved leading bytes
    /// followed by the payload) to avoid copying the payload into `Log::frame_buf`.
    pub(crate) fn append_in_place(
        &mut self,
        first_seq: u64,
        count: u32,
        frame: &mut Vec<u8>,
        time_ms: u64,
    ) -> io::Result<()> {
        if self.is_poisoned() {
            return Err(io::Error::other("an earlier write or flush failed"));
        }
        let payload_len = frame.len().saturating_sub(log::FRAME_HEADER);
        if !self.log.fits(payload_len) {
            self.rotate(first_seq)?;
        }
        self.log
            .append_in_place(first_seq, count, frame, time_ms)?;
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

/// What a step, or a close, has just saved.
#[derive(Debug, Clone, Copy, Default)]
pub struct Built {
    /// The size of the state file written, or 0 if none was.
    pub bytes: u64,
    /// Rows in it, and the chunks they were copied in.
    pub rows: u64,
    pub chunks: u64,
    /// Passes finished in all.
    pub passes: u64,
    /// Closed logs that a recovery would now replay.
    pub logs_behind: u64,
    /// What became of a request ID made since this is on record.
    pub kept_from: u64,
}

/// Cached `(oldest, newest)` key-time ranges for `ids-*` files, keyed by log
/// generation. Shared between the housekeeper and cold lookup paths so neither
/// re-reads the header of every retained ID file.
#[derive(Debug, Default, Clone)]
pub struct IdFileCache {
    ranges: BTreeMap<u64, (u64, u64)>,
    min_kept: u64,
}

impl IdFileCache {
    pub(crate) fn insert(&mut self, generation: u64, range: (u64, u64)) {
        self.ranges.insert(generation, range);
    }

    pub(crate) fn merge_from(&mut self, other: &IdFileCache) {
        for (&g, &range) in &other.ranges {
            self.ranges.insert(g, range);
        }
        if other.min_kept > self.min_kept {
            self.min_kept = other.min_kept;
            self.ranges.retain(|&g, _| g >= self.min_kept);
        }
    }
}

/// The ID files of these logs, each with `(generation, oldest, newest)`.
fn id_file_ranges<D: Dir>(
    dir: &D,
    logs: Range<u64>,
    mut cache: Option<&mut IdFileCache>,
) -> Result<Vec<(u64, u64, u64)>, OpenError> {
    let mut out = Vec::with_capacity((logs.end - logs.start) as usize);
    for g in logs {
        let (oldest, newest) =
            if let Some(cached) = cache.as_ref().and_then(|c| c.ranges.get(&g).copied()) {
                cached
            } else {
                let range = id_file_range(dir, g)?;
                if let Some(c) = cache.as_deref_mut() {
                    c.ranges.insert(g, range);
                }
                range
            };
        out.push((g, oldest, newest));
    }
    Ok(out)
}

/// Reads the closed logs `logs`, which follow change `seq`, and writes each
/// one's ID file, noting `(generation, oldest, newest)` in `files`. Uses
/// [`Log::scan_ids`] so `dimedb03` logs avoid decoding `Write<P>` or `P::Reply`.
fn read_closed_logs<P: Program, D: Dir>(
    dir: &D,
    logs: Range<u64>,
    mut seq: u64,
    faults: Faults,
    files: &mut Vec<(u64, u64, u64)>,
) -> Result<(u64, u64), OpenError> {
    let mut time_ms = 0;
    for g in logs.clone() {
        let file = dir.open(&log_name(g))?;
        let mut ids = IdFile::new();
        let (next, log_time) =
            Log::scan_ids::<P>(file, faults, g, seq + 1, |entry_seq, req_id, cmd_hash, reply| {
                ids.push_raw(req_id, cmd_hash, entry_seq, reply);
            })?;
        seq = next - 1;
        time_ms = time_ms.max(log_time);
        write_id_file::<P, D>(dir, g, &mut ids, faults)?;
        files.push((g, ids.oldest, ids.newest));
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
    Ok((seq, time_ms))
}

/// Takes the logs before `up_to` into the manifest `last`: writes the ID files
/// of those it has not seen, and returns the manifest that says so, listing the
/// same state files.
fn take_in<P: Program, D: Dir>(
    dir: &D,
    last: &Manifest,
    up_to: u64,
    limits: &Limits,
    times: Times,
    faults: Faults,
    mut cache: Option<&mut IdFileCache>,
) -> Result<Manifest, OpenError> {
    let window = limits.retry_window_ms;
    // With a window, the ID files it may rely on, and when the oldest/newest ID
    // in each was made.
    let mut files = match window {
        Some(_) => id_file_ranges(dir, last.ids_from..last.generation, cache.as_deref_mut())?,
        None => Vec::new(),
    };
    let existing = files.len();
    let logs = last.generation..up_to;
    let (seq, time_ms) = read_closed_logs::<P, D>(dir, logs, last.seq, faults, &mut files)?;
    if let Some(c) = cache.as_deref_mut() {
        for &(g, oldest, newest) in &files[existing..] {
            c.ranges.insert(g, (oldest, newest));
        }
    }
    let now_ms = last.now_ms.max(time_ms);
    let mut next = Manifest {
        version: P::runtime_version(),
        window: 0,
        horizon: 0,
        now_ms,
        ids_from: 0,
        kept_from: 0,
        generation: up_to,
        seq,
        since: last.since,
        cursor: last.cursor.clone(),
        tags: P::State::TAGS.to_vec(),
        rows: last.rows,
        files: last.files.clone(),
    };
    let Some(window) = window else {
        return Ok(next);
    };
    let mut horizon = (last.horizon)
        .max(now_ms.saturating_sub(window))
        .max(times.horizon)
        .max(times.now_ms.saturating_sub(window));
    if faults.forget_early {
        horizon = horizon.max(now_ms);
    }
    let keep = limits.lookup_window_ms.unwrap_or(window).max(window);
    let kept_from = last
        .kept_from
        .max(times.now_ms.max(now_ms).saturating_sub(keep));
    // Files older than both are no longer needed.
    let needed = kept_from.min(horizon);
    next.ids_from = files
        .iter()
        .find(|&&(_, _, newest)| newest >= needed)
        .map_or(up_to, |&(g, _, _)| g);
    if let Some(c) = cache {
        c.min_kept = next.ids_from;
        c.ranges.retain(|&g, _| g >= next.ids_from);
    }
    next.window = window;
    next.horizon = horizon;
    next.kept_from = kept_from;
    Ok(next)
}

/// Puts a manifest in place, once all it lists is sure to last, and waits until
/// it is too.
fn write_manifest<D: Dir>(dir: &D, manifest: &Manifest, faults: Faults) -> Result<(), OpenError> {
    // The names of the files just written.
    dir.sync()?;
    let mut bytes = sealed(MANIFEST_MAGIC);
    manifest.encode(&mut bytes);
    seal(&mut bytes);
    let flush = !faults.manifest_no_flush;
    write_file(dir, "manifest.tmp", MANIFEST, &bytes, flush)?;
    if faults.prune_early {
        remove_unneeded(dir, None, faults, &mut |_| {})?;
    }
    dir.sync()?;
    Ok(())
}

/// One step of saving the state: the next share of its rows, copied a chunk at a
/// time, then a manifest that lists them.
///
/// Call [`Slicer::step`] until it returns true, each time with the state as it
/// is on disk, which may have changed in between, then [`Slicer::finish`].
/// Nothing is written before that, so a step may be dropped.
pub struct Slicer<P: Program> {
    /// The log whose start this step follows.
    generation: u64,
    /// The manifest before it.
    last: Manifest,
    policy: SnapshotPolicy,
    faults: Faults,
    /// Every row is to be copied in this step, and the files there are done
    /// without.
    all: bool,
    since: u64,
    cursor: Cursor,
    /// Rows still to copy, known once the first chunk is taken.
    wanted: Option<u64>,
    /// Rows in the state then.
    total: u64,
    /// The last key the table being copied had when the step got to it.
    bound: Option<Option<Vec<u8>>>,
    /// The last change in the state when the first chunk was taken.
    seq: u64,
    /// Times the end of a table has been reached.
    ends: usize,
    /// The chunks copied, each in a buffer of its own: growing one buffer would
    /// move all of it while changes wait.
    parts: Vec<Vec<u8>>,
    pieces: Vec<Piece>,
    rows: u64,
    chunks: u64,
    done: bool,
    program: PhantomData<fn() -> P>,
}

impl<P: Program> Slicer<P> {
    /// A step for the logs closed before `generation`, which must be that of a
    /// log that has been started. `None` if there has been one, unless
    /// `refresh` asks for what the manifest says about request IDs to be brought
    /// up to date, as time has passed: that step copies nothing.
    pub fn start<D: Dir>(
        dir: &D,
        generation: u64,
        policy: SnapshotPolicy,
        refresh: bool,
        faults: Faults,
    ) -> Result<Option<Slicer<P>>, OpenError> {
        let last = read_manifest(dir)?.unwrap_or_default();
        if generation == 0
            || last.generation > generation
            || (last.generation == generation && !refresh)
        {
            return Ok(None);
        }
        let repeat = last.generation == generation;
        let tags = P::State::TAGS;
        let new = last.files.is_empty();
        // The files are another version's, or of other tables.
        let changed =
            !new && (last.tags != tags || last.files.iter().any(|f| f.version != P::runtime_version()));
        // This many logs behind, a share would be every row anyway. A pass that
        // takes longer has rows added faster than it was thought.
        let behind = generation.saturating_sub(last.generation) >= policy.pass_logs;
        let overdue = !new && generation.saturating_sub(last.cursor.begun) > policy.pass_logs;
        let all = !repeat && (changed || behind || overdue);
        let mut since = last.since;
        let mut cursor = last.cursor.clone();
        if new || all {
            since = cursor.pass + u64::from(!new);
            cursor = Cursor {
                pass: since,
                begun: generation,
                table: tags.first().copied().unwrap_or(0),
                after: None,
            };
        }
        Ok(Some(Slicer {
            generation,
            last,
            policy,
            faults,
            all,
            since,
            cursor,
            wanted: None,
            total: 0,
            bound: None,
            seq: 0,
            ends: 0,
            parts: Vec::new(),
            pieces: Vec::new(),
            rows: 0,
            chunks: 0,
            done: repeat || tags.is_empty(),
            program: PhantomData,
        }))
    }

    /// Copies the next chunk from `state`, which holds the changes up to `seq`.
    /// True once the step has all it is to copy.
    pub fn step(&mut self, state: &P::State, seq: u64) -> bool {
        if self.done {
            return true;
        }
        let tags = P::State::TAGS;
        let wanted = *self.wanted.get_or_insert_with(|| {
            self.seq = seq;
            let rows: u64 = tags.iter().map(|&t| state.rows_in(t) as u64).sum();
            self.total = rows;
            if self.all {
                return u64::MAX;
            }
            // A share for each log closed since the last step, and as many more
            // as there are new rows, to keep a growing table's pass on time.
            let logs = self.generation - self.last.generation;
            let share = (u128::from(rows) * u128::from(logs))
                .div_ceil(u128::from(self.policy.pass_logs.max(1)));
            let grown = rows.saturating_sub(self.last.rows);
            let share = u64::try_from(share).unwrap_or(u64::MAX);
            share.saturating_add(grown).min(rows).max(1)
        });
        if self.faults.slice_last_seq {
            self.seq = seq;
        }
        let table = self.cursor.table;
        let bound = self.bound.get_or_insert_with(|| state.last_key(table));
        let max = (self.policy.chunk_rows.max(1) as u64).min(wanted) as usize;
        // The table, how many rows, how many bytes, and the rows.
        let mut part = Vec::with_capacity(self.parts.last().map_or(0, Vec::len));
        part.push(table);
        put_u64(&mut part, 0);
        put_u64(&mut part, 0);
        let body = part.len();
        let after = self.cursor.after.as_deref();
        let chunk = state
            .copy_rows(table, after, max, &mut part)
            .expect("the cursor is in a table, at one of its keys");
        let (rows, len) = (chunk.rows as u64, (part.len() - body) as u64);
        part[1..9].copy_from_slice(&rows.to_le_bytes());
        part[9..body].copy_from_slice(&len.to_le_bytes());
        self.parts.push(part);
        self.rows += rows;
        self.chunks += 1;

        // Rows added past the bound since are in the logs from this step on.
        let reached = |last: &Vec<u8>, bound: &Vec<u8>| {
            P::State::key_cmp(table, last, bound).is_none_or(|order| order.is_ge())
        };
        let end = chunk.end
            || match (&chunk.last, bound) {
                (Some(last), Some(bound)) => reached(last, bound),
                _ => true,
            };
        let pass = self.cursor.pass;
        let upto = chunk.last.clone().filter(|_| !end);
        match self.pieces.last_mut() {
            Some(piece) if piece.pass == pass && piece.table == table => piece.upto = upto,
            _ => self.pieces.push(Piece { pass, table, upto }),
        }
        if end {
            self.ends += 1;
            self.bound = None;
            match tags.iter().find(|&&t| t > table) {
                Some(&next) => self.cursor.table = next,
                None => {
                    self.cursor.pass += 1;
                    self.cursor.begun = self.generation;
                    self.cursor.table = tags[0];
                }
            }
            self.cursor.after = None;
        } else {
            self.cursor.after = chunk.last;
        }
        let left = wanted.saturating_sub(rows);
        self.wanted = Some(left);
        // A state with few rows, or none, is done once it has been gone round.
        let round = tags.len() + usize::from(!self.all);
        self.done = left == 0 || self.ends >= round;
        self.done
    }

    /// Streams the step's rows directly from an immutable `state` snapshot to
    /// `slice.tmp` -> `slice-{generation}` using a single B-tree cursor per
    /// table and running CRC32C (zero `self.parts` buffering, zero per-chunk
    /// root re-seeking). Returns `Some((len, crc))` if a slice file was written,
    /// or `None` for a refresh-only step.
    pub fn stream_snapshot<D: Dir>(
        &mut self,
        dir: &D,
        state: &P::State,
        seq: u64,
    ) -> Result<Option<(u64, u32)>, OpenError> {
        if self.done {
            return Ok(None);
        }
        let tags = P::State::TAGS;
        let mut wanted = *self.wanted.get_or_insert_with(|| {
            self.seq = seq;
            let rows: u64 = tags.iter().map(|&t| state.rows_in(t) as u64).sum();
            self.total = rows;
            if self.all {
                return u64::MAX;
            }
            let logs = self.generation - self.last.generation;
            let share = (u128::from(rows) * u128::from(logs))
                .div_ceil(u128::from(self.policy.pass_logs.max(1)));
            let grown = rows.saturating_sub(self.last.rows);
            let share = u64::try_from(share).unwrap_or(u64::MAX);
            share.saturating_add(grown).min(rows).max(1)
        });
        if self.faults.slice_last_seq {
            self.seq = seq;
        }
        let mut writer = StreamDisk::new(dir.create("slice.tmp")?, SEALED_HEADER);
        let mut row_buf: Vec<u8> = Vec::new();
        let chunk_rows = self.policy.chunk_rows.max(1);
        let round = tags.len() + usize::from(!self.all);

        while !self.done {
            let table = self.cursor.table;
            let mut emitted_any = false;
            let mut table_rows = 0u64;
            let mut chunks_added = 0u64;
            let (rows, last, end) = state
                .copy_rows_streaming(
                    table,
                    self.cursor.after.as_deref(),
                    wanted,
                    chunk_rows,
                    &mut row_buf,
                    &mut |in_chunk, bytes| {
                        let mut hdr = [0u8; 17];
                        hdr[0] = table;
                        hdr[1..9].copy_from_slice(&(in_chunk as u64).to_le_bytes());
                        hdr[9..17].copy_from_slice(&(bytes.len() as u64).to_le_bytes());
                        writer.write_body(&hdr)?;
                        writer.write_body(bytes)?;
                        emitted_any = true;
                        table_rows += in_chunk as u64;
                        chunks_added += 1;
                        Ok(())
                    },
                )?
                .expect("the cursor is in a table, at one of its keys");
            debug_assert_eq!(rows, table_rows);
            if !emitted_any {
                let mut hdr = [0u8; 17];
                hdr[0] = table;
                writer.write_body(&hdr)?;
                chunks_added += 1;
            }
            self.rows += rows;
            self.chunks += chunks_added;

            let pass = self.cursor.pass;
            let upto = last.clone().filter(|_| !end);
            match self.pieces.last_mut() {
                Some(piece) if piece.pass == pass && piece.table == table => piece.upto = upto,
                _ => self.pieces.push(Piece { pass, table, upto }),
            }
            if end {
                self.ends += 1;
                self.bound = None;
                match tags.iter().find(|&&t| t > table) {
                    Some(&next) => self.cursor.table = next,
                    None => {
                        self.cursor.pass += 1;
                        self.cursor.begun = self.generation;
                        self.cursor.table = tags[0];
                    }
                }
                self.cursor.after = None;
            } else {
                self.cursor.after = last;
            }
            wanted = wanted.saturating_sub(rows);
            self.wanted = Some(wanted);
            self.done = wanted == 0 || self.ends >= round;
        }

        let flush = !self.faults.snapshot_no_flush;
        let name = slice_name(self.generation);
        let (len, crc) = writer.finish_sealed(dir, STATE_MAGIC, "slice.tmp", &name, flush)?;
        Ok(Some((len, crc)))
    }

    /// Writes the rows copied, the ID files of the logs closed since the last
    /// step, and the manifest that lists them. `limits` must be those the
    /// database was opened with, and `times` from its writer.
    pub fn finish<D: Dir>(
        self,
        dir: &D,
        limits: &Limits,
        times: Times,
    ) -> Result<Built, OpenError> {
        self.finish_with_cache(dir, limits, times, None)
    }

    /// Like [`Self::finish`], reusing cached `ids-*` file timestamps across saves.
    pub fn finish_with_cache<D: Dir>(
        self,
        dir: &D,
        limits: &Limits,
        times: Times,
        id_cache: Option<&mut IdFileCache>,
    ) -> Result<Built, OpenError> {
        self.finish_inner(dir, None, limits, times, id_cache)
    }

    /// Finishes a step whose rows were already streamed by [`Self::stream_snapshot`].
    pub fn finish_streamed_with_cache<D: Dir>(
        self,
        dir: &D,
        streamed: Option<(u64, u32)>,
        limits: &Limits,
        times: Times,
        id_cache: Option<&mut IdFileCache>,
    ) -> Result<Built, OpenError> {
        self.finish_inner(dir, streamed, limits, times, id_cache)
    }

    fn finish_inner<D: Dir>(
        self,
        dir: &D,
        streamed: Option<(u64, u32)>,
        limits: &Limits,
        times: Times,
        id_cache: Option<&mut IdFileCache>,
    ) -> Result<Built, OpenError> {
        assert!(self.done, "the step has not copied all it is to");
        let faults = self.faults;
        let mut next = take_in::<P, D>(
            dir,
            &self.last,
            self.generation,
            limits,
            times,
            faults,
            id_cache,
        )?;
        let mut built = Built::default();
        if self.chunks == 0 {
            // Only what it says about request IDs is new.
            next.version = self.last.version;
            next.tags = self.last.tags.clone();
        } else {
            let (slice_len, crc) = match streamed {
                Some(already) => already,
                None => {
                    let flush = !faults.snapshot_no_flush;
                    let name = slice_name(self.generation);
                    let mut writer = StreamDisk::new(dir.create("slice.tmp")?, SEALED_HEADER);
                    // Stream each chunk directly to `slice.tmp` without double-buffering.
                    for part in self.parts {
                        writer.write_body(&part)?;
                    }
                    writer.finish_sealed(dir, STATE_MAGIC, "slice.tmp", &name, flush)?
                }
            };
            if self.all {
                next.files.clear();
            }
            next.rows = self.total;
            next.since = self.since;
            next.cursor = self.cursor;
            let cursor = &next.cursor;
            next.files.retain(|file| {
                let mut pieces = file.pieces.iter();
                !pieces.all(|p| p.covered::<P::State>(cursor))
            });
            if faults.drop_needed_slice && !next.files.is_empty() {
                next.files.remove(0);
            }
            next.files.push(StateFile {
                whole: false,
                generation: self.generation,
                version: P::runtime_version(),
                len: slice_len,
                crc,
                seq: self.seq,
                from_log: self.generation,
                pieces: self.pieces,
            });
            built.bytes = slice_len;
            built.rows = self.rows;
            built.chunks = self.chunks;
        }
        built.passes = next.cursor.pass;
        built.logs_behind = self.generation - next.logs_from();
        built.kept_from = next.kept_from;
        write_manifest(dir, &next, faults)?;
        Ok(built)
    }
}

/// Writes the whole of `state`, which must hold every change before the log
/// `generation`, a log with none in it, and a manifest listing only that: what
/// a clean close leaves, for the next open to load without replaying anything.
pub fn write_closed_whole<P: Program, D: Dir>(
    dir: &D,
    generation: u64,
    state: &P::State,
    seq: u64,
    limits: &Limits,
    times: Times,
    faults: Faults,
) -> Result<Built, OpenError> {
    write_closed_whole_with_cache::<P, D>(dir, generation, state, seq, limits, times, faults, None)
}

/// Like [`write_closed_whole`], reusing cached `ids-*` file timestamps.
#[allow(clippy::too_many_arguments)]
pub fn write_closed_whole_with_cache<P: Program, D: Dir>(
    dir: &D,
    generation: u64,
    state: &P::State,
    seq: u64,
    limits: &Limits,
    times: Times,
    faults: Faults,
    id_cache: Option<&mut IdFileCache>,
) -> Result<Built, OpenError> {
    let last = read_manifest(dir)?.unwrap_or_default();
    if last.generation > generation {
        return Err(OpenError::Corrupt(format!(
            "log {generation} is older than what is saved"
        )));
    }
    let mut next = take_in::<P, D>(dir, &last, generation, limits, times, faults, id_cache)?;
    if next.seq != seq {
        return Err(OpenError::Corrupt(format!(
            "the state is at change {seq}, but the logs end at {}",
            next.seq
        )));
    }
    let mut bytes = sealed(STATE_MAGIC);
    state.encode(&mut bytes);
    let crc = seal(&mut bytes);
    let flush = !faults.snapshot_no_flush;
    let name = whole_name(generation);
    write_file(dir, "whole.tmp", &name, &bytes, flush)?;
    // It counts as a pass of its own, which later ones copy again.
    let pass = last.cursor.pass + 1;
    let tags = P::State::TAGS;
    next.since = pass;
    next.rows = tags.iter().map(|&t| state.rows_in(t) as u64).sum();
    next.cursor = Cursor {
        pass: pass + 1,
        begun: generation,
        table: tags.first().copied().unwrap_or(0),
        after: None,
    };
    let pieces = tags.iter().map(|&table| Piece {
        pass,
        table,
        upto: None,
    });
    next.files = vec![StateFile {
        whole: true,
        generation,
        version: P::runtime_version(),
        len: bytes.len() as u64,
        crc,
        seq,
        from_log: generation,
        pieces: pieces.collect(),
    }];
    let rows = next.rows;
    write_manifest(dir, &next, faults)?;
    Ok(Built {
        bytes: bytes.len() as u64,
        rows,
        chunks: 1,
        passes: next.cursor.pass,
        logs_behind: 0,
        kept_from: next.kept_from,
    })
}

/// What the manifest says recovery starts from.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Saved {
    /// The logs before this one have their ID files.
    pub generation: u64,
    /// The log recovery replays from.
    pub logs_from: u64,
    /// Recovery makes every write after this change.
    pub cover_seq: u64,
    /// The names of the state files.
    pub files: Vec<String>,
}

/// What recovery would start from now.
pub fn saved<D: Dir>(dir: &D) -> Result<Saved, OpenError> {
    Ok(read_manifest(dir)?.map_or_else(Saved::default, |m| Saved {
        generation: m.generation,
        logs_from: m.logs_from(),
        cover_seq: m.cover_seq(),
        files: m.files.iter().map(StateFile::name).collect(),
    }))
}

/// An unsealed state file (`whole-*` or `slice-*`) for schema-driven export.
#[derive(Debug, Clone)]
pub struct RawStateFile {
    pub name: String,
    pub whole: bool,
    pub version: u32,
    pub body: Vec<u8>,
}

/// A database's raw state files and log frames for schema-driven inspection
/// and export without needing a compiled Rust [`Program`].
#[derive(Debug, Clone)]
pub struct RawDatabase {
    pub cover_seq: u64,
    pub logs_from: u64,
    pub state_files: Vec<RawStateFile>,
    pub logs: Vec<(u64, u64, Vec<log::RawFrame>)>,
}

/// Reads the manifest's state files and subsequent log frames without decoding
/// program-specific types.
pub fn read_raw_database<D: Dir>(dir: &D) -> Result<RawDatabase, OpenError> {
    let manifest = read_manifest(dir)?;
    let cover_seq = manifest.as_ref().map_or(0, Manifest::cover_seq);
    let logs_from = manifest.as_ref().map_or(0, Manifest::logs_from);
    let mut state_files = Vec::new();
    if let Some(m) = &manifest {
        let wholes = m.files.iter().filter(|f| f.whole);
        let slices = m.files.iter().filter(|f| !f.whole);
        for file in wholes.chain(slices) {
            let name = file.name();
            let mut f = dir.open(&name)?;
            let bytes = read_whole(&mut f)?;
            let (body, _) = unseal(&bytes, STATE_MAGIC)
                .filter(|&(_, crc)| crc == file.crc && bytes.len() as u64 == file.len)
                .ok_or_else(|| OpenError::Corrupt(format!("{name} is damaged")))?;
            state_files.push(RawStateFile {
                name,
                whole: file.whole,
                version: file.version,
                body: body.to_vec(),
            });
        }
    }
    let mut gens: Vec<u64> = dir
        .list()?
        .iter()
        .filter_map(|n| generation(n, "log-"))
        .filter(|&g| g >= logs_from)
        .collect();
    gens.sort_unstable();
    let mut logs = Vec::new();
    for g in gens {
        let file = dir.open(&log_name(g))?;
        let (first_seq, _ver, frames) = log::read_raw_frames(file)?;
        logs.push((g, first_seq, frames));
    }
    Ok(RawDatabase {
        cover_seq,
        logs_from,
        state_files,
        logs,
    })
}

/// Reads raw log frames containing changes strictly after `after_seq` without
/// touching snapshot (`slice-*` / `whole-*`) files, skipping older logs whose
/// successor already starts at or before `after_seq + 1`, and tolerating
/// concurrent `prune()` removals.
pub fn read_raw_logs_from<D: Dir>(dir: &D, after_seq: u64) -> Result<Vec<log::RawFrame>, OpenError> {
    let gone = |e: &io::Error| e.kind() == io::ErrorKind::NotFound;
    let want_seq = after_seq.saturating_add(1);
    'retry: for attempt in 0..4 {
        let mut gens: Vec<u64> = dir
            .list()?
            .iter()
            .filter_map(|n| generation(n, "log-"))
            .collect();
        gens.sort_unstable();
        if gens.is_empty() {
            return Ok(Vec::new());
        }
        let mut infos: Vec<(u64, u64)> = Vec::with_capacity(gens.len());
        for g in gens {
            let mut file = match dir.open(&log_name(g)) {
                Ok(f) => f,
                Err(e) if gone(&e) => continue,
                Err(e) => return Err(e.into()),
            };
            match log::header_info(&mut file) {
                Ok((first_seq, _ver)) => infos.push((g, first_seq)),
                Err(OpenError::Io(e)) if gone(&e) => continue,
                Err(e) => return Err(e),
            }
        }
        if infos.is_empty() {
            return Ok(Vec::new());
        }
        let Some(start_idx) = infos.iter().rposition(|&(_, first)| first <= want_seq) else {
            return Err(OpenError::Settings(format!(
                "logs before change {} have already been pruned (requested after {after_seq})",
                infos[0].1
            )));
        };
        let mut out = Vec::new();
        for &(g, _) in &infos[start_idx..] {
            let file = match dir.open(&log_name(g)) {
                Ok(f) => f,
                Err(e) if gone(&e) && attempt < 3 => continue 'retry,
                Err(e) => return Err(e.into()),
            };
            let (_first, _ver, frames) = match log::read_raw_frames(file) {
                Ok(r) => r,
                Err(OpenError::Io(e)) if gone(&e) && attempt < 3 => continue 'retry,
                Err(e) => return Err(e),
            };
            for frame in frames {
                if frame.count > 0
                    && frame.first_seq.saturating_add(u64::from(frame.count)) - 1 > after_seq
                {
                    out.push(frame);
                }
            }
        }
        return Ok(out);
    }
    Err(OpenError::Io(io::Error::new(
        io::ErrorKind::NotFound,
        "concurrent log pruning prevented stable log backfill",
    )))
}

/// Sorted log generations present in `dir` at or after the manifest's
/// `logs_from`.
pub fn log_generations<D: Dir>(dir: &D) -> Result<Vec<u64>, OpenError> {
    let manifest = read_manifest(dir)?;
    let from = manifest.as_ref().map_or(0, Manifest::logs_from);
    let mut gens: Vec<u64> = dir
        .list()?
        .iter()
        .filter_map(|n| generation(n, "log-"))
        .filter(|&g| g >= from)
        .collect();
    gens.sort_unstable();
    Ok(gens)
}

/// Filename of log `generation`.
pub fn log_file_name(generation: u64) -> String {
    log_name(generation)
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
/// log `up_to`, which must have been started: the state files the manifest
/// lists, the ID files it relies on, the logs it replays up to `up_to`, and log
/// `up_to` with nothing in it. Opened, the copy is the database as it was when
/// that log was started.
///
/// Only reads `dir`. Must not run beside [`Slicer::finish`],
/// [`write_closed_whole`] or [`prune`], which replace and remove what it copies;
/// [`Store::append`], [`Store::rotate`] and [`Slicer::step`] may run beside it.
///
/// Every file is flushed and its name synced before the next is written, the
/// empty log first and the manifest last. Cut short, the copy refuses to open,
/// or opens empty if not even the first file lasted. If recovery still replays
/// every log, a copy with all of them opens whole without the rest.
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
    let manifest = read_manifest(dir)?;
    let from = manifest.as_ref().map_or(0, Manifest::logs_from);
    let mut copied = Copied {
        generation: up_to,
        files: 0,
        bytes: 0,
    };

    // The log to go on with, as it was started. Every earlier file is needed to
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
    if dir.list()?.iter().any(|n| n == SCHEMA_FILE) {
        names.push(SCHEMA_FILE.into());
    }
    if let Some(m) = &manifest {
        names.extend((m.ids_from..m.generation).map(ids_name));
        names.extend(m.files.iter().map(StateFile::name));
        names.push(MANIFEST.into());
    }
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

/// Removes what the manifest makes unnecessary. Only call this once it is sure
/// to last: after [`Slicer::finish`] has succeeded, or [`Dir::sync`] has since
/// found it there. Before removing anything, tells `note` from when the
/// manifest keeps request IDs on record.
pub fn prune<D: Dir>(dir: &D, faults: Faults, note: &mut dyn FnMut(u64)) -> Result<(), OpenError> {
    prune_with_recycle(dir, None, faults, note)
}

/// Like [`prune`], optionally recycling one unneeded `log-*` file of size
/// `recycle_log_size` into `spare` (reusing its allocated extents) when `spare`
/// is missing.
pub fn prune_with_recycle<D: Dir>(
    dir: &D,
    recycle_log_size: Option<u64>,
    faults: Faults,
    note: &mut dyn FnMut(u64),
) -> Result<(), OpenError> {
    if remove_unneeded(dir, recycle_log_size.map(whole_blocks), faults, note)? {
        dir.sync()?;
    }
    Ok(())
}

/// [`prune`] without the sync. Says whether anything was removed or recycled.
fn remove_unneeded<D: Dir>(
    dir: &D,
    recycle_log_size: Option<u64>,
    faults: Faults,
    note: &mut dyn FnMut(u64),
) -> Result<bool, OpenError> {
    // Files are removed on the strength of what it says, and it is checked.
    let Some(manifest) = read_manifest(dir)? else {
        return Ok(false);
    };
    note(manifest.kept_from);
    let ids_from = if faults.drop_id_files {
        manifest.generation
    } else {
        manifest.ids_from
    };
    let from = manifest.logs_from();
    let listed: HashSet<String> = manifest.files.iter().map(StateFile::name).collect();
    let names = dir.list()?;
    let mut need_spare = if let Some(want_size) = recycle_log_size {
        match dir.open(SPARE) {
            Ok(mut f) => f.len()? != want_size,
            Err(e) if e.kind() == io::ErrorKind::NotFound => true,
            Err(e) => return Err(e.into()),
        }
    } else {
        false
    };
    let mut changed = false;
    for name in names {
        let state = generation(&name, "slice-").or_else(|| generation(&name, "whole-"));
        if state.is_some() {
            if !listed.contains(&name) {
                dir.remove(&name)?;
                changed = true;
            }
        } else if let Some(g) = generation(&name, "log-") {
            if g < from {
                if need_spare
                    && let Some(want_size) = recycle_log_size
                    && let Ok(mut f) = dir.open(&name)
                    && f.len().ok() == Some(want_size)
                {
                    drop(f);
                    // Recycle the pre-allocated log file into `spare.tmp`,
                    // zero in place (O(1) via `FALLOC_FL_ZERO_RANGE` on Linux),
                    // flush, and rename to `spare`.
                    dir.rename(&name, "spare.tmp")?;
                    let mut recycled = dir.open("spare.tmp")?;
                    zero_file_in_place(&mut recycled, want_size, &[])?;
                    drop(recycled);
                    dir.rename("spare.tmp", SPARE)?;
                    need_spare = false;
                    changed = true;
                } else {
                    dir.remove(&name)?;
                    changed = true;
                }
            }
        } else if let Some(g) = generation(&name, "ids-")
            && g < ids_from
        {
            dir.remove(&name)?;
            changed = true;
        }
    }
    Ok(changed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_are_counted_as_they_come_and_go() {
        let id = |time: u64, n: u64| u128::from(time) << 80 | u128::from(n);
        let recorded = |n: u64| Recorded {
            command_hash: 0,
            seq: n,
            reply: n,
        };
        // A window of 320: each group covers 10.
        let mut one: Ids<u64> = Ids::new(Some(320));
        for n in [1, 2, 2] {
            one.insert(id(1000, n), recorded(n));
        }
        one.insert(id(1010, 3), recorded(3));
        assert_eq!(one.len(), 3);
        let mut many: Ids<u64> = Ids::new(Some(320));
        many.insert_many(3, |insert| {
            for (time, n) in [(1000, 1), (1000, 2), (1000, 2), (1010, 3)] {
                insert(id(time, n), recorded(n));
            }
        });
        assert_eq!(many.len(), one.len());
        one.forget_before(1010);
        assert_eq!(one.len(), 1);
        // Too old to be kept, so not counted.
        one.insert(id(1000, 4), recorded(4));
        assert_eq!(one.len(), 1);
    }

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
                assert_eq!(many.len(), many.iter().count());
                assert_eq!(one.len(), many.len());
            }
            let kept = one.iter().count() as u64;
            match window {
                None => assert_eq!(kept, KEYS),
                Some(_) => assert!(0 < kept && kept < KEYS, "{kept}"),
            }
        }
    }

    #[test]
    fn tiered_ids_compact_older_buckets_to_bloom_filters() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let id = |time_ms: u64, n: u64| u128::from(time_ms) << 80 | u128::from(n);
        let window_ms = 5 * 60 * 1000; // 5 minutes
        let mut ids: Ids<u64> = Ids::new(Some(window_ms));

        // Backing store simulating `ids-*` files on disk.
        let disk = Arc::new(std::sync::Mutex::new(HashMap::<u128, Recorded<u64>>::new()));
        let disk_reads = Arc::new(AtomicUsize::new(0));
        {
            let disk = disk.clone();
            let disk_reads = disk_reads.clone();
            ids.set_loader(Arc::new(move |req_id| {
                disk_reads.fetch_add(1, Ordering::Relaxed);
                Ok(disk.lock().unwrap().get(&req_id).cloned())
            }));
        }

        // Insert 100,000 IDs spread uniformly across 100 seconds (1,000 IDs/sec).
        const TOTAL: u64 = 100_000;
        let start_ms = 1_000_000u64;
        for n in 0..TOTAL {
            let t = start_ms + n; // 1 ms apart -> 100 seconds total
            let req = id(t, n);
            let rec = Recorded {
                command_hash: u128::from(n) * 7,
                seq: n + 1,
                reply: n,
            };
            disk.lock().unwrap().insert(req, rec.clone());
            ids.insert(req, rec);
        }
        let now_ms = start_ms + TOTAL;

        // Nothing demotes while durable_seq == 0 (unflushed safety invariant).
        ids.demote_hot(now_ms, 0, usize::MAX);
        assert_eq!(ids.cold_len(), 0);
        assert_eq!(ids.hot_len(), TOTAL as usize);

        // Once durable_seq covers everything, demote all buckets older than the hot window.
        ids.demote_hot(now_ms, TOTAL, usize::MAX);
        assert_eq!(ids.len(), TOTAL as usize);
        assert!(
            ids.hot_len() <= 8_000,
            "hot window should only keep newest few seconds, got {}",
            ids.hot_len()
        );
        assert!(
            ids.cold_len() >= 90_000,
            "older buckets should be cold Bloom filters, got {}",
            ids.cold_len()
        );

        let bytes_per_id = ids.bloom_bytes() as f64 / ids.cold_len() as f64;
        assert!(
            bytes_per_id <= 2.2,
            "expected ~2 bytes/ID in Bloom filters, got {bytes_per_id:.3}"
        );

        // 0% false negatives: sample 2,000 cold IDs and verify exact recovery from disk.
        for n in (0..80_000u64).step_by(40) {
            let req = id(start_ms + n, n);
            let got = ids.lookup(req).unwrap().expect("cold ID must be found");
            assert_eq!(got.seq, n + 1);
            assert_eq!(got.reply, n);
            assert_eq!(got.command_hash, u128::from(n) * 7);
        }

        // Measure false positive rate on 50,000 unseen IDs targeting cold buckets.
        disk_reads.store(0, Ordering::Relaxed);
        const PROBES: u64 = 50_000;
        for i in 0..PROBES {
            let t = start_ms + (i % 80_000);
            let unseen = id(t, 1_000_000 + i);
            assert!(ids.lookup(unseen).unwrap().is_none());
        }
        let fps = disk_reads.load(Ordering::Relaxed);
        let fpr = fps as f64 / PROBES as f64;
        assert!(
            fpr < 0.005,
            "expected <0.5% Bloom FPR on cold buckets, got {:.3}% ({fps}/{PROBES})",
            fpr * 100.0
        );

        // Late/backdated insert into an already-cold bucket stays hot in overlay until durable.
        let late_id = id(start_ms + 100, 9_999_999);
        let late_rec = Recorded {
            command_hash: 42,
            seq: TOTAL + 1,
            reply: 999,
        };
        ids.insert(late_id, late_rec.clone());
        assert_eq!(ids.len(), (TOTAL + 1) as usize);
        disk_reads.store(0, Ordering::Relaxed);
        // Served directly from overlay without touching disk!
        let got = ids.lookup(late_id).unwrap().expect("overlay hit");
        assert_eq!(got.reply, 999);
        assert_eq!(disk_reads.load(Ordering::Relaxed), 0);

        // Persist late_id and compact overlay into the cold Bloom filter.
        disk.lock().unwrap().insert(late_id, late_rec);
        ids.demote_hot(now_ms, TOTAL + 1, usize::MAX);
        assert_eq!(ids.len(), (TOTAL + 1) as usize);
        let got = ids.lookup(late_id).unwrap().expect("compacted cold hit");
        assert_eq!(got.reply, 999);
        assert!(disk_reads.load(Ordering::Relaxed) >= 1);

        // Forgetting past the window drops cold groups cleanly and updates len.
        ids.forget_before(now_ms);
        assert_eq!(ids.len(), 0);
        assert_eq!(ids.cold_len(), 0);
        assert_eq!(ids.bloom_bytes(), 0);
    }

    #[test]
    fn dimeids3_block_index_lookup_cache_and_corruption_detection() {
        use crate::app::{App, Reply};
        use crate::disk::FileDir;

        let path = std::env::temp_dir().join(format!(
            "dimedb-test-dimeids3-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        let dir = FileDir::open(&path).unwrap();
        let id_of = |t: u64, n: u64| (u128::from(t) << 80) | u128::from(n);
        let mut id_file = IdFile::new();
        const N: u64 = 3_000;
        // Insert out of order so sorting + multi-block splitting is exercised.
        let mut raw_reply = Vec::new();
        for i in (0..N).rev() {
            let t = 10_000 + (i / 10);
            let req = id_of(t, i * 2);
            raw_reply.clear();
            Reply::Balance(i).encode(&mut raw_reply);
            id_file.push_raw(req, u128::from(i) * 13, i + 1, &raw_reply);
        }
        write_id_file::<App, _>(&dir, 0, &mut id_file, Faults::default()).unwrap();

        let cache = RwLock::new(IdFileCache::default());
        // Verify exact hits across first, middle, block-boundary, and last IDs.
        for i in [0, 1, 50, 77, 511, 512, 1499, 2500, N - 2, N - 1] {
            let req = id_of(10_000 + (i / 10), i * 2);
            let got = find_recorded_with_cache::<App, _>(&dir, req, Faults::default(), Some(&cache))
                .unwrap()
                .expect("record must exist");
            assert_eq!(got.seq, i + 1);
            assert_eq!(got.command_hash, u128::from(i) * 13);
            assert_eq!(got.reply, Reply::Balance(i));
        }
        // Cache should now hold generation 0's exact range.
        assert_eq!(
            cache.read().unwrap().ranges.get(&0).copied(),
            Some((10_000, 10_000 + ((N - 1) / 10)))
        );

        // Verify misses: before range, after range, and odd gaps inside blocks.
        for miss in [
            id_of(9_999, 1),
            id_of(20_000, 1),
            id_of(10_000, 1),
            id_of(10_150, 3001),
        ] {
            assert!(
                find_recorded_with_cache::<App, _>(&dir, miss, Faults::default(), Some(&cache))
                    .unwrap()
                    .is_none()
            );
        }

        // Flip one byte inside the first data block: lookup in that block must report Corrupt.
        let id_path = path.join(ids_name(0));
        let mut bytes = std::fs::read(&id_path).unwrap();
        let orig = bytes.clone();
        bytes[IDS_HEADER + 10] ^= 0x01;
        std::fs::write(&id_path, &bytes).unwrap();
        let first_req = id_of(10_000, 0);
        assert!(matches!(
            find_recorded_with_cache::<App, _>(&dir, first_req, Faults::default(), Some(&cache)),
            Err(OpenError::Corrupt(_))
        ));

        // Restore and flip one byte inside the block index: lookup must report Corrupt.
        let mut bytes = orig;
        let head = parse_id_header(&bytes, 0, bytes.len() as u64).unwrap();
        let end = IDS_HEADER + head.body_len as usize;
        bytes[end - IDS_TRAILER - 4] ^= 0x80;
        std::fs::write(&id_path, &bytes).unwrap();
        assert!(matches!(
            find_recorded_with_cache::<App, _>(&dir, first_req, Faults::default(), Some(&cache)),
            Err(OpenError::Corrupt(_))
        ));
        let _ = std::fs::remove_dir_all(&path);
    }

    #[test]
    fn dimeids2_legacy_id_file_still_reads_and_searches() {
        use crate::app::{App, Reply};
        use crate::disk::FileDir;

        let path = std::env::temp_dir().join(format!(
            "dimedb-test-dimeids2-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        let dir = FileDir::open(&path).unwrap();
        let req = (12_345u128 << 80) | 99;
        let mut body = Vec::new();
        put_u128(&mut body, req);
        put_u128(&mut body, 0xABCD);
        put_u64(&mut body, 42);
        Reply::Balance(777).encode(&mut body);

        let mut out = Vec::new();
        put_u64(&mut out, LEGACY_IDS_MAGIC_V2);
        put_u64(&mut out, 0);
        put_u64(&mut out, 12_345);
        put_u64(&mut out, 12_345);
        put_u64(&mut out, 1);
        put_u64(&mut out, body.len() as u64);
        put_u64(&mut out, u64::from(App::runtime_version()));
        let head_crc = crc32c::crc32c(&out);
        put_u32(&mut out, head_crc);
        out.extend_from_slice(&body);
        let file_crc = crc32c::crc32c(&out);
        put_u32(&mut out, file_crc);
        out.resize(out.len().next_multiple_of(BLOCK), 0);
        std::fs::write(path.join(ids_name(0)), &out).unwrap();

        let mut read_count = 0;
        read_id_file_with::<App, _>(&dir, 0, |_| true, |id, rec| {
            let rec = rec.unwrap();
            assert_eq!(id, req);
            assert_eq!(rec.seq, 42);
            assert_eq!(rec.reply, Reply::Balance(777));
            read_count += 1;
        })
        .unwrap();
        assert_eq!(read_count, 1);

        let found = find_recorded::<App, _>(&dir, req, Faults::default())
            .unwrap()
            .expect("legacy dimeids2 lookup must succeed");
        assert_eq!(found.seq, 42);
        assert_eq!(found.reply, Reply::Balance(777));
        let _ = std::fs::remove_dir_all(&path);
    }

    #[test]
    fn stream_disk_matches_sealed_across_block_boundaries() {
        use crate::disk::FileDir;

        let path = std::env::temp_dir().join(format!(
            "dimedb-test-stream-disk-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        let dir = FileDir::open(&path).unwrap();

        // Exercise empty, sub-block, exact-block CRC split (4076, 4078, 4080),
        // and multi-block (> STREAM_BUF) payloads.
        for body_len in [0usize, 1, 17, 4075, 4076, 4077, 4078, 4080, 4081, 10_000, 300_000] {
            let body: Vec<u8> = (0..body_len).map(|i| (i * 31 + 7) as u8).collect();
            let mut expected = sealed(STATE_MAGIC);
            expected.extend_from_slice(&body);
            let expected_crc = seal(&mut expected);

            let mut stream = StreamDisk::new(dir.create("s.tmp").unwrap(), SEALED_HEADER);
            for chunk in body.chunks(777) {
                stream.write_body(chunk).unwrap();
            }
            let (len, crc) = stream
                .finish_sealed(&dir, STATE_MAGIC, "s.tmp", "s.out", true)
                .unwrap();
            assert_eq!(len, expected.len() as u64, "len mismatch at {body_len}");
            assert_eq!(crc, expected_crc, "crc mismatch at {body_len}");
            let actual = std::fs::read(path.join("s.out")).unwrap();
            assert_eq!(actual, expected, "bytes mismatch at {body_len}");
        }
        let _ = std::fs::remove_dir_all(&path);
    }
}

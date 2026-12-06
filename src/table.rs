//! The state as tables of rows.
//!
//! A program's state is a struct of [`Table`]s, which derives [`Tables`]:
//!
//! ```
//! use dimedb::{Encode, Decode, Row, Table, Tables};
//!
//! #[derive(Debug, Clone, Copy, PartialEq, Eq, Encode, Decode)]
//! pub struct Account {
//!     pub balance: u64,
//! }
//!
//! #[derive(Debug, Clone, Default, PartialEq, Eq, Tables)]
//! #[dimedb(writes = Write)]
//! pub struct State {
//!     #[dimedb(table = 1)]
//!     pub accounts: Table<u64, Account>,
//! }
//!
//! // The derive makes `Write`, with a variant for each table.
//! let mut state = State::default();
//! state.apply(&Write::Accounts(Row::Put(7, Account { balance: 30 })));
//! assert_eq!(state.accounts[&7].balance, 30);
//! ```
//!
//! A program's `check` says what to change as writes: a whole row put in place
//! of whatever was there, or a row deleted. The database applies them itself.
//! Since each write replaces its row, the database can copy the rows a few at a
//! time while writes go on, and put the copy right by making the writes since
//! it began.
//!
//! The state is stored as its tables, each with its tag, and a write as its
//! table's tag and the row. Adding a table changes nothing that is stored:
//! older files hold none of its rows. Removing one, or changing its tag, key or
//! rows, does: raise [`crate::Program::VERSION`].

use std::cmp::Ordering;
use std::fmt::{self, Debug};
use std::io;
use std::marker::PhantomData;
use std::ops;

use crate::btree::{BulkBuilder, CowBTreeMap, CowBTreeSet};
use crate::wire::{self, Decode, Encode, Reader};

/// A write to one row: the whole new row, or its removal. Either replaces
/// whatever was there.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Row<K, V> {
    Put(K, V),
    Delete(K),
}

impl<K, V> Row<K, V> {
    /// The key of the row written.
    pub fn key(&self) -> &K {
        match self {
            Row::Put(key, _) | Row::Delete(key) => key,
        }
    }
}

impl<K: Encode, V: Encode> Encode for Row<K, V> {
    const LAYOUT_HASH: u64 = wire::layout_hash_u64(
        wire::layout_hash_u64(wire::layout_hash_init("Row"), K::LAYOUT_HASH),
        V::LAYOUT_HASH,
    );

    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Row::Put(key, value) => {
                out.push(1);
                key.encode(out);
                value.encode(out);
            }
            Row::Delete(key) => {
                out.push(2);
                key.encode(out);
            }
        }
    }
}

impl<K: Decode, V: Decode> Decode for Row<K, V> {
    fn decode(input: &mut Reader<'_>) -> Option<Self> {
        match input.u8()? {
            1 => Some(Row::Put(K::decode(input)?, V::decode(input)?)),
            2 => Some(Row::Delete(K::decode(input)?)),
            _ => None,
        }
    }
}

/// A second way into a table: its rows by a key of their own, such as seats by
/// buyer. Kept up to date with the rows, and rebuilt from them when the state
/// is read back: it is never stored.
pub trait IndexBy<V> {
    type Key: Ord + Clone + Debug + Send + Sync + Encode + Decode + 'static;

    /// False for [`NoIndex`] so tables without secondary indexes skip cloning
    /// overwritten values on Copy-on-Write updates and skip index bookkeeping.
    const HAS_INDEX: bool = true;

    /// The key a row is found under, if any.
    fn key(row: &V) -> Option<Self::Key>;
}

/// No second way in.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoIndex;

impl<V> IndexBy<V> for NoIndex {
    type Key = ();

    const HAS_INDEX: bool = false;

    fn key(_: &V) -> Option<()> {
        None
    }
}

/// Rows of `V` by key `K`, in key order, and found by `I` too.
///
/// Backed by an `Arc`-node Copy-on-Write B+-tree: cloning a table is O(1) and
/// shares all untouched nodes in RAM until a path is mutated. Secondary indexes
/// are stored as a flat composite `CowBTreeSet<(I::Key, K)>` rather than a
/// nested tree of sets.
pub struct Table<K, V, I: IndexBy<V> = NoIndex> {
    rows: CowBTreeMap<K, V>,
    index: CowBTreeSet<(I::Key, K)>,
    by: PhantomData<fn() -> I>,
}

impl<K: Ord + Clone, V, I: IndexBy<V>> Table<K, V, I> {
    pub fn new() -> Self {
        Table {
            rows: CowBTreeMap::new(),
            index: CowBTreeSet::new(),
            by: PhantomData,
        }
    }

    pub fn get(&self, key: &K) -> Option<&V> {
        self.rows.get(key)
    }

    pub fn contains_key(&self, key: &K) -> bool {
        self.rows.contains_key(key)
    }

    pub fn len(&self) -> usize {
        self.rows.len()
    }

    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// Forks a Copy-on-Write branch overlay over this table (and its secondary
    /// index) in O(1) time without affecting the primary writer.
    pub fn fork_overlay(&self) -> Self {
        Table {
            rows: self.rows.fork_overlay(),
            index: self.index.fork_overlay(),
            by: PhantomData,
        }
    }

    /// Iterates every `(key, Some(val) | None)` entry mutated in this table's
    /// branch overlay (`None` if this table is not an overlay).
    pub fn overlay_iter(&self) -> Option<crate::btree::RawIter<'_, K, Option<V>>> {
        self.rows.overlay_iter()
    }

    /// Number of distinct keys touched in this table's branch overlay.
    pub fn overlay_len(&self) -> usize {
        self.rows.overlay_len()
    }

    #[cfg(test)]
    pub(crate) fn row_node_ptrs(&self) -> std::collections::HashSet<usize> {
        self.rows.node_ptrs()
    }

    /// The rows, in key order.
    pub fn iter(&self) -> impl Iterator<Item = (&K, &V)> {
        self.rows.iter()
    }

    pub fn keys(&self) -> impl Iterator<Item = &K> {
        self.rows.keys()
    }

    pub fn values(&self) -> impl Iterator<Item = &V> {
        self.rows.values()
    }

    /// The rows the index files under `key`, in key order.
    pub fn find<'a>(&'a self, key: &'a I::Key) -> impl Iterator<Item = (&'a K, &'a V)> {
        self.index
            .range_by(move |(ik, _)| ik.cmp(key))
            .take_while(move |(ik, _)| ik == key)
            .map(|(_, k)| (k, self.rows.get(k).expect("indexed row missing")))
    }

    /// Puts a row in place of any with its key. A running database changes
    /// its state only by writes: this is for building one, as an upgrade does.
    pub fn put(&mut self, key: K, value: V)
    where
        V: Clone,
    {
        if !I::HAS_INDEX {
            self.rows.insert_discard(key, value);
            return;
        }
        let new_filed = I::key(&value);
        let old = self.rows.insert(key.clone(), value);
        let old_filed = old.as_ref().and_then(I::key);
        if old_filed == new_filed {
            return;
        }
        if let Some(old_ik) = old_filed {
            self.index.remove(&(old_ik, key.clone()));
        }
        if let Some(new_ik) = new_filed {
            self.index.insert((new_ik, key));
        }
    }

    /// Removes the row with this key, if there is one. As for [`Table::put`].
    pub fn delete(&mut self, key: &K)
    where
        V: Clone,
    {
        if !I::HAS_INDEX {
            self.rows.remove_discard(key);
            return;
        }
        if let Some(old) = self.rows.remove(key)
            && let Some(old_ik) = I::key(&old)
        {
            self.index.remove(&(old_ik, key.clone()));
        }
    }

    /// Makes a write.
    pub fn apply(&mut self, row: &Row<K, V>)
    where
        V: Clone,
    {
        match row {
            Row::Put(key, value) => self.put(key.clone(), value.clone()),
            Row::Delete(key) => self.delete(key),
        }
    }
}

impl<K: Ord + Clone, V, I: IndexBy<V>> Default for Table<K, V, I> {
    fn default() -> Self {
        Table::new()
    }
}

impl<K, V, I: IndexBy<V>> Clone for Table<K, V, I> {
    fn clone(&self) -> Self {
        Table {
            rows: self.rows.clone(),
            index: self.index.clone(),
            by: PhantomData,
        }
    }
}

impl<K, V, I> Table<K, V, I>
where
    K: Ord + Clone + Decode,
    V: Clone + Decode,
    I: IndexBy<V>,
{
    fn load_rows_inner<const UPDATE_INDEX: bool>(
        &mut self,
        count: u64,
        input: &mut Reader<'_>,
    ) -> Option<()> {
        if count == 0 {
            return Some(());
        }
        let first_key = K::decode(input)?;
        let first_val = V::decode(input)?;
        let strictly_greater = self
            .rows
            .last_key_value()
            .is_none_or(|(last, _)| *last < first_key);
        if strictly_greater {
            let mut builder = BulkBuilder::new();
            if UPDATE_INDEX
                && I::HAS_INDEX
                && let Some(filed) = I::key(&first_val)
            {
                self.index.insert((filed, first_key.clone()));
            }
            builder.push(first_key, first_val);
            for _ in 1..count {
                let key = K::decode(input)?;
                if builder.last_key().is_some_and(|last| *last >= key) {
                    return None;
                }
                let value = V::decode(input)?;
                if UPDATE_INDEX
                    && I::HAS_INDEX
                    && let Some(filed) = I::key(&value)
                {
                    self.index.insert((filed, key.clone()));
                }
                builder.push(key, value);
            }
            self.rows.append_greater(builder.finish());
            return Some(());
        }

        // Overlapping key range (e.g. wrap-around pass during crash recovery).
        let mut last = first_key.clone();
        if UPDATE_INDEX {
            self.put(first_key, first_val);
            for _ in 1..count {
                let key = K::decode(input)?;
                if last >= key {
                    return None;
                }
                let value = V::decode(input)?;
                last = key.clone();
                self.put(key, value);
            }
        } else {
            self.rows.insert_discard(first_key, first_val);
            for _ in 1..count {
                let key = K::decode(input)?;
                if last >= key {
                    return None;
                }
                let value = V::decode(input)?;
                last = key.clone();
                self.rows.insert_discard(key, value);
            }
        }
        Some(())
    }
}

/// The rows: the index follows from them.
impl<K: Debug + Ord, V: Debug, I: IndexBy<V>> Debug for Table<K, V, I> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map().entries(self.rows.iter()).finish()
    }
}

impl<K: PartialEq + Ord, V: PartialEq, I: IndexBy<V>> PartialEq for Table<K, V, I> {
    fn eq(&self, other: &Self) -> bool {
        self.rows == other.rows
    }
}

impl<K: Eq + Ord, V: Eq, I: IndexBy<V>> Eq for Table<K, V, I> {}

/// `table[&key]`, which panics if there is no such row.
impl<K: Ord + Clone, V, I: IndexBy<V>> ops::Index<&K> for Table<K, V, I> {
    type Output = V;

    fn index(&self, key: &K) -> &V {
        self.rows.get(key).expect("no row with this key")
    }
}

/// A count, then the keys and rows in key order.
impl<K: Encode + Ord, V: Encode, I: IndexBy<V>> Encode for Table<K, V, I> {
    // The secondary index is rebuilt on open and never stored, so it is excluded.
    const LAYOUT_HASH: u64 = wire::layout_hash_u64(
        wire::layout_hash_u64(wire::layout_hash_init("Table"), K::LAYOUT_HASH),
        V::LAYOUT_HASH,
    );

    fn encode(&self, out: &mut Vec<u8>) {
        (self.rows.len() as u64).encode(out);
        for (key, value) in self.rows.iter() {
            key.encode(out);
            value.encode(out);
        }
    }
}

/// Refuses keys out of order, or twice: encoding writes neither. Rebuilds the
/// index. Uses a streaming bottom-up `BulkBuilder` (O(height) buffer memory).
impl<K: Decode + Ord + Clone, V: Decode, I: IndexBy<V>> Decode for Table<K, V, I> {
    fn decode(input: &mut Reader<'_>) -> Option<Self> {
        let count = wire::count_unique::<K, V>(input)?;
        let mut builder = BulkBuilder::new();
        for _ in 0..count {
            let key = K::decode(input)?;
            if builder.last_key().is_some_and(|last| *last >= key) {
                return None;
            }
            builder.push(key, V::decode(input)?);
        }
        let rows = builder.finish();
        let index = if I::HAS_INDEX {
            let mut index_entries: Vec<(I::Key, K)> = Vec::new();
            for (key, value) in rows.iter() {
                if let Some(filed) = I::key(value) {
                    index_entries.push((filed, key.clone()));
                }
            }
            index_entries.sort();
            CowBTreeSet::from_sorted_vec(index_entries)
        } else {
            CowBTreeSet::new()
        };
        Some(Table {
            rows,
            index,
            by: PhantomData,
        })
    }
}

/// Result of a single-cursor streaming table copy: `(rows_copied, last_encoded_key, reached_end)`.
pub type StreamedRows = (u64, Option<Vec<u8>>, bool);

/// What `#[derive(Tables)]` needs of each table.
pub trait Rows {
    type Row: Clone + Debug + PartialEq + Eq + Send + Encode + Decode + 'static;

    fn apply(&mut self, row: &Self::Row);

    /// The order of the keys two rows are written under.
    fn order(a: &Self::Row, b: &Self::Row) -> Ordering;

    fn row_count(&self) -> usize;

    /// As [`Tables::row_delta`].
    fn row_delta(&self, row: &Self::Row) -> i64;

    /// As [`Tables::last_key`].
    fn last_key(&self) -> Option<Vec<u8>>;

    /// As [`Tables::copy_rows`].
    fn copy_rows(&self, after: Option<&[u8]>, max: usize, out: &mut Vec<u8>) -> Option<Chunk>;

    /// Streams up to `max_rows` rows starting after `after` in chunks of up to
    /// `chunk_rows` using a single B-tree cursor without re-seeking.
    /// Returns `(total_rows, last_encoded_key, reached_end)`.
    fn copy_rows_streaming(
        &self,
        after: Option<&[u8]>,
        max_rows: u64,
        chunk_rows: usize,
        buf: &mut Vec<u8>,
        emit: &mut dyn FnMut(usize, &[u8]) -> io::Result<()>,
    ) -> io::Result<Option<StreamedRows>>;

    /// As [`Tables::load_rows`].
    fn load_rows(&mut self, count: u64, input: &mut Reader<'_>) -> Option<()>;

    /// Like [`Rows::load_rows`], skipping secondary-index maintenance until
    /// [`Rows::finish_bulk_load`] is called.
    fn load_rows_bulk(&mut self, count: u64, input: &mut Reader<'_>) -> Option<()>;

    /// Rebuilds secondary indexes once after a sequence of [`Rows::load_rows_bulk`] calls.
    fn finish_bulk_load(&mut self);

    /// As [`Tables::key_cmp`].
    fn key_cmp(a: &[u8], b: &[u8]) -> Option<Ordering>;

    /// Looks up a row by its wire-encoded key, encoding the value into `out`.
    /// Returns `Some(true)` if found, `Some(false)` if absent, `None` if `key`
    /// could not be decoded.
    fn get_encoded(&self, key: &[u8], out: &mut Vec<u8>) -> Option<bool>;

    /// Looks up all rows matching a wire-encoded secondary index key, writing
    /// `[key_len: u32, key_bytes..., val_len: u32, val_bytes...]` for each row
    /// into `out`, and returning the number of matching rows.
    fn find_encoded(&self, index_key: &[u8], out: &mut Vec<u8>) -> Option<u32>;

    /// Decodes a wire-encoded `(key, value)` into a `Row::Put`.
    fn decode_put(key: &[u8], val: &[u8]) -> Option<Self::Row>;

    /// Decodes a wire-encoded `key` into a `Row::Delete`.
    fn decode_delete(key: &[u8]) -> Option<Self::Row>;

    /// Forks a Copy-on-Write branch overlay over this table in O(1) time.
    fn fork_overlay(&self) -> Self;

    /// Returns all row puts and deletes staged in this table's CoW overlay.
    fn overlay_writes(&self) -> Vec<Self::Row>;
}

/// A key on its own, encoded.
fn encoded(key: &impl Encode) -> Vec<u8> {
    let mut bytes = Vec::new();
    key.encode(&mut bytes);
    bytes
}

/// A key on its own, read back.
fn decode_key<K: Decode>(bytes: &[u8]) -> Option<K> {
    let mut input = Reader::new(bytes);
    let key = K::decode(&mut input)?;
    input.is_empty().then_some(key)
}

impl<K, V, I> Rows for Table<K, V, I>
where
    K: Ord + Clone + Debug + Send + Encode + Decode + 'static,
    V: Clone + Debug + Eq + Send + Encode + Decode + 'static,
    I: IndexBy<V>,
{
    type Row = Row<K, V>;

    fn apply(&mut self, row: &Row<K, V>) {
        Table::apply(self, row);
    }

    fn order(a: &Row<K, V>, b: &Row<K, V>) -> Ordering {
        a.key().cmp(b.key())
    }

    fn row_count(&self) -> usize {
        self.len()
    }

    fn row_delta(&self, row: &Row<K, V>) -> i64 {
        match row {
            Row::Put(key, _) => i64::from(!self.rows.contains_key(key)),
            Row::Delete(key) => -i64::from(self.rows.contains_key(key)),
        }
    }

    fn last_key(&self) -> Option<Vec<u8>> {
        self.rows.last_key_value().map(|(key, _)| encoded(key))
    }

    fn copy_rows(&self, after: Option<&[u8]>, max: usize, out: &mut Vec<u8>) -> Option<Chunk> {
        let after = match after {
            Some(bytes) => Some(decode_key::<K>(bytes)?),
            None => None,
        };
        let mut following = self.rows.range_after(after.as_ref());
        let (mut rows, mut last) = (0, None);
        for (key, value) in following.by_ref().take(max) {
            key.encode(out);
            value.encode(out);
            rows += 1;
            last = Some(key);
        }
        let last = last.map(encoded);
        let end = following.next().is_none();
        Some(Chunk { rows, last, end })
    }

    fn copy_rows_streaming(
        &self,
        after: Option<&[u8]>,
        max_rows: u64,
        chunk_rows: usize,
        buf: &mut Vec<u8>,
        emit: &mut dyn FnMut(usize, &[u8]) -> io::Result<()>,
    ) -> io::Result<Option<(u64, Option<Vec<u8>>, bool)>> {
        let after = match after {
            Some(bytes) => match decode_key::<K>(bytes) {
                Some(k) => Some(k),
                None => return Ok(None),
            },
            None => None,
        };
        let chunk_cap = chunk_rows.max(1);
        let mut following = self.rows.range_after(after.as_ref());
        let mut total = 0u64;
        let mut last: Option<&K> = None;
        while total < max_rows {
            let take_n = (chunk_cap as u64).min(max_rows - total) as usize;
            buf.clear();
            let mut in_chunk = 0usize;
            for (key, value) in following.by_ref().take(take_n) {
                key.encode(buf);
                value.encode(buf);
                in_chunk += 1;
                last = Some(key);
            }
            if in_chunk == 0 {
                break;
            }
            emit(in_chunk, buf)?;
            total += in_chunk as u64;
            if in_chunk < take_n {
                // Iterator exhausted.
                return Ok(Some((total, last.map(encoded), true)));
            }
        }
        let end = following.next().is_none();
        Ok(Some((total, last.map(encoded), end)))
    }

    fn load_rows(&mut self, count: u64, input: &mut Reader<'_>) -> Option<()> {
        self.load_rows_inner::<true>(count, input)
    }

    fn load_rows_bulk(&mut self, count: u64, input: &mut Reader<'_>) -> Option<()> {
        self.load_rows_inner::<false>(count, input)
    }

    fn finish_bulk_load(&mut self) {
        if I::HAS_INDEX {
            let mut index_entries: Vec<(I::Key, K)> = Vec::new();
            for (key, value) in self.rows.iter() {
                if let Some(filed) = I::key(value) {
                    index_entries.push((filed, key.clone()));
                }
            }
            index_entries.sort();
            self.index = CowBTreeSet::from_sorted_vec(index_entries);
        }
    }

    fn key_cmp(a: &[u8], b: &[u8]) -> Option<Ordering> {
        Some(decode_key::<K>(a)?.cmp(&decode_key::<K>(b)?))
    }

    fn get_encoded(&self, key: &[u8], out: &mut Vec<u8>) -> Option<bool> {
        let k = decode_key::<K>(key)?;
        match self.rows.get(&k) {
            Some(v) => {
                v.encode(out);
                Some(true)
            }
            None => Some(false),
        }
    }

    fn find_encoded(&self, index_key: &[u8], out: &mut Vec<u8>) -> Option<u32> {
        let ik = decode_key::<I::Key>(index_key)?;
        let mut count = 0u32;
        let mut kbuf = Vec::new();
        let mut vbuf = Vec::new();
        for (k, v) in self.find(&ik) {
            kbuf.clear();
            vbuf.clear();
            k.encode(&mut kbuf);
            v.encode(&mut vbuf);
            wire::put_u32(out, kbuf.len() as u32);
            out.extend_from_slice(&kbuf);
            wire::put_u32(out, vbuf.len() as u32);
            out.extend_from_slice(&vbuf);
            count += 1;
        }
        Some(count)
    }

    fn decode_put(key: &[u8], val: &[u8]) -> Option<Row<K, V>> {
        let k = decode_key::<K>(key)?;
        let mut r = Reader::new(val);
        let v = V::decode(&mut r)?;
        r.is_empty().then_some(Row::Put(k, v))
    }

    fn decode_delete(key: &[u8]) -> Option<Row<K, V>> {
        Some(Row::Delete(decode_key::<K>(key)?))
    }

    fn fork_overlay(&self) -> Self {
        Table::fork_overlay(self)
    }

    fn overlay_writes(&self) -> Vec<Row<K, V>> {
        let Some(iter) = self.rows.overlay_iter() else {
            return Vec::new();
        };
        iter.map(|(k, opt)| match opt {
            Some(v) => Row::Put(k.clone(), v.clone()),
            None => Row::Delete(k.clone()),
        })
        .collect()
    }
}

/// Some rows of one table, copied in key order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Chunk {
    /// How many.
    pub rows: usize,
    /// The key of the last of them, encoded.
    pub last: Option<Vec<u8>>,
    /// No row follows them.
    pub end: bool,
}

/// A state made of tables. Derive it: see the [module](self).
pub trait Tables: Default + Clone + Eq + Debug + Send + Sync + Encode + Decode + 'static {
    /// A write to one row of one table.
    type Write: Clone + Debug + Send + Encode + Decode + 'static;

    /// Makes a write. The writer, the readers and recovery all use this.
    fn apply(&mut self, write: &Self::Write);

    /// The order of the rows two writes replace: by table, then key. Equal
    /// only for writes to one row.
    fn order(a: &Self::Write, b: &Self::Write) -> Ordering;

    /// The tags of the tables, lowest first.
    const TAGS: &'static [u8];

    /// Per-table layout fingerprints `(tag, layout_hash)`, lowest tag first.
    /// Empty for hand-written implementations that opt out of layout checking.
    const TABLE_LAYOUTS: &'static [(u8, u64)] = &[];

    /// How many rows the table with this tag holds.
    fn rows_in(&self, table: u8) -> usize;

    /// The rows this write alone would add to the state: 1, 0, or -1 for a
    /// removal.
    fn row_delta(&self, write: &Self::Write) -> i64;

    /// The last key of a table, encoded. `None` if it has no rows, or there is
    /// no such table.
    fn last_key(&self, table: u8) -> Option<Vec<u8>>;

    /// Encodes up to `max` rows of a table, in key order, starting after the
    /// key `after`, or at the first. `None` if there is no such table, or
    /// `after` is not one of its keys.
    fn copy_rows(
        &self,
        table: u8,
        after: Option<&[u8]>,
        max: usize,
        out: &mut Vec<u8>,
    ) -> Option<Chunk>;

    /// Streams up to `max_rows` rows of `table` in chunks of up to `chunk_rows`
    /// using a single cursor when supported. Default implementation falls back
    /// to [`Tables::copy_rows`].
    fn copy_rows_streaming(
        &self,
        table: u8,
        after: Option<&[u8]>,
        max_rows: u64,
        chunk_rows: usize,
        buf: &mut Vec<u8>,
        emit: &mut dyn FnMut(usize, &[u8]) -> io::Result<()>,
    ) -> io::Result<Option<StreamedRows>> {
        let mut cur_after: Option<Vec<u8>> = after.map(|b| b.to_vec());
        let mut total = 0u64;
        let chunk_cap = chunk_rows.max(1);
        while total < max_rows {
            let take_n = (chunk_cap as u64).min(max_rows - total) as usize;
            buf.clear();
            let Some(chunk) = self.copy_rows(table, cur_after.as_deref(), take_n, buf) else {
                return Ok(None);
            };
            if chunk.rows > 0 {
                emit(chunk.rows, buf)?;
                total += chunk.rows as u64;
            }
            if let Some(last) = chunk.last {
                cur_after = Some(last);
            }
            if chunk.end {
                return Ok(Some((total, cur_after, true)));
            }
        }
        Ok(Some((total, cur_after, false)))
    }

    /// Puts `count` rows, as [`Tables::copy_rows`] encoded them, in place of any
    /// with their keys. `None` if the bytes do not hold them, in key order.
    fn load_rows(&mut self, table: u8, count: u64, input: &mut Reader<'_>) -> Option<()>;

    /// Like [`Tables::load_rows`], bulk-loading sorted runs and deferring
    /// secondary-index construction until [`Tables::finish_bulk_load`].
    fn load_rows_bulk(&mut self, table: u8, count: u64, input: &mut Reader<'_>) -> Option<()> {
        self.load_rows(table, count, input)
    }

    /// Rebuilds deferred secondary indexes after [`Tables::load_rows_bulk`].
    fn finish_bulk_load(&mut self) {}

    /// The order of two encoded keys of a table.
    fn key_cmp(table: u8, a: &[u8], b: &[u8]) -> Option<Ordering>;

    /// Looks up a row by table tag and wire-encoded key, encoding the value
    /// into `out`. Used by host-ABI rule runtimes such as WebAssembly.
    fn get_encoded(&self, _table: u8, _key: &[u8], _out: &mut Vec<u8>) -> Option<bool> {
        None
    }

    /// Looks up all rows matching a wire-encoded secondary index key, writing
    /// length-prefixed `(key, value)` pairs into `out` and returning the count.
    fn find_encoded(&self, _table: u8, _index_key: &[u8], _out: &mut Vec<u8>) -> Option<u32> {
        None
    }

    /// Decodes a wire-encoded `(key, value)` into a `Put` write for `table`.
    fn decode_put(_table: u8, _key: &[u8], _val: &[u8]) -> Option<Self::Write> {
        None
    }

    /// Decodes a wire-encoded `key` into a `Delete` write for `table`.
    fn decode_delete(_table: u8, _key: &[u8]) -> Option<Self::Write> {
        None
    }

    /// Forks a Copy-on-Write branch overlay over every table in this state in O(1) time.
    fn fork_overlay(&self) -> Self {
        self.clone()
    }

    /// Returns every write (`Put` / `Delete`) staged in this state's CoW branch overlay.
    fn overlay_writes(&self) -> Vec<Self::Write> {
        Vec::new()
    }
}

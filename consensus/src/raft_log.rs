//! Durable, CRC32C-checked, truncatable Raft log and atomic HardState storage
//! built on `dimedb::disk::Dir` (works identically on real files and simulated
//! crash/fault-injection disks).

use std::io;

use dimedb::ShipBatch;
use dimedb::disk::{Dir, Disk};
use dimedb::wire::{Reader, put_u32, put_u64};

/// Unique identifier for a node in a consensus cluster (1..=u64::MAX).
pub type NodeId = u64;

const HARD_STATE_MAGIC: [u8; 8] = *b"dmhs0001";
const RAFT_LOG_MAGIC: u32 = u32::from_le_bytes(*b"dmrl");
const HARD_STATE_FILE: &str = "raft_hard_state";
const HARD_STATE_TMP: &str = "raft_hard_state.tmp";
const RAFT_LOG_FILE: &str = "raft_log";
const RAFT_LOG_TMP: &str = "raft_log.tmp";

/// Payload carried by a single Raft log entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RaftPayload {
    /// Leader no-op barrier appended upon election (Raft §5.4.2).
    Noop,
    /// A committed dimeDB WAL batch (including `count == 0` `refused_ms` clock
    /// barriers that preserve `KeyExpired` / `Lookup::Never` monotonicity).
    Batch(ShipBatch),
    /// Cluster-wide atomic WebAssembly rule hot-swap bytecode.
    RuleSwap(Vec<u8>),
}

impl RaftPayload {
    pub fn encode(&self, out: &mut Vec<u8>) {
        match self {
            RaftPayload::Noop => out.push(0),
            RaftPayload::Batch(b) => {
                out.push(1);
                put_u64(out, b.first_seq);
                put_u32(out, b.count);
                put_u64(out, b.time_ms);
                put_u32(out, b.payload.len() as u32);
                out.extend_from_slice(&b.payload);
            }
            RaftPayload::RuleSwap(bytes) => {
                out.push(2);
                put_u32(out, bytes.len() as u32);
                out.extend_from_slice(bytes);
            }
        }
    }

    pub fn decode(r: &mut Reader<'_>) -> Option<Self> {
        let tag = r.u8()?;
        match tag {
            0 => Some(RaftPayload::Noop),
            1 => {
                let first_seq = r.u64()?;
                let count = r.u32()?;
                let time_ms = r.u64()?;
                let len = r.u32()? as usize;
                let payload = r.take(len)?.to_vec();
                Some(RaftPayload::Batch(ShipBatch {
                    first_seq,
                    count,
                    time_ms,
                    payload,
                }))
            }
            2 => {
                let len = r.u32()? as usize;
                let bytes = r.take(len)?.to_vec();
                Some(RaftPayload::RuleSwap(bytes))
            }
            _ => None,
        }
    }

    pub fn approx_size(&self) -> usize {
        match self {
            RaftPayload::Noop => 1,
            RaftPayload::Batch(b) => 25 + b.payload.len(),
            RaftPayload::RuleSwap(bytes) => 5 + bytes.len(),
        }
    }
}

/// One entry in the Raft log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogEntry {
    pub index: u64,
    pub term: u64,
    pub payload: RaftPayload,
}

impl LogEntry {
    pub fn encode(&self, out: &mut Vec<u8>) {
        put_u64(out, self.index);
        put_u64(out, self.term);
        self.payload.encode(out);
    }

    pub fn decode(r: &mut Reader<'_>) -> Option<Self> {
        let index = r.u64()?;
        let term = r.u64()?;
        let payload = RaftPayload::decode(r)?;
        Some(LogEntry {
            index,
            term,
            payload,
        })
    }

    pub fn approx_size(&self) -> usize {
        16 + self.payload.approx_size()
    }
}

/// Persistent Raft hard state that must survive crashes before sending any
/// RPC response that depends on it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HardState {
    pub current_term: u64,
    pub voted_for: Option<NodeId>,
    pub snapshot_index: u64,
    pub snapshot_term: u64,
    pub snapshot_seq: u64,
}

impl HardState {
    fn encode(&self) -> Vec<u8> {
        let mut body = Vec::with_capacity(8 + 8 + 1 + 8 + 8 + 8 + 8 + 4);
        body.extend_from_slice(&HARD_STATE_MAGIC);
        put_u64(&mut body, self.current_term);
        match self.voted_for {
            Some(id) => {
                body.push(1);
                put_u64(&mut body, id);
            }
            None => {
                body.push(0);
                put_u64(&mut body, 0);
            }
        }
        put_u64(&mut body, self.snapshot_index);
        put_u64(&mut body, self.snapshot_term);
        put_u64(&mut body, self.snapshot_seq);
        let crc = crc32c::crc32c(&body);
        put_u32(&mut body, crc);
        body
    }

    fn decode(bytes: &[u8]) -> io::Result<Self> {
        if bytes.len() < 8 + 8 + 9 + 24 + 4 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "raft hard_state truncated",
            ));
        }
        let body_len = bytes.len() - 4;
        let expected_crc = u32::from_le_bytes(bytes[body_len..].try_into().unwrap());
        if crc32c::crc32c(&bytes[..body_len]) != expected_crc {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "raft hard_state checksum mismatch",
            ));
        }
        let mut r = Reader::new(&bytes[..body_len]);
        let magic = r
            .take(8)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing magic"))?;
        if magic != HARD_STATE_MAGIC {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid raft hard_state magic",
            ));
        }
        let current_term = r.u64().unwrap();
        let has_vote = r.u8().unwrap();
        let vote_id = r.u64().unwrap();
        let voted_for = if has_vote != 0 { Some(vote_id) } else { None };
        let snapshot_index = r.u64().unwrap();
        let snapshot_term = r.u64().unwrap();
        let snapshot_seq = r.u64().unwrap();
        Ok(HardState {
            current_term,
            voted_for,
            snapshot_index,
            snapshot_term,
            snapshot_seq,
        })
    }
}

/// Durable Raft log + hard state backed by a [`Dir`].
///
/// Entries are kept in memory from `snapshot_index + 1 ..= last_index` and
/// persisted to `raft_log` with per-frame CRC32C checksums. Truncations and
/// compactions rewrite atomically via `raft_log.tmp` + `fsync` + `rename` +
/// `dir.sync()`.
pub struct RaftStorage<D: Dir> {
    dir: D,
    hard_state: HardState,
    entries: Vec<LogEntry>,
    log_file: D::File,
    log_end: u64,
}

impl<D: Dir> RaftStorage<D> {
    /// Opens or initializes Raft storage inside `dir`.
    pub fn open(dir: D) -> io::Result<Self> {
        // Clean up any leftover temp files from a crash.
        let names = dir.list()?;
        for tmp in [HARD_STATE_TMP, RAFT_LOG_TMP] {
            if names.iter().any(|n| n == tmp) {
                dir.remove(tmp)?;
            }
        }
        dir.sync()?;

        let hard_state = if names.iter().any(|n| n == HARD_STATE_FILE) {
            let mut f = dir.open(HARD_STATE_FILE)?;
            let len = f.len()? as usize;
            let mut buf = vec![0u8; len];
            f.read_at(0, &mut buf)?;
            HardState::decode(&buf)?
        } else {
            HardState::default()
        };

        let (entries, log_file, log_end) = if names.iter().any(|n| n == RAFT_LOG_FILE) {
            let mut f = dir.open(RAFT_LOG_FILE)?;
            let len = f.len()? as usize;
            let mut buf = vec![0u8; len];
            if len > 0 {
                f.read_at(0, &mut buf)?;
            }
            let (entries, valid_end) = decode_log_frames(&buf, hard_state.snapshot_index);
            // If a crash left a torn trailing frame, truncate cleanly.
            if valid_end < len {
                let (new_f, new_end) = rewrite_log(&dir, &entries)?;
                (entries, new_f, new_end)
            } else {
                (entries, f, valid_end as u64)
            }
        } else {
            let mut f = dir.create(RAFT_LOG_FILE)?;
            f.flush()?;
            dir.sync()?;
            (Vec::new(), f, 0)
        };

        Ok(RaftStorage {
            dir,
            hard_state,
            entries,
            log_file,
            log_end,
        })
    }

    pub fn hard_state(&self) -> HardState {
        self.hard_state
    }

    pub fn save_hard_state(&mut self, hs: HardState) -> io::Result<()> {
        if hs == self.hard_state {
            return Ok(());
        }
        let bytes = hs.encode();
        let mut f = self.dir.create(HARD_STATE_TMP)?;
        f.write_at(0, &bytes)?;
        f.flush()?;
        drop(f);
        self.dir.rename(HARD_STATE_TMP, HARD_STATE_FILE)?;
        self.dir.sync()?;
        self.hard_state = hs;
        Ok(())
    }

    pub fn snapshot_index(&self) -> u64 {
        self.hard_state.snapshot_index
    }

    pub fn snapshot_term(&self) -> u64 {
        self.hard_state.snapshot_term
    }

    pub fn last_index(&self) -> u64 {
        self.entries
            .last()
            .map_or(self.hard_state.snapshot_index, |e| e.index)
    }

    pub fn last_term(&self) -> u64 {
        self.entries
            .last()
            .map_or(self.hard_state.snapshot_term, |e| e.term)
    }

    /// Returns the term of the entry at `index`, if known (either in the log
    /// or matching `snapshot_index`). Returns `None` if `index` was compacted
    /// away or is past `last_index`.
    pub fn term_at(&self, index: u64) -> Option<u64> {
        if index == 0 {
            return Some(0);
        }
        if index == self.hard_state.snapshot_index {
            return Some(self.hard_state.snapshot_term);
        }
        if index < self.hard_state.snapshot_index {
            return None;
        }
        let off = (index - self.hard_state.snapshot_index - 1) as usize;
        self.entries.get(off).map(|e| e.term)
    }

    pub fn entry_at(&self, index: u64) -> Option<&LogEntry> {
        if index <= self.hard_state.snapshot_index {
            return None;
        }
        let off = (index - self.hard_state.snapshot_index - 1) as usize;
        self.entries.get(off)
    }

    /// Returns entries starting at `from_index` up to `max_bytes`.
    pub fn slice_from(&self, from_index: u64, max_bytes: usize) -> Vec<LogEntry> {
        if from_index <= self.hard_state.snapshot_index || from_index > self.last_index() {
            return Vec::new();
        }
        let start = (from_index - self.hard_state.snapshot_index - 1) as usize;
        let mut out = Vec::new();
        let mut bytes = 0usize;
        for e in &self.entries[start..] {
            let sz = e.approx_size();
            if !out.is_empty() && bytes + sz > max_bytes {
                break;
            }
            bytes += sz;
            out.push(e.clone());
        }
        out
    }

    /// Appends contiguous entries (starting at `last_index() + 1`) durably.
    pub fn append(&mut self, new_entries: &[LogEntry]) -> io::Result<()> {
        if new_entries.is_empty() {
            return Ok(());
        }
        let mut expected = self.last_index() + 1;
        let mut buf = Vec::new();
        for e in new_entries {
            debug_assert_eq!(e.index, expected, "non-contiguous RaftLog append");
            encode_frame(e, &mut buf);
            expected += 1;
        }
        self.log_file.write_at(self.log_end, &buf)?;
        self.log_file.flush()?;
        self.log_end += buf.len() as u64;
        self.entries.extend_from_slice(new_entries);
        Ok(())
    }

    /// Truncates all entries at or after `from_index` (used on Raft log
    /// conflict) and appends `replacement` atomically.
    pub fn truncate_and_append(
        &mut self,
        from_index: u64,
        replacement: &[LogEntry],
    ) -> io::Result<()> {
        let keep = from_index.saturating_sub(self.hard_state.snapshot_index + 1) as usize;
        if keep < self.entries.len() {
            self.entries.truncate(keep);
            self.entries.extend_from_slice(replacement);
            let (f, end) = rewrite_log(&self.dir, &self.entries)?;
            self.log_file = f;
            self.log_end = end;
            Ok(())
        } else {
            self.append(replacement)
        }
    }

    /// Compacts all entries `<= snapshot_index` after they are durably
    /// persisted in `dimedb`'s `Store` / snapshot.
    pub fn compact_to(
        &mut self,
        snapshot_index: u64,
        snapshot_term: u64,
        snapshot_seq: u64,
    ) -> io::Result<()> {
        if snapshot_index <= self.hard_state.snapshot_index {
            return Ok(());
        }
        let drop_count = (snapshot_index - self.hard_state.snapshot_index) as usize;
        if drop_count >= self.entries.len() {
            self.entries.clear();
        } else {
            self.entries.drain(..drop_count);
        }
        let (f, end) = rewrite_log(&self.dir, &self.entries)?;
        self.log_file = f;
        self.log_end = end;
        let mut hs = self.hard_state;
        hs.snapshot_index = snapshot_index;
        hs.snapshot_term = snapshot_term;
        hs.snapshot_seq = snapshot_seq;
        self.save_hard_state(hs)
    }

    /// Resets the log to a freshly installed snapshot at
    /// `(snapshot_index, snapshot_term, snapshot_seq)`.
    pub fn reset_to_snapshot(
        &mut self,
        snapshot_index: u64,
        snapshot_term: u64,
        snapshot_seq: u64,
    ) -> io::Result<()> {
        self.entries.clear();
        let (f, end) = rewrite_log(&self.dir, &self.entries)?;
        self.log_file = f;
        self.log_end = end;
        let mut hs = self.hard_state;
        hs.snapshot_index = snapshot_index;
        hs.snapshot_term = snapshot_term;
        hs.snapshot_seq = snapshot_seq;
        self.save_hard_state(hs)
    }
}

fn encode_frame(entry: &LogEntry, out: &mut Vec<u8>) {
    let mut body = Vec::with_capacity(entry.approx_size());
    entry.encode(&mut body);
    let crc = crc32c::crc32c(&body);
    put_u32(out, RAFT_LOG_MAGIC);
    put_u32(out, body.len() as u32);
    put_u32(out, crc);
    out.extend_from_slice(&body);
}

fn decode_log_frames(buf: &[u8], snapshot_index: u64) -> (Vec<LogEntry>, usize) {
    let mut entries = Vec::new();
    let mut off = 0usize;
    let mut expected_index = snapshot_index + 1;
    while off + 12 <= buf.len() {
        let magic = u32::from_le_bytes(buf[off..off + 4].try_into().unwrap());
        let len = u32::from_le_bytes(buf[off + 4..off + 8].try_into().unwrap()) as usize;
        let crc = u32::from_le_bytes(buf[off + 8..off + 12].try_into().unwrap());
        if magic != RAFT_LOG_MAGIC || off + 12 + len > buf.len() {
            break;
        }
        let body = &buf[off + 12..off + 12 + len];
        if crc32c::crc32c(body) != crc {
            break;
        }
        let mut r = Reader::new(body);
        let Some(entry) = LogEntry::decode(&mut r) else {
            break;
        };
        if !r.is_empty() || entry.index != expected_index {
            break;
        }
        entries.push(entry);
        expected_index += 1;
        off += 12 + len;
    }
    (entries, off)
}

fn rewrite_log<D: Dir>(dir: &D, entries: &[LogEntry]) -> io::Result<(D::File, u64)> {
    let mut buf = Vec::new();
    for e in entries {
        encode_frame(e, &mut buf);
    }
    let mut tmp = dir.create(RAFT_LOG_TMP)?;
    if !buf.is_empty() {
        tmp.write_at(0, &buf)?;
    }
    tmp.flush()?;
    drop(tmp);
    dir.rename(RAFT_LOG_TMP, RAFT_LOG_FILE)?;
    dir.sync()?;
    let f = dir.open(RAFT_LOG_FILE)?;
    Ok((f, buf.len() as u64))
}

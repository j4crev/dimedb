//! One log file: a header block followed by one frame per batch.
//!
//! ```text
//! block 0:  magic, log id, generation, first seq, capacity, max batch,
//!           program version, crc
//! frame:    magic, log id, batch number, first seq, time, count, payload len,
//!           crc, entries..., zeros up to the next 4096-byte boundary
//! entry:    seq, now, request id, command hash, change count, changes, reply
//! ```
//!
//! Only one batch is ever being written: batch N+1 starts after batch N has
//! been flushed. So the only batch a crash can legitimately damage is the last.
//!
//! A frame records the newest time its batch was judged by, which may be later
//! than any entry's. A frame may hold no entries at all, only that time: a
//! refusal of a request ID as expired rests on it, and must not be undone by a
//! clock set back before a restart.
//!
//! Recovery cannot tell whether the last batch it reads is on disk or only in
//! the operating system's memory (after a killed process or a failed flush).
//! It appends a second copy and flushes before anyone sees the batch. It never
//! writes over an intact frame, because a power cut during that write could
//! destroy the only good copy. A later recovery skips the extra copy, or uses
//! it if the original turns out to be unreadable. Each open therefore uses
//! up one batch of space, and may grow the file past its capacity.
//!
//! It also writes zeros over everything past the last good batch, whatever that
//! space seems to hold. Left alone, an old frame could come into view when the
//! file grows over a partial block, or after a power cut if an earlier attempt
//! to clear it never reached the disk.
//!
//! All this applies to the newest log. Older ones are only read: what they hold
//! was on disk before the next was started.
//!
//! A log records the [`Program::VERSION`] that wrote it. Only that version
//! reads its entries or writes to it. A later one accepts it if it holds none,
//! and leaves it as it is.

use std::fmt;
use std::io;
use std::ops::ControlFlow;

use crate::core::Faults;
use crate::disk::Disk;
use crate::program::{Program, Write};
use crate::wire::{Decode, Encode, Reader, put_u32, put_u64, put_u128};

/// Frames start on this boundary, so appending never rewrites a block that
/// holds data already on disk.
pub const BLOCK: usize = 4096;
/// The largest frame the engine writes.
pub const MAX_BATCH: usize = 1 << 20;
/// magic, log id, batch number, first seq, time, count, payload len, crc
pub const FRAME_HEADER: usize = 4 + 8 + 8 + 8 + 8 + 4 + 4 + 4;

const LOG_MAGIC: u64 = u64::from_le_bytes(*b"dimedb02");
/// Before logs recorded the program's version.
const UNVERSIONED_LOG_MAGIC: u64 = u64::from_le_bytes(*b"dimedb01");
/// Before the rename to dimeDB.
const OLD_LOG_MAGIC: u64 = u64::from_le_bytes(*b"somedb02");
const FRAME_MAGIC: u32 = u32::from_le_bytes(*b"btch");
const CRC_AT: usize = FRAME_HEADER - 4;
/// What the header's checksum covers.
const HEADER_BYTES: usize = 7 * 8;

/// The space a frame with this much payload takes on disk.
pub fn frame_size(payload: usize) -> usize {
    (FRAME_HEADER + payload).next_multiple_of(BLOCK)
}

/// Block 0 of a new log.
pub fn header(
    log_id: u64,
    generation: u64,
    first_seq: u64,
    capacity: u64,
    max_batch: usize,
    version: u32,
) -> Vec<u8> {
    let mut out = Vec::with_capacity(BLOCK);
    put_u64(&mut out, LOG_MAGIC);
    put_u64(&mut out, log_id);
    put_u64(&mut out, generation);
    put_u64(&mut out, first_seq);
    put_u64(&mut out, capacity);
    put_u64(&mut out, max_batch as u64);
    put_u64(&mut out, u64::from(version));
    let crc = crc32c::crc32c(&out);
    put_u32(&mut out, crc);
    out.resize(BLOCK, 0);
    out
}

struct Header {
    id: u64,
    generation: u64,
    first_seq: u64,
    capacity: u64,
    max_batch: u64,
    version: u32,
}

fn read_header(disk: &mut impl Disk) -> Result<Header, OpenError> {
    if disk.len()? < BLOCK as u64 {
        return Err(OpenError::Corrupt(
            "a log is shorter than its header".into(),
        ));
    }
    let mut head = vec![0u8; BLOCK];
    disk.read_at(0, &mut head)?;
    let mut r = Reader::new(&head);
    let (Some(magic), Some(id), Some(generation), Some(first_seq)) =
        (r.u64(), r.u64(), r.u64(), r.u64())
    else {
        return Err(OpenError::Corrupt("unreadable header".into()));
    };
    let (Some(capacity), Some(max_batch), Some(version), Some(crc)) =
        (r.u64(), r.u64(), r.u64(), r.u32())
    else {
        return Err(OpenError::Corrupt("unreadable header".into()));
    };
    if magic == OLD_LOG_MAGIC {
        return Err(OpenError::Corrupt(
            "it was made by an earlier version, called somedb".into(),
        ));
    }
    if magic == UNVERSIONED_LOG_MAGIC {
        return Err(OpenError::Corrupt(
            "it was made by an earlier version of dimeDB".into(),
        ));
    }
    let bad = || OpenError::Corrupt("a log has a bad header".into());
    if magic != LOG_MAGIC || crc != crc32c::crc32c(&head[..HEADER_BYTES]) {
        return Err(bad());
    }
    let version = u32::try_from(version).map_err(|_| bad())?;
    Ok(Header {
        id,
        generation,
        first_seq,
        capacity,
        max_batch,
        version,
    })
}

/// The sequence number a log starts at.
pub fn first_seq(disk: &mut impl Disk) -> Result<u64, OpenError> {
    read_header(disk).map(|h| h.first_seq)
}

/// The version of the program that wrote a log.
pub fn version(disk: &mut impl Disk) -> Result<u32, OpenError> {
    read_header(disk).map(|h| h.version)
}

/// Both `(first_seq, version)` from a single header read.
pub fn header_info(disk: &mut impl Disk) -> Result<(u64, u32), OpenError> {
    read_header(disk).map(|h| (h.first_seq, h.version))
}

/// One intact batch frame read from a log, without decoding program-specific
/// types. Used by the change feed, log shipping, and schema-driven export.
#[derive(Debug, Clone)]
pub struct RawFrame {
    pub batch: u64,
    pub first_seq: u64,
    pub time_ms: u64,
    pub count: u32,
    pub payload: Vec<u8>,
}

const READ_CHUNK: usize = 256 * BLOCK;

/// Fast zero check over a block, using 64-bit word loads so LLVM vectorizes it.
fn is_zero_block(block: &[u8]) -> bool {
    let (chunks, rem) = block.as_chunks::<8>();
    chunks.iter().all(|c| u64::from_ne_bytes(*c) == 0) && rem.iter().all(|&b| b == 0)
}

struct FrameMeta {
    batch: u64,
    first_seq: u64,
    time_ms: u64,
    count: u32,
    payload_len: usize,
    size: usize,
}

/// Buffered sequential reader for scanning a log without per-frame syscalls or
/// heap allocations. Also tracks the highest offset containing any non-zero
/// byte past the last valid frame so repair only zeros dirty blocks.
struct LogReader<'a, D> {
    disk: &'a mut D,
    len: u64,
    id: u64,
    max_batch: usize,
    ignore_crc: bool,
    repair: bool,
    buf: Vec<u8>,
    buf_start: u64,
    buf_len: usize,
    dirty_until: u64,
}

impl<'a, D: Disk> LogReader<'a, D> {
    fn new(
        disk: &'a mut D,
        len: u64,
        id: u64,
        max_batch: usize,
        ignore_crc: bool,
        repair: bool,
    ) -> Self {
        LogReader {
            disk,
            len,
            id,
            max_batch,
            ignore_crc,
            repair,
            buf: Vec::new(),
            buf_start: 0,
            buf_len: 0,
            dirty_until: 0,
        }
    }

    /// Ensures `[at .. at + need]` is resident in `self.buf` and returns that slice.
    fn slice(&mut self, at: u64, need: usize) -> io::Result<&[u8]> {
        let end = at + need as u64;
        if at < self.buf_start || end > self.buf_start + self.buf_len as u64 {
            let want = (self.len - at).min(READ_CHUNK.max(need) as u64) as usize;
            if self.buf.len() < want {
                self.buf.resize(want, 0);
            }
            self.disk.read_at(at, &mut self.buf[..want])?;
            self.buf_start = at;
            self.buf_len = want;
        }
        let off = (at - self.buf_start) as usize;
        Ok(&self.buf[off..off + need])
    }

    /// Checks whether an intact frame of this log starts at `at`.
    fn frame_at(&mut self, at: u64) -> io::Result<Option<FrameMeta>> {
        if at + BLOCK as u64 > self.len {
            return Ok(None);
        }
        let head = self.slice(at, BLOCK)?;
        let mut r = Reader::new(head);
        let (
            Some(magic),
            Some(id),
            Some(batch),
            Some(first_seq),
            Some(time_ms),
            Some(count),
            Some(size_of),
            Some(crc),
        ) = (
            r.u32(),
            r.u64(),
            r.u64(),
            r.u64(),
            r.u64(),
            r.u32(),
            r.u32(),
            r.u32(),
        )
        else {
            return Ok(None);
        };
        let payload_len = size_of as usize;
        if magic != FRAME_MAGIC || id != self.id || payload_len > self.max_batch {
            return Ok(None);
        }
        let size = frame_size(payload_len);
        if size > self.max_batch || at + size as u64 > self.len {
            return Ok(None);
        }
        let bytes = self.slice(at, size)?;
        let actual = crc32c::crc32c_append(
            crc32c::crc32c(&bytes[..CRC_AT]),
            &bytes[FRAME_HEADER..FRAME_HEADER + payload_len],
        );
        if actual != crc && !self.ignore_crc {
            return Ok(None);
        }
        Ok(Some(FrameMeta {
            batch,
            first_seq,
            time_ms,
            count,
            payload_len,
            size,
        }))
    }

    /// Finds the next intact frame at or after `from`, recording any non-zero
    /// trailing blocks in `self.dirty_until`.
    fn next_frame(&mut self, from: u64) -> io::Result<Option<(u64, FrameMeta)>> {
        // Frames are normally back to back.
        if let Some(meta) = self.frame_at(from)? {
            return Ok(Some((from, meta)));
        }
        let mut at = from;
        let mut zero_bytes = 0usize;
        let max_zero_gap = self.max_batch.saturating_mul(4).max(BLOCK);
        while at + BLOCK as u64 <= self.len {
            let blocks = ((self.len - at) / BLOCK as u64).min((READ_CHUNK / BLOCK) as u64) as usize;
            let n = blocks * BLOCK;
            let _ = self.slice(at, n)?;
            let off_base = (at - self.buf_start) as usize;
            for i in 0..blocks {
                let start = off_base + i * BLOCK;
                if is_zero_block(&self.buf[start..start + BLOCK]) {
                    zero_bytes = zero_bytes.saturating_add(BLOCK);
                    if !self.repair && zero_bytes >= max_zero_gap {
                        return Ok(None);
                    }
                    continue;
                }
                zero_bytes = 0;
                let offset = at + (i * BLOCK) as u64;
                if let Some(meta) = self.frame_at(offset)? {
                    return Ok(Some((offset, meta)));
                }
                self.dirty_until = self.dirty_until.max(offset + BLOCK as u64);
                // Re-ensure chunk if `frame_at` refilled `self.buf` past `at + n`.
                if at < self.buf_start || at + n as u64 > self.buf_start + self.buf_len as u64 {
                    let _ = self.slice(at, n)?;
                }
            }
            at += n as u64;
        }
        // Any unaligned trailing bytes must be zero-padded to the next block on repair.
        if at < self.len {
            self.dirty_until = self.dirty_until.max(self.len.next_multiple_of(BLOCK as u64));
        }
        Ok(None)
    }

    /// Borrowed slice of the frame just returned by `next_frame` at `at`.
    fn frame_bytes(&self, at: u64, size: usize) -> &[u8] {
        let off = (at - self.buf_start) as usize;
        &self.buf[off..off + size]
    }
}

/// Reads all intact, non-duplicate frames from a log file in order without
/// modifying the file or requiring a Rust [`Program`] type.
pub fn read_raw_frames<D: Disk>(mut disk: D) -> Result<(u64, u32, Vec<RawFrame>), OpenError> {
    let head = read_header(&mut disk)?;
    let len = disk.len()?;
    if len < head.capacity {
        return Err(OpenError::Corrupt("a log shrank".into()));
    }
    let max_batch = head.max_batch.min(MAX_BATCH as u64) as usize;
    let mut reader = LogReader::new(&mut disk, len, head.id, max_batch, false, false);
    let mut frames = Vec::new();
    let mut next_seq = head.first_seq;
    let mut next_batch = 1u64;
    let mut end = BLOCK as u64;
    let mut last_stored: Vec<u8> = Vec::new();
    let mut has_last = false;
    while let Some((at, meta)) = reader.next_frame(end)? {
        let stored = &reader.frame_bytes(at, meta.size)[..FRAME_HEADER + meta.payload_len];
        let copy = has_last && last_stored.as_slice() == stored;
        if !copy {
            if meta.batch != next_batch || meta.first_seq != next_seq {
                return Err(OpenError::Corrupt(format!(
                    "batch {} cannot be read, but batch {} follows at byte {at}",
                    next_batch, meta.batch
                )));
            }
            let payload = stored[FRAME_HEADER..].to_vec();
            next_seq += u64::from(meta.count);
            next_batch += 1;
            frames.push(RawFrame {
                batch: meta.batch,
                first_seq: meta.first_seq,
                time_ms: meta.time_ms,
                count: meta.count,
                payload,
            });
        }
        last_stored.clear();
        last_stored.extend_from_slice(stored);
        has_last = true;
        end = at + meta.size as u64;
    }
    Ok((head.first_seq, head.version, frames))
}

/// One accepted change request, as stored.
#[derive(Debug, Clone)]
pub struct Entry<P: Program> {
    pub seq: u64,
    pub now_ms: u64,
    pub request_id: u128,
    pub command_hash: u128,
    pub changes: Vec<Write<P>>,
    pub reply: P::Reply,
}

pub fn encode_entry<P: Program>(entry: &Entry<P>, out: &mut Vec<u8>) {
    put_u64(out, entry.seq);
    put_u64(out, entry.now_ms);
    put_u128(out, entry.request_id);
    put_u128(out, entry.command_hash);
    put_u32(out, entry.changes.len() as u32);
    for change in &entry.changes {
        change.encode(out);
    }
    entry.reply.encode(out);
}

pub fn decode_entry<P: Program>(input: &mut Reader<'_>) -> Option<Entry<P>> {
    let seq = input.u64()?;
    let now_ms = input.u64()?;
    let request_id = input.u128()?;
    let command_hash = input.u128()?;
    let count = input.u32()?;
    let mut changes = Vec::new();
    for _ in 0..count {
        changes.push(Write::<P>::decode(input)?);
    }
    let reply = P::Reply::decode(input)?;
    Some(Entry {
        seq,
        now_ms,
        request_id,
        command_hash,
        changes,
        reply,
    })
}

#[derive(Debug)]
pub enum OpenError {
    Io(io::Error),
    /// The log is damaged in a way no crash explains. Nothing was changed.
    Corrupt(String),
    /// The database cannot be opened with the settings given.
    Settings(String),
    /// Made by another version of the program ([`Program::VERSION`]). Nothing
    /// was changed.
    Version(String),
    /// The wire layout of a table or reply changed without raising
    /// [`Program::VERSION`]. Nothing was changed.
    Schema(String),
}

impl fmt::Display for OpenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            OpenError::Io(e) => write!(f, "disk error: {e}"),
            OpenError::Corrupt(why) => write!(f, "the database is corrupt: {why}"),
            OpenError::Settings(why) | OpenError::Version(why) | OpenError::Schema(why) => {
                f.write_str(why)
            }
        }
    }
}

impl std::error::Error for OpenError {}

impl From<io::Error> for OpenError {
    fn from(e: io::Error) -> Self {
        OpenError::Io(e)
    }
}

/// An open log, positioned after its last good frame.
pub struct Log<D> {
    disk: D,
    id: u64,
    capacity: u64,
    max_batch: usize,
    /// Of the program that wrote it.
    version: u32,
    end: u64,
    next_batch: u64,
    /// The newest time in its frames.
    time_ms: u64,
    /// Set by the first failed write or flush, and never cleared.
    poisoned: bool,
    faults: Faults,
    /// Reusable frame buffer so `append` does not heap-allocate per flush.
    frame_buf: Vec<u8>,
}

impl<D: Disk> Log<D> {
    /// A log whose header has just been written and flushed.
    pub fn fresh(
        disk: D,
        id: u64,
        capacity: u64,
        max_batch: usize,
        version: u32,
        faults: Faults,
    ) -> Log<D> {
        Log {
            disk,
            id,
            capacity,
            max_batch,
            version,
            end: BLOCK as u64,
            next_batch: 1,
            time_ms: 0,
            poisoned: false,
            faults,
            frame_buf: Vec::new(),
        }
    }

    /// Scans a log without modifying it, stopping immediately when `each`
    /// returns [`ControlFlow::Break`].
    pub fn scan_until<P: Program, B>(
        mut disk: D,
        faults: Faults,
        generation: u64,
        mut each: impl FnMut(Entry<P>) -> ControlFlow<B>,
    ) -> Result<Option<B>, OpenError> {
        let head = read_header(&mut disk)?;
        if head.generation != generation {
            return Err(OpenError::Corrupt(format!(
                "log {generation} has generation {} in its header",
                head.generation
            )));
        }
        let prog_ver = P::runtime_version();
        if head.version > prog_ver {
            return Err(OpenError::Version(format!(
                "log {generation} was written by version {} of the program, later than this one, {}",
                head.version, prog_ver
            )));
        }
        if head.version < prog_ver {
            return Ok(None);
        }
        let len = disk.len()?;
        if len < head.capacity {
            return Err(OpenError::Corrupt("a log shrank".into()));
        }
        let max_batch = head.max_batch.min(MAX_BATCH as u64) as usize;
        let mut reader = LogReader::new(&mut disk, len, head.id, max_batch, faults.ignore_crc, false);
        let mut next_seq = head.first_seq;
        let mut next_batch = 1u64;
        let mut end = BLOCK as u64;
        let mut last_bytes: Vec<u8> = Vec::new();
        let mut last_payload_len: usize = 0;
        let mut has_last = false;
        while let Some((at, meta)) = reader.next_frame(end)? {
            let raw = reader.frame_bytes(at, meta.size);
            let stored = &raw[..FRAME_HEADER + meta.payload_len];
            let copy = has_last && last_bytes[..FRAME_HEADER + last_payload_len] == *stored;
            if !copy {
                if meta.batch != next_batch || meta.first_seq != next_seq {
                    return Err(OpenError::Corrupt(format!(
                        "batch {} cannot be read, but batch {} follows at byte {at}",
                        next_batch, meta.batch
                    )));
                }
                let payload = &stored[FRAME_HEADER..];
                let mut input = Reader::new(payload);
                for _ in 0..meta.count {
                    match decode_entry::<P>(&mut input) {
                        Some(entry) if entry.seq == next_seq => {
                            if let ControlFlow::Break(found) = each(entry) {
                                return Ok(Some(found));
                            }
                        }
                        _ => {
                            return Err(OpenError::Corrupt(format!(
                                "batch {} holds an unreadable entry",
                                meta.batch
                            )));
                        }
                    }
                    next_seq += 1;
                }
                if !input.is_empty() {
                    return Err(OpenError::Corrupt(format!(
                        "batch {} has bytes left over",
                        meta.batch
                    )));
                }
                next_batch += 1;
            }
            last_bytes.clear();
            last_bytes.extend_from_slice(stored);
            last_bytes.resize(meta.size, 0);
            last_payload_len = meta.payload_len;
            has_last = true;
            end = at + meta.size as u64;
        }
        Ok(None)
    }

    /// Reads a log that should be of `generation` and start at `first_seq`,
    /// handing every stored entry to `each` in order. Returns the log and the
    /// sequence number that comes next.
    ///
    /// With `repair`, which is for the newest log, the log is made ready for
    /// appending, and on success everything handed over is on stable storage.
    /// Without it nothing is written. Nor is anything written to an empty log
    /// of an earlier version, which is not to be appended to.
    pub fn open<P: Program>(
        mut disk: D,
        faults: Faults,
        generation: u64,
        first_seq: u64,
        repair: bool,
        mut each: impl FnMut(Entry<P>),
    ) -> Result<(Log<D>, u64), OpenError> {
        let head = read_header(&mut disk)?;
        if head.generation != generation || head.first_seq != first_seq {
            return Err(OpenError::Corrupt(format!(
                "log {generation} should start at change {first_seq}, but is log {} from change {}",
                head.generation, head.first_seq
            )));
        }
        let prog_ver = P::runtime_version();
        if head.version > prog_ver {
            return Err(OpenError::Version(format!(
                "log {generation} was written by version {} of the program, later than this one, {}",
                head.version,
                prog_ver
            )));
        }
        let len = disk.len()?;
        // Recovery copies may have grown the file.
        if len < head.capacity {
            return Err(OpenError::Corrupt("a log shrank".into()));
        }
        let max_batch = head.max_batch.min(MAX_BATCH as u64) as usize;
        let mut log = Log::fresh(
            disk,
            head.id,
            head.capacity,
            max_batch,
            head.version,
            faults,
        );

        let mut next_seq = first_seq;
        let mut last_bytes: Vec<u8> = Vec::new();
        let mut last_payload_len: usize = 0;
        let mut has_last = false;
        let dirty_until = {
            let mut reader = LogReader::new(
                &mut log.disk,
                len,
                log.id,
                log.max_batch,
                log.faults.ignore_crc,
                repair,
            );
            while let Some((at, meta)) = reader.next_frame(log.end)? {
                let raw = reader.frame_bytes(at, meta.size);
                let stored = &raw[..FRAME_HEADER + meta.payload_len];
                let copy = has_last
                    && last_bytes[..FRAME_HEADER + last_payload_len] == *stored;
                if !copy {
                    // Unreadable space may only be followed by the batch that was
                    // due, from a copy. Anything later means a flushed batch was
                    // damaged.
                    if meta.batch != log.next_batch || meta.first_seq != next_seq {
                        return Err(OpenError::Corrupt(format!(
                            "batch {} cannot be read, but batch {} follows at byte {at}",
                            log.next_batch, meta.batch
                        )));
                    }
                    // Another version's changes are never read. Its time is the
                    // same for every version.
                    if log.version != prog_ver && meta.count > 0 {
                        return Err(OpenError::Version(format!(
                            "log {generation} holds changes made by version {0} of the program: \
                             open it with version {0} and close it with `Engine::close` first",
                            log.version
                        )));
                    }
                    let payload = &stored[FRAME_HEADER..];
                    let mut input = Reader::new(payload);
                    for _ in 0..meta.count {
                        match decode_entry::<P>(&mut input) {
                            Some(entry) if entry.seq == next_seq => each(entry),
                            _ => {
                                return Err(OpenError::Corrupt(format!(
                                    "batch {} holds an unreadable entry",
                                    meta.batch
                                )));
                            }
                        }
                        next_seq += 1;
                    }
                    if !input.is_empty() {
                        return Err(OpenError::Corrupt(format!(
                            "batch {} has bytes left over",
                            meta.batch
                        )));
                    }
                    log.next_batch += 1;
                    log.time_ms = log.time_ms.max(meta.time_ms);
                }
                last_bytes.clear();
                last_bytes.extend_from_slice(stored);
                last_bytes.resize(meta.size, 0);
                last_payload_len = meta.payload_len;
                has_last = true;
                log.end = at + meta.size as u64;
            }
            reader.dirty_until
        };

        if !repair || log.version != prog_ver {
            return Ok((log, next_seq));
        }
        // The copy goes straight after the last good batch, and any non-zero
        // bytes past it are cleared. Clean trailing zeros are left untouched.
        let write_copy = has_last && !log.faults.skip_copy;
        let size = if write_copy { last_bytes.len() as u64 } else { 0 };
        let stop = len.next_multiple_of(BLOCK as u64);
        let zero_from = log.end + size;
        let zero_to = dirty_until.min(stop);
        if zero_from < zero_to {
            let zeros = vec![0u8; (zero_to - zero_from).min(READ_CHUNK as u64) as usize];
            let mut at = zero_from;
            while at < zero_to {
                let n = (zero_to - at).min(zeros.len() as u64) as usize;
                log.disk.write_at(at, &zeros[..n])?;
                at += n as u64;
            }
        }
        if write_copy {
            log.disk.write_at(log.end, &last_bytes)?;
            log.end += size;
        }
        if write_copy || zero_from < zero_to {
            log.disk.flush()?;
        }
        Ok((log, next_seq))
    }

    /// The version of the program that wrote it.
    pub fn version(&self) -> u32 {
        self.version
    }

    /// The newest time its frames record.
    pub fn time_ms(&self) -> u64 {
        self.time_ms
    }

    /// Bytes left for new frames.
    pub fn space_left(&self) -> u64 {
        self.capacity.saturating_sub(self.end) / BLOCK as u64 * BLOCK as u64
    }

    /// Whether a batch with this much payload can be appended.
    pub fn fits(&self, payload: usize) -> bool {
        let size = frame_size(payload);
        size <= self.max_batch && size as u64 <= self.space_left()
    }

    /// True once a write or flush has failed.
    pub fn is_poisoned(&self) -> bool {
        self.poisoned
    }

    /// Writes one batch in place, stamping the frame header into the first
    /// [`FRAME_HEADER`] bytes of `frame` and zero-padding to a [`BLOCK`]
    /// boundary. Avoids copying the payload into `self.frame_buf`.
    pub(crate) fn append_in_place(
        &mut self,
        first_seq: u64,
        count: u32,
        frame: &mut Vec<u8>,
        time_ms: u64,
    ) -> io::Result<()> {
        if self.poisoned {
            return Err(io::Error::other("an earlier write or flush failed"));
        }
        debug_assert!(frame.len() >= FRAME_HEADER);
        let payload_len = frame.len() - FRAME_HEADER;
        let size = frame_size(payload_len);
        if !self.fits(payload_len) {
            return Err(io::Error::other("the batch does not fit in the log"));
        }
        frame[0..4].copy_from_slice(&FRAME_MAGIC.to_le_bytes());
        frame[4..12].copy_from_slice(&self.id.to_le_bytes());
        frame[12..20].copy_from_slice(&self.next_batch.to_le_bytes());
        frame[20..28].copy_from_slice(&first_seq.to_le_bytes());
        frame[28..36].copy_from_slice(&time_ms.to_le_bytes());
        frame[36..40].copy_from_slice(&count.to_le_bytes());
        frame[40..44].copy_from_slice(&(payload_len as u32).to_le_bytes());
        let crc = crc32c::crc32c_append(
            crc32c::crc32c(&frame[..CRC_AT]),
            &frame[FRAME_HEADER..FRAME_HEADER + payload_len],
        );
        frame[CRC_AT..FRAME_HEADER].copy_from_slice(&crc.to_le_bytes());
        frame.resize(size, 0);

        let mut result = self.disk.write_at(self.end, frame);
        if result.is_ok() && !self.faults.skip_flush {
            result = self.disk.flush();
        }
        match result {
            Ok(()) => {
                self.end += size as u64;
                self.next_batch += 1;
                self.time_ms = self.time_ms.max(time_ms);
                Ok(())
            }
            Err(e) => {
                self.poisoned = true;
                Err(e)
            }
        }
    }

    /// Writes one batch, judged by times up to `time_ms`, and flushes it.
    pub fn append(
        &mut self,
        first_seq: u64,
        count: u32,
        payload: &[u8],
        time_ms: u64,
    ) -> io::Result<()> {
        if self.poisoned {
            return Err(io::Error::other("an earlier write or flush failed"));
        }
        let size = frame_size(payload.len());
        // The caller checks this; it guards the file's bounds.
        if !self.fits(payload.len()) {
            return Err(io::Error::other("the batch does not fit in the log"));
        }
        self.frame_buf.clear();
        self.frame_buf.reserve(size);
        put_u32(&mut self.frame_buf, FRAME_MAGIC);
        put_u64(&mut self.frame_buf, self.id);
        put_u64(&mut self.frame_buf, self.next_batch);
        put_u64(&mut self.frame_buf, first_seq);
        put_u64(&mut self.frame_buf, time_ms);
        put_u32(&mut self.frame_buf, count);
        put_u32(&mut self.frame_buf, payload.len() as u32);
        let crc = crc32c::crc32c_append(crc32c::crc32c(&self.frame_buf), payload);
        put_u32(&mut self.frame_buf, crc);
        self.frame_buf.extend_from_slice(payload);
        self.frame_buf.resize(size, 0);

        let mut result = self.disk.write_at(self.end, &self.frame_buf);
        if result.is_ok() && !self.faults.skip_flush {
            result = self.disk.flush();
        }
        match result {
            Ok(()) => {
                self.end += size as u64;
                self.next_batch += 1;
                self.time_ms = self.time_ms.max(time_ms);
                Ok(())
            }
            Err(e) => {
                self.poisoned = true;
                Err(e)
            }
        }
    }
}

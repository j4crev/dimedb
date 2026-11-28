//! Directory snapshot bundling for Raft `InstallSnapshot`.
//!
//! Packs a `dimedb` backup directory (manifest, slices, whole state, schema,
//! ID files, and logs—excluding `LOCK` and `raft/`) into a single CRC32C-checked
//! byte archive, and unpacks it atomically on a lagging follower.

use std::fs;
use std::io;
use std::path::Path;

use dimedb::wire::{Reader, put_u32, put_u64};

const SNAP_MAGIC: [u8; 8] = *b"dmsnp001";

/// Packs all regular database files in `dir` (excluding `LOCK` and `.tmp`) into
/// a single CRC32C-verified byte vector.
pub fn pack_dir(dir: &Path) -> io::Result<Vec<u8>> {
    let mut entries: Vec<(String, Vec<u8>)> = Vec::new();
    for item in fs::read_dir(dir)? {
        let item = item?;
        let ft = item.file_type()?;
        if !ft.is_file() {
            continue;
        }
        let name = item.file_name().to_string_lossy().into_owned();
        if name == "LOCK" || name.ends_with(".tmp") || name == "spare" {
            continue;
        }
        let bytes = fs::read(item.path())?;
        entries.push((name, bytes));
    }
    entries.sort_by(|a, b| a.0.cmp(&b.0));

    let mut out = Vec::new();
    out.extend_from_slice(&SNAP_MAGIC);
    put_u32(&mut out, entries.len() as u32);
    for (name, bytes) in &entries {
        let name_b = name.as_bytes();
        put_u32(&mut out, name_b.len() as u32);
        out.extend_from_slice(name_b);
        put_u64(&mut out, bytes.len() as u64);
        out.extend_from_slice(bytes);
    }
    let crc = crc32c::crc32c(&out);
    put_u32(&mut out, crc);
    Ok(out)
}

/// Validates and unpacks a snapshot archive into `target_dir`, replacing any
/// existing database files while preserving the `raft/` subdirectory and `LOCK`.
pub fn unpack_into_dir(data: &[u8], target_dir: &Path) -> io::Result<()> {
    if data.len() < 16 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "snapshot archive too short",
        ));
    }
    let body_len = data.len() - 4;
    let expected_crc = u32::from_le_bytes(data[body_len..].try_into().unwrap());
    if crc32c::crc32c(&data[..body_len]) != expected_crc {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "snapshot archive checksum mismatch",
        ));
    }
    let mut r = Reader::new(&data[..body_len]);
    let magic = r
        .take(8)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing snapshot magic"))?;
    if magic != SNAP_MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid snapshot magic",
        ));
    }
    let count = r
        .u32()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing file count"))?
        as usize;
    let mut files = Vec::with_capacity(count.min(4096));
    for _ in 0..count {
        let name_len = r
            .u32()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "truncated file name len"))?
            as usize;
        let name_b = r
            .take(name_len)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "truncated file name"))?;
        let name = std::str::from_utf8(name_b)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "non-utf8 filename"))?;
        if name.is_empty()
            || name.contains('/')
            || name.contains('\\')
            || name == "."
            || name == ".."
            || name == "LOCK"
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid snapshot filename `{name}`"),
            ));
        }
        let content_len = r
            .u64()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "truncated file len"))?
            as usize;
        let content = r
            .take(content_len)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "truncated file body"))?;
        files.push((name.to_string(), content));
    }
    if !r.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "trailing bytes in snapshot archive",
        ));
    }

    fs::create_dir_all(target_dir)?;
    // Remove old database files (preserve `raft/` subdirectory and `LOCK`).
    for item in fs::read_dir(target_dir)? {
        let item = item?;
        let ft = item.file_type()?;
        if !ft.is_file() {
            continue;
        }
        let name = item.file_name().to_string_lossy().into_owned();
        if name == "LOCK" {
            continue;
        }
        let _ = fs::remove_file(item.path());
    }
    // Write each unpacked file via temp + rename.
    for (name, content) in files {
        let tmp = target_dir.join(format!("{name}.snap.tmp"));
        let dest = target_dir.join(&name);
        fs::write(&tmp, content)?;
        fs::rename(&tmp, &dest)?;
    }
    Ok(())
}

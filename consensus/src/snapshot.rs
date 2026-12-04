//! Directory snapshot bundling for Raft `InstallSnapshot`.
//!
//! Packs a `dimedb` backup directory (manifest, slices, whole state, schema,
//! ID files, and logs—excluding `LOCK` and `raft/`) plus optional replicated
//! Wasm rules into a single CRC32C-checked byte archive, stripping trailing
//! preallocated zero blocks on wire and unpacking atomically with `0700`/`0600`
//! permissions and full `fsync` durability on a lagging follower.

use std::collections::HashSet;
use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io::{self, Write as _};
#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::Path;

use dimedb::log::BLOCK;
use dimedb::wire::{Reader, put_u32, put_u64};

const SNAP_MAGIC_V1: [u8; 8] = *b"dmsnp001";
const SNAP_MAGIC_V2: [u8; 8] = *b"dmsnp002";
const RULES_ENTRY: &str = "@rules.wasm";
const APP_SNAPSHOT_ENTRY: &str = "@app_snapshot";

fn trimmed_prefix_len(bytes: &[u8]) -> usize {
    let mut end = bytes.len();
    while end >= BLOCK && bytes[end - BLOCK..end].iter().all(|&b| b == 0) {
        end -= BLOCK;
    }
    end
}

fn create_dir_private(path: &Path) -> io::Result<()> {
    if !path.exists() {
        let mut b = DirBuilder::new();
        b.recursive(true);
        #[cfg(unix)]
        b.mode(0o700);
        b.create(path)?;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o700));
    }
    Ok(())
}

fn write_file_durable(path: &Path, content: &[u8], logical_len: u64) -> io::Result<()> {
    if path.exists() {
        let _ = fs::remove_file(path);
    }
    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    opts.mode(0o600);
    let mut f = opts.open(path)?;
    if !content.is_empty() {
        f.write_all(content)?;
    }
    if logical_len > content.len() as u64 {
        f.set_len(logical_len)?;
    }
    f.sync_all()
}

fn sync_dir(path: &Path) -> io::Result<()> {
    File::open(path)?.sync_all()
}

/// Packs all regular database files in `dir` (excluding `LOCK`, `spare`, and `.tmp`)
/// into a single CRC32C-verified byte vector.
pub fn pack_dir(dir: &Path) -> io::Result<Vec<u8>> {
    pack_dir_with_rules(dir, None)
}

/// Packs all regular database files in `dir` along with optional active
/// `rules.wasm` bytecode into a sparse-aware CRC32C-verified archive.
pub fn pack_dir_with_rules(dir: &Path, rules_wasm: Option<&[u8]>) -> io::Result<Vec<u8>> {
    pack_dir_with_extras(dir, rules_wasm, None)
}

/// Packs all regular database files in `dir` along with optional active
/// `rules.wasm` bytecode and an optional companion application snapshot blob
/// (e.g. a `rodedb` CoW snapshot in Single-Cluster Mode) into a sparse-aware
/// CRC32C-verified archive.
pub fn pack_dir_with_extras(
    dir: &Path,
    rules_wasm: Option<&[u8]>,
    app_snapshot: Option<&[u8]>,
) -> io::Result<Vec<u8>> {
    let mut names = Vec::new();
    for item in fs::read_dir(dir)? {
        let item = item?;
        if !item.file_type()?.is_file() {
            continue;
        }
        let name = item.file_name().to_string_lossy().into_owned();
        if name == "LOCK" || name == "spare" || name.ends_with(".tmp") {
            continue;
        }
        names.push(name);
    }
    names.sort();

    let total_entries =
        names.len() + usize::from(rules_wasm.is_some()) + usize::from(app_snapshot.is_some());
    let mut out = Vec::new();
    out.extend_from_slice(&SNAP_MAGIC_V2);
    put_u32(&mut out, total_entries as u32);

    for name in &names {
        let bytes = fs::read(dir.join(name))?;
        let logical_len = bytes.len() as u64;
        let stored_len = trimmed_prefix_len(&bytes);
        let name_b = name.as_bytes();
        put_u32(&mut out, name_b.len() as u32);
        out.extend_from_slice(name_b);
        put_u64(&mut out, logical_len);
        put_u64(&mut out, stored_len as u64);
        out.extend_from_slice(&bytes[..stored_len]);
    }

    if let Some(wasm) = rules_wasm {
        let name_b = RULES_ENTRY.as_bytes();
        put_u32(&mut out, name_b.len() as u32);
        out.extend_from_slice(name_b);
        put_u64(&mut out, wasm.len() as u64);
        put_u64(&mut out, wasm.len() as u64);
        out.extend_from_slice(wasm);
    }

    if let Some(app_snap) = app_snapshot {
        let name_b = APP_SNAPSHOT_ENTRY.as_bytes();
        put_u32(&mut out, name_b.len() as u32);
        out.extend_from_slice(name_b);
        put_u64(&mut out, app_snap.len() as u64);
        put_u64(&mut out, app_snap.len() as u64);
        out.extend_from_slice(app_snap);
    }

    let crc = crc32c::crc32c(&out);
    put_u32(&mut out, crc);
    Ok(out)
}

/// Validates and unpacks a snapshot archive into `target_dir`, replacing any
/// existing database files while preserving the `raft/` subdirectory and `LOCK`.
pub fn unpack_into_dir(data: &[u8], target_dir: &Path) -> io::Result<()> {
    let _ = unpack_into_dir_with_extras(data, target_dir)?;
    Ok(())
}

/// Validates and unpacks a snapshot archive (and optional `raft/rules.wasm`)
/// durably into `target_dir`, returning the unpacked Wasm rules if present.
pub fn unpack_into_dir_with_rules(data: &[u8], target_dir: &Path) -> io::Result<Option<Vec<u8>>> {
    let (rules_wasm, _) = unpack_into_dir_with_extras(data, target_dir)?;
    Ok(rules_wasm)
}

/// Validates and unpacks a snapshot archive durably into `target_dir`, returning
/// `(rules_wasm, app_snapshot)` if present in the bundle.
pub fn unpack_into_dir_with_extras(
    data: &[u8],
    target_dir: &Path,
) -> io::Result<(Option<Vec<u8>>, Option<Vec<u8>>)> {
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
    let v2 = if magic == SNAP_MAGIC_V2 {
        true
    } else if magic == SNAP_MAGIC_V1 {
        false
    } else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid snapshot magic",
        ));
    };

    let count = r
        .u32()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing file count"))?
        as usize;
    let mut files: Vec<(String, u64, &[u8])> = Vec::with_capacity(count.min(4096));
    let mut rules_wasm: Option<Vec<u8>> = None;
    let mut app_snapshot: Option<Vec<u8>> = None;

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
        const MAX_SNAPSHOT_LOGICAL_LEN: u64 = 16 * (1 << 30);
        const MAX_SPARSE_TAIL: u64 = 1 << 30;
        let (logical_len, content_len) = if v2 {
            let logical = r.u64().ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "truncated logical len")
            })?;
            let stored = r.u64().ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "truncated stored len")
            })?;
            if stored > logical
                || logical > MAX_SNAPSHOT_LOGICAL_LEN
                || logical - stored > MAX_SPARSE_TAIL
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid snapshot entry logical/stored length",
                ));
            }
            (
                logical,
                usize::try_from(stored)
                    .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "file too large"))?,
            )
        } else {
            let stored = r
                .u64()
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "truncated file len"))?;
            if stored > MAX_SNAPSHOT_LOGICAL_LEN {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid snapshot entry length",
                ));
            }
            (
                stored,
                usize::try_from(stored)
                    .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "file too large"))?,
            )
        };
        let content = r
            .take(content_len)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "truncated file body"))?;

        if name == RULES_ENTRY {
            if logical_len != content.len() as u64 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "corrupt rules.wasm snapshot entry",
                ));
            }
            rules_wasm = Some(content.to_vec());
            continue;
        }
        if name == APP_SNAPSHOT_ENTRY {
            if logical_len != content.len() as u64 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "corrupt app_snapshot entry",
                ));
            }
            app_snapshot = Some(content.to_vec());
            continue;
        }
        if name.is_empty()
            || name.starts_with('@')
            || name.contains('/')
            || name.contains('\\')
            || name.contains('\0')
            || name == "."
            || name == ".."
            || name == "LOCK"
            || name.ends_with(".tmp")
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid snapshot filename `{name}`"),
            ));
        }
        files.push((name.to_string(), logical_len, content));
    }
    if !r.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "trailing bytes in snapshot archive",
        ));
    }

    create_dir_private(target_dir)?;

    // 1. Stage and `fsync` every incoming file under `*.snap.tmp` BEFORE touching
    //    existing files so a crash or disk-full error leaves the old DB intact.
    for (name, logical_len, content) in &files {
        let tmp = target_dir.join(format!("{name}.snap.tmp"));
        write_file_durable(&tmp, content, *logical_len)?;
    }

    // Stage or clear `raft/rules.wasm` if `raft/` exists or rules are present.
    let raft_dir = target_dir.join("raft");
    if let Some(wasm) = &rules_wasm {
        create_dir_private(&raft_dir)?;
        let tmp = raft_dir.join("rules.wasm.snap.tmp");
        write_file_durable(&tmp, wasm, wasm.len() as u64)?;
        fs::rename(&tmp, raft_dir.join("rules.wasm"))?;
        sync_dir(&raft_dir)?;
    } else if raft_dir.join("rules.wasm").exists() {
        let _ = fs::remove_file(raft_dir.join("rules.wasm"));
        let _ = sync_dir(&raft_dir);
    }

    sync_dir(target_dir)?;

    // 2. Rename all data/log/id/slice files into place first, and `manifest` LAST.
    let mut keep: HashSet<String> = HashSet::with_capacity(files.len() + 1);
    keep.insert("LOCK".into());
    let mut has_manifest = false;
    for (name, _, _) in &files {
        keep.insert(name.clone());
        if name == "manifest" {
            has_manifest = true;
            continue;
        }
        let tmp = target_dir.join(format!("{name}.snap.tmp"));
        fs::rename(&tmp, target_dir.join(name))?;
    }
    sync_dir(target_dir)?;
    if has_manifest {
        fs::rename(
            target_dir.join("manifest.snap.tmp"),
            target_dir.join("manifest"),
        )?;
        sync_dir(target_dir)?;
    }

    // 3. Remove obsolete regular files not present in the new snapshot.
    let mut removed = false;
    for item in fs::read_dir(target_dir)? {
        let item = item?;
        if !item.file_type()?.is_file() {
            continue;
        }
        let name = item.file_name().to_string_lossy().into_owned();
        if !keep.contains(&name) {
            fs::remove_file(item.path())?;
            removed = true;
        }
    }
    if removed {
        sync_dir(target_dir)?;
    }

    Ok((rules_wasm, app_snapshot))
}

#[cfg(test)]
mod tests {
    use super::*;
    use dimedb::disk::{Dir, FileDir};

    #[test]
    fn rejects_excessive_sparse_tail_and_traversal_filenames() {
        let tmp = std::env::temp_dir().join(format!("dimedb-snap-sec-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();

        // 1. Snapshot entry claiming 4 GiB logical_len with 0 stored bytes (> 1 GiB sparse cap).
        let mut buf = Vec::new();
        buf.extend_from_slice(&SNAP_MAGIC_V2);
        put_u32(&mut buf, 1);
        let name = b"log.000001";
        put_u32(&mut buf, name.len() as u32);
        buf.extend_from_slice(name);
        put_u64(&mut buf, 4 * (1 << 30));
        put_u64(&mut buf, 0);
        let crc = crc32c::crc32c(&buf);
        buf.extend_from_slice(&crc.to_le_bytes());

        let err = unpack_into_dir_with_extras(&buf, &tmp).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);

        // 2. `FileDir` rejects `..` and `/` path traversal in all file operations.
        let fdir = FileDir::open(&tmp).unwrap();
        assert_eq!(
            fdir.create("../escape").unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            fdir.open("sub/escape").unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            fdir.remove("..").unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            fdir.rename("a", "../b").unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );

        let _ = fs::remove_dir_all(&tmp);
    }
}

//! The little that the database needs from storage.

use std::fs::{self, DirBuilder, File, OpenOptions, TryLockError};
use std::io::{self, Read};
use std::os::unix::fs::{DirBuilderExt, FileExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// One file.
pub trait Disk {
    fn read_at(&mut self, offset: u64, buf: &mut [u8]) -> io::Result<()>;
    fn write_at(&mut self, offset: u64, buf: &[u8]) -> io::Result<()>;
    /// Returns once everything written is on stable storage. After an error,
    /// nothing is known about what was stored, and retrying proves nothing.
    fn flush(&mut self) -> io::Result<()>;
    fn len(&mut self) -> io::Result<u64>;

    fn is_empty(&mut self) -> io::Result<bool> {
        Ok(self.len()? == 0)
    }
}

/// The directory holding a database. Creating, renaming and removing files is
/// only sure to last once [`Dir::sync`] has returned.
pub trait Dir {
    type File: Disk;

    /// A new, empty file, in place of any file of that name.
    fn create(&self, name: &str) -> io::Result<Self::File>;
    fn open(&self, name: &str) -> io::Result<Self::File>;
    /// Replaces any file called `to`, in one step.
    fn rename(&self, from: &str, to: &str) -> io::Result<()>;
    fn remove(&self, name: &str) -> io::Result<()>;
    fn list(&self) -> io::Result<Vec<String>>;
    fn sync(&self) -> io::Result<()>;
    /// A number that tells one log's frames apart from any other's.
    fn new_id(&self) -> io::Result<u64>;
}

/// A directory this process has locked.
#[derive(Debug, Clone)]
pub struct FileDir {
    path: PathBuf,
    /// Held until the last clone is dropped.
    _lock: Arc<Lock>,
}

/// Released by name, not just by closing the file: a process being started
/// holds a copy of every open file for a moment, and would keep the lock.
#[derive(Debug)]
struct Lock(File);

impl Drop for Lock {
    fn drop(&mut self) {
        // Closing the file is all that is left to try.
        let _ = self.0.unlock();
    }
}

impl FileDir {
    /// Creates the directory if needed, and locks it.
    pub fn open(path: &Path) -> io::Result<FileDir> {
        let missing: Vec<PathBuf> = path
            .ancestors()
            .take_while(|p| !p.as_os_str().is_empty() && !p.exists())
            .map(Path::to_path_buf)
            .collect();
        DirBuilder::new().recursive(true).mode(0o700).create(path)?;
        for created in &missing {
            sync_parent(created)?;
        }
        // Also covers a creation that was interrupted before it was synced.
        sync_parent(path)?;

        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .mode(0o600)
            .open(path.join("LOCK"))?;
        lock.try_lock().map_err(|e| match e {
            TryLockError::WouldBlock => io::Error::new(
                io::ErrorKind::WouldBlock,
                format!("{} is already open in another database", path.display()),
            ),
            TryLockError::Error(e) => e,
        })?;
        Ok(FileDir {
            path: path.to_path_buf(),
            _lock: Arc::new(Lock(lock)),
        })
    }
}

/// Makes sure that a creation, rename or removal of `path` lasts.
pub(crate) fn sync_parent(path: &Path) -> io::Result<()> {
    match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => File::open(p)?.sync_all(),
        Some(_) => File::open(".")?.sync_all(),
        None => Ok(()),
    }
}

impl Dir for FileDir {
    type File = FileDisk;

    fn create(&self, name: &str) -> io::Result<FileDisk> {
        match self.remove(name) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(self.path.join(name))?;
        Ok(FileDisk(file))
    }

    fn open(&self, name: &str) -> io::Result<FileDisk> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(self.path.join(name))?;
        Ok(FileDisk(file))
    }

    fn rename(&self, from: &str, to: &str) -> io::Result<()> {
        fs::rename(self.path.join(from), self.path.join(to))
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        fs::remove_file(self.path.join(name))
    }

    fn list(&self) -> io::Result<Vec<String>> {
        let mut names = Vec::new();
        for entry in fs::read_dir(&self.path)? {
            // Every name of ours is text.
            if let Ok(name) = entry?.file_name().into_string() {
                names.push(name);
            }
        }
        Ok(names)
    }

    fn sync(&self) -> io::Result<()> {
        File::open(&self.path)?.sync_all()
    }

    fn new_id(&self) -> io::Result<u64> {
        let mut bytes = [0u8; 8];
        File::open("/dev/urandom")?.read_exact(&mut bytes)?;
        Ok(u64::from_le_bytes(bytes))
    }
}

#[derive(Debug)]
pub struct FileDisk(File);

impl Disk for FileDisk {
    fn read_at(&mut self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        self.0.read_exact_at(buf, offset)
    }

    fn write_at(&mut self, offset: u64, buf: &[u8]) -> io::Result<()> {
        self.0.write_all_at(buf, offset)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.0.sync_data()
    }

    fn len(&mut self) -> io::Result<u64> {
        Ok(self.0.metadata()?.len())
    }
}

/// A non-locking, non-mutating directory handle for read-only inspection tools
/// (`dimedb diff --db`, `plan --db`, `export`, `feed`). Never creates missing
/// directories or `LOCK` files, and can inspect a live running database.
#[derive(Debug, Clone)]
pub struct ReadOnlyDir {
    path: PathBuf,
}

impl ReadOnlyDir {
    pub fn open(path: &Path) -> io::Result<ReadOnlyDir> {
        let meta = fs::metadata(path)?;
        if !meta.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::NotADirectory,
                format!("{} is not a directory", path.display()),
            ));
        }
        Ok(ReadOnlyDir {
            path: path.to_path_buf(),
        })
    }
}

#[derive(Debug)]
pub struct ReadOnlyDisk(File);

impl Disk for ReadOnlyDisk {
    fn read_at(&mut self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        self.0.read_exact_at(buf, offset)
    }

    fn write_at(&mut self, _offset: u64, _buf: &[u8]) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "read-only directory",
        ))
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }

    fn len(&mut self) -> io::Result<u64> {
        Ok(self.0.metadata()?.len())
    }
}

impl Dir for ReadOnlyDir {
    type File = ReadOnlyDisk;

    fn create(&self, _name: &str) -> io::Result<ReadOnlyDisk> {
        Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "read-only directory",
        ))
    }

    fn open(&self, name: &str) -> io::Result<ReadOnlyDisk> {
        let file = OpenOptions::new()
            .read(true)
            .open(self.path.join(name))?;
        Ok(ReadOnlyDisk(file))
    }

    fn rename(&self, _from: &str, _to: &str) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "read-only directory",
        ))
    }

    fn remove(&self, _name: &str) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "read-only directory",
        ))
    }

    fn list(&self) -> io::Result<Vec<String>> {
        let mut names = Vec::new();
        for entry in fs::read_dir(&self.path)? {
            if let Ok(name) = entry?.file_name().into_string() {
                names.push(name);
            }
        }
        Ok(names)
    }

    fn sync(&self) -> io::Result<()> {
        Ok(())
    }

    fn new_id(&self) -> io::Result<u64> {
        Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "read-only directory",
        ))
    }
}

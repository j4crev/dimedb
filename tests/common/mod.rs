//! A directory of files that loses, tears and corrupts whatever was not
//! flushed.
//!
//! Each file keeps what the operating system would show (`cache`) apart from
//! what is on the platter (`durable`). As on Linux, a failed flush leaves the
//! new data readable but no longer due to be written, so that a later
//! successful flush does not save it.
//!
//! The directory does the same for names. Until it is synced, a power cut keeps
//! any of the creations, renames and removals and loses the others, which is
//! less than a journaling filesystem promises. A failed sync keeps them
//! pending.

#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::{Arc, Mutex, MutexGuard};

use dimedb::disk::{Dir, Disk};

pub const SECTOR: usize = 512;

/// splitmix64: small, seeded and the same everywhere.
#[derive(Debug, Clone)]
pub struct Rng(pub u64);

impl Rng {
    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
        z ^ (z >> 31)
    }

    pub fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }

    /// True `percent` times in 100.
    pub fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }
}

/// What goes wrong, shared by the directory and its files.
#[derive(Debug)]
pub struct Machine {
    rng: Rng,
    /// Chance in 1000 that an operation fails.
    pub fail_per_mille: u64,
    /// The process dies at this many more operations that change something.
    pub dies_in: Option<u64>,
    dead: bool,
    pub failures: u64,
    /// Bytes asked to be written to files, and read from them.
    pub written: u64,
    pub read: u64,
}

impl Machine {
    /// Counts down to the process dying. True if this operation is its last.
    fn dying(&mut self) -> bool {
        match &mut self.dies_in {
            Some(0) => {
                self.dead = true;
                true
            }
            Some(n) => {
                *n -= 1;
                false
            }
            None => false,
        }
    }

    fn alive(&self) -> io::Result<()> {
        if self.dead { Err(gone()) } else { Ok(()) }
    }

    /// For a directory operation, which either happens or does not.
    fn change(&mut self) -> io::Result<()> {
        self.alive()?;
        if self.dying() || self.rng.below(1000) < self.fail_per_mille {
            self.failures += 1;
            return Err(gone());
        }
        Ok(())
    }
}

#[derive(Debug, Default)]
struct Platter {
    cache: Vec<u8>,
    durable: Vec<u8>,
    /// Sectors written but not yet on the way to the platter.
    dirty: BTreeSet<usize>,
}

impl Platter {
    /// What reaches the platter of one unflushed sector: the new data, the
    /// old, a mixture, or noise.
    fn settle(&mut self, sector: usize, rng: &mut Rng) {
        let at = sector * SECTOR;
        let fate = rng.below(8);
        if fate < 3 {
            return;
        }
        if self.durable.len() < at + SECTOR {
            self.durable.resize(at + SECTOR, 0);
        }
        match fate {
            3..=5 => self.durable[at..at + SECTOR].copy_from_slice(&self.cache[at..at + SECTOR]),
            6 => {
                let cut = rng.below(SECTOR as u64) as usize;
                self.durable[at..at + cut].copy_from_slice(&self.cache[at..at + cut]);
            }
            _ => {
                for i in 0..SECTOR {
                    self.durable[at + i] = rng.next() as u8;
                }
            }
        }
    }

    fn settle_all(&mut self, rng: &mut Rng) {
        for sector in std::mem::take(&mut self.dirty) {
            self.settle(sector, rng);
        }
    }
}

type File = Arc<Mutex<Platter>>;

/// A change to the directory that has not been synced.
#[derive(Debug)]
enum Change {
    Create(String, u64),
    Rename(String, String, u64),
    Remove(String),
}

fn make(names: &mut BTreeMap<String, u64>, change: Change) {
    match change {
        Change::Create(name, file) => {
            names.insert(name, file);
        }
        Change::Rename(from, to, file) => {
            if names.get(&from) == Some(&file) {
                names.remove(&from);
            }
            names.insert(to, file);
        }
        Change::Remove(name) => {
            names.remove(&name);
        }
    }
}

#[derive(Debug, Default)]
struct Tree {
    files: BTreeMap<u64, File>,
    /// As the operating system shows it.
    live: BTreeMap<String, u64>,
    durable: BTreeMap<String, u64>,
    pending: Vec<Change>,
    next: u64,
}

impl Tree {
    /// Drops files that no name can lead to again.
    fn collect(&mut self) {
        let kept: BTreeSet<u64> = self
            .live
            .values()
            .chain(self.durable.values())
            .copied()
            .collect();
        self.files.retain(|id, _| kept.contains(id));
    }
}

#[derive(Debug, Clone)]
pub struct FakeDir {
    tree: Arc<Mutex<Tree>>,
    machine: Arc<Mutex<Machine>>,
}

impl FakeDir {
    pub fn new(seed: u64) -> FakeDir {
        FakeDir {
            tree: Arc::default(),
            machine: Arc::new(Mutex::new(Machine {
                rng: Rng(seed ^ 0x5eed),
                fail_per_mille: 0,
                dies_in: None,
                dead: false,
                failures: 0,
                written: 0,
                read: 0,
            })),
        }
    }

    pub fn machine(&self) -> MutexGuard<'_, Machine> {
        self.machine.lock().unwrap()
    }

    /// The process is killed. The operating system keeps what it was given.
    pub fn kill(&self) {
        let mut m = self.machine();
        m.dead = false;
        m.dies_in = None;
    }

    /// The machine loses power. Only the platter survives.
    pub fn power_loss(&self) {
        self.kill();
        let mut m = self.machine();
        let mut tree = self.tree.lock().unwrap();
        for change in std::mem::take(&mut tree.pending) {
            if m.rng.chance(50) {
                make(&mut tree.durable, change);
            }
        }
        tree.live = tree.durable.clone();
        tree.collect();
        for file in tree.files.values() {
            let mut p = file.lock().unwrap();
            p.settle_all(&mut m.rng);
            p.cache = p.durable.clone();
        }
    }

    /// Puts a file there, as if it had always been.
    pub fn plant(&self, name: &str, bytes: &[u8]) {
        let mut tree = self.tree.lock().unwrap();
        tree.next += 1;
        let id = tree.next;
        let platter = Platter {
            cache: bytes.to_vec(),
            durable: bytes.to_vec(),
            dirty: BTreeSet::new(),
        };
        tree.files.insert(id, Arc::new(Mutex::new(platter)));
        tree.live.insert(name.into(), id);
        tree.durable.insert(name.into(), id);
    }

    fn handle(&self, file: File) -> FakeDisk {
        FakeDisk {
            file,
            machine: self.machine.clone(),
        }
    }
}

fn gone() -> io::Error {
    io::Error::other("injected disk failure")
}

fn missing() -> io::Error {
    io::ErrorKind::NotFound.into()
}

impl Dir for FakeDir {
    type File = FakeDisk;

    fn create(&self, name: &str) -> io::Result<FakeDisk> {
        self.machine().change()?;
        let mut tree = self.tree.lock().unwrap();
        tree.next += 1;
        let id = tree.next;
        let file = File::default();
        tree.files.insert(id, file.clone());
        tree.live.insert(name.into(), id);
        tree.pending.push(Change::Create(name.into(), id));
        Ok(self.handle(file))
    }

    fn open(&self, name: &str) -> io::Result<FakeDisk> {
        self.machine().alive()?;
        let tree = self.tree.lock().unwrap();
        let id = tree.live.get(name).ok_or_else(missing)?;
        Ok(self.handle(tree.files[id].clone()))
    }

    fn rename(&self, from: &str, to: &str) -> io::Result<()> {
        self.machine().change()?;
        let mut tree = self.tree.lock().unwrap();
        let id = *tree.live.get(from).ok_or_else(missing)?;
        tree.live.remove(from);
        tree.live.insert(to.into(), id);
        tree.pending
            .push(Change::Rename(from.into(), to.into(), id));
        Ok(())
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        self.machine().change()?;
        let mut tree = self.tree.lock().unwrap();
        tree.live.remove(name).ok_or_else(missing)?;
        tree.pending.push(Change::Remove(name.into()));
        Ok(())
    }

    fn list(&self) -> io::Result<Vec<String>> {
        self.machine().alive()?;
        Ok(self.tree.lock().unwrap().live.keys().cloned().collect())
    }

    fn sync(&self) -> io::Result<()> {
        self.machine().change()?;
        let mut tree = self.tree.lock().unwrap();
        tree.pending.clear();
        tree.durable = tree.live.clone();
        tree.collect();
        Ok(())
    }

    fn new_id(&self) -> io::Result<u64> {
        let mut m = self.machine();
        m.alive()?;
        Ok(m.rng.next())
    }
}

#[derive(Debug)]
pub struct FakeDisk {
    file: File,
    machine: Arc<Mutex<Machine>>,
}

impl Disk for FakeDisk {
    fn read_at(&mut self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        {
            let mut m = self.machine.lock().unwrap();
            m.alive()?;
            m.read += buf.len() as u64;
        }
        let p = self.file.lock().unwrap();
        let at = offset as usize;
        let end = at.checked_add(buf.len()).ok_or_else(gone)?;
        let from = p.cache.get(at..end).ok_or(io::ErrorKind::UnexpectedEof)?;
        buf.copy_from_slice(from);
        Ok(())
    }

    fn write_at(&mut self, offset: u64, buf: &[u8]) -> io::Result<()> {
        let mut m = self.machine.lock().unwrap();
        m.alive()?;
        let at = offset as usize;
        assert!(
            at.is_multiple_of(SECTOR) && buf.len().is_multiple_of(SECTOR),
            "unaligned write"
        );
        m.written += buf.len() as u64;
        let per_mille = m.fail_per_mille;
        let fails = m.dying() || m.rng.below(1000) < per_mille;
        let mut p = self.file.lock().unwrap();
        // A failing write may leave any part of itself behind.
        for (i, chunk) in buf.chunks(SECTOR).enumerate() {
            if fails && m.rng.chance(50) {
                continue;
            }
            let start = at + i * SECTOR;
            if p.cache.len() < start + SECTOR {
                p.cache.resize(start + SECTOR, 0);
            }
            p.cache[start..start + SECTOR].copy_from_slice(chunk);
            p.dirty.insert(start / SECTOR);
        }
        if fails {
            m.failures += 1;
            return Err(gone());
        }
        Ok(())
    }

    fn flush(&mut self) -> io::Result<()> {
        let mut m = self.machine.lock().unwrap();
        m.alive()?;
        let per_mille = m.fail_per_mille;
        if m.dying() {
            // Dirty sectors stay dirty: a killed process cleans nothing.
            m.failures += 1;
            return Err(gone());
        }
        let mut p = self.file.lock().unwrap();
        if m.rng.below(1000) < per_mille {
            p.settle_all(&mut m.rng);
            m.failures += 1;
            return Err(gone());
        }
        for sector in std::mem::take(&mut p.dirty) {
            let at = sector * SECTOR;
            if p.durable.len() < at + SECTOR {
                p.durable.resize(at + SECTOR, 0);
            }
            let Platter { cache, durable, .. } = &mut *p;
            durable[at..at + SECTOR].copy_from_slice(&cache[at..at + SECTOR]);
        }
        Ok(())
    }

    fn len(&mut self) -> io::Result<u64> {
        self.machine.lock().unwrap().alive()?;
        Ok(self.file.lock().unwrap().cache.len() as u64)
    }
}

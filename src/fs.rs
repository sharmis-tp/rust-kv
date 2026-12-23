//! The file-system boundary.
//!
//! The engine touches the disk only through [`Fs`]. Production code uses
//! [`StdFs`]; tests use [`SimFs`], which models what a power failure does to
//! data that was written but never synced.

use std::{
    collections::{BTreeMap, HashSet},
    fs::{self, File, OpenOptions, TryLockError},
    io::{self, Write},
    os::unix::fs::FileExt,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

/// A file opened for appending.
pub trait WritableFile: Send + Sync {
    /// Appends all of `data`.
    fn append(&mut self, data: &[u8]) -> io::Result<()>;
    /// Makes previously appended data durable.
    fn sync(&mut self) -> io::Result<()>;
}

/// A file opened for positional reads.
pub trait ReadableFile: Send + Sync {
    /// Fills `buf` from `offset`, failing if the file is too short.
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()>;
    /// Current length in bytes.
    fn size(&self) -> io::Result<u64>;
}

/// Held for as long as a database directory is open.
pub trait DirLock: Send + Sync {}

/// The operations the engine needs from a file system.
pub trait Fs: Send + Sync + 'static {
    /// Creates `dir` and its parents.
    fn create_dir_all(&self, dir: &Path) -> io::Result<()>;
    /// Creates or truncates a file.
    fn create(&self, path: &Path) -> io::Result<Box<dyn WritableFile>>;
    /// Opens an existing file.
    fn open(&self, path: &Path) -> io::Result<Box<dyn ReadableFile>>;
    /// Atomically replaces `to` with `from`.
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()>;
    /// Removes a file.
    fn remove(&self, path: &Path) -> io::Result<()>;
    /// Lists file names in `dir`.
    fn list(&self, dir: &Path) -> io::Result<Vec<String>>;
    /// Makes creates, renames and removals in `dir` durable.
    fn sync_dir(&self, dir: &Path) -> io::Result<()>;
    /// Takes an exclusive lock; `WouldBlock` means someone else holds it.
    fn lock(&self, path: &Path) -> io::Result<Box<dyn DirLock>>;
}

/// The real file system.
#[derive(Debug, Default, Clone, Copy)]
pub struct StdFs;

impl WritableFile for File {
    fn append(&mut self, data: &[u8]) -> io::Result<()> {
        self.write_all(data)
    }
    fn sync(&mut self) -> io::Result<()> {
        self.sync_data()
    }
}

impl ReadableFile for File {
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        FileExt::read_exact_at(self, buf, offset)
    }
    fn size(&self) -> io::Result<u64> {
        Ok(self.metadata()?.len())
    }
}

impl DirLock for File {}

impl Fs for StdFs {
    fn create_dir_all(&self, dir: &Path) -> io::Result<()> {
        if dir.is_dir() {
            return Ok(());
        }
        fs::create_dir_all(dir)?;
        match dir.parent() {
            Some(p) if !p.as_os_str().is_empty() => self.sync_dir(p),
            _ => self.sync_dir(Path::new(".")),
        }
    }
    fn create(&self, path: &Path) -> io::Result<Box<dyn WritableFile>> {
        Ok(Box::new(File::create(path)?))
    }
    fn open(&self, path: &Path) -> io::Result<Box<dyn ReadableFile>> {
        Ok(Box::new(File::open(path)?))
    }
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        fs::rename(from, to)
    }
    fn remove(&self, path: &Path) -> io::Result<()> {
        fs::remove_file(path)
    }
    fn list(&self, dir: &Path) -> io::Result<Vec<String>> {
        fs::read_dir(dir)?
            .map(|e| Ok(e?.file_name().to_string_lossy().into_owned()))
            .collect()
    }
    fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        File::open(dir)?.sync_all()
    }
    fn lock(&self, path: &Path) -> io::Result<Box<dyn DirLock>> {
        let f = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(path)?;
        match f.try_lock() {
            Ok(()) => Ok(Box::new(f)),
            Err(TryLockError::WouldBlock) => Err(io::ErrorKind::WouldBlock.into()),
            Err(TryLockError::Error(e)) => Err(e),
        }
    }
}

/// An in-memory file system that can lose power.
///
/// * Appended bytes are volatile until the file is synced.
/// * Creates, renames and removals are volatile until the directory is synced.
/// * [`SimFs::crash`] returns the disk as it might look after a power cut: an
///   arbitrary subset of the volatile directory operations survives, and each
///   file keeps its synced bytes plus an arbitrary prefix of the rest,
///   sometimes followed by zeros (as when a file's size reaches disk before
///   its data does).
///
/// Keeping a *subset* is harsher than journalling file systems, which persist
/// directory operations in order, but it is all that POSIX promises.
#[derive(Clone, Default)]
pub struct SimFs(Arc<Mutex<Sim>>);

#[derive(Default)]
struct Sim {
    live: BTreeMap<PathBuf, Arc<Mutex<Inode>>>,
    durable: BTreeMap<PathBuf, Arc<Mutex<Inode>>>,
    pending: Vec<DirOp>,
    locks: HashSet<PathBuf>,
    ops: u64,
    fail_after: Option<u64>,
}

#[derive(Default)]
struct Inode {
    data: Vec<u8>,
    synced: usize,
}

enum DirOp {
    Link(PathBuf, Arc<Mutex<Inode>>),
    Rename(PathBuf, PathBuf, Arc<Mutex<Inode>>),
    Remove(PathBuf),
}

fn guard<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Sim {
    fn step(&mut self) -> io::Result<()> {
        self.ops += 1;
        match self.fail_after {
            Some(n) if self.ops > n => Err(io::Error::other("simulated disk failure")),
            _ => Ok(()),
        }
    }
}

fn apply(map: &mut BTreeMap<PathBuf, Arc<Mutex<Inode>>>, op: &DirOp) {
    match op {
        DirOp::Link(p, i) => {
            map.insert(p.clone(), i.clone());
        }
        DirOp::Rename(a, b, i) => {
            map.remove(a);
            map.insert(b.clone(), i.clone());
        }
        DirOp::Remove(p) => {
            map.remove(p);
        }
    }
}

impl SimFs {
    /// An empty disk.
    pub fn new() -> Self {
        Self::default()
    }

    /// Lets `n` more mutating operations succeed, then fails all later ones.
    pub fn fail_after(&self, n: u64) {
        let mut s = guard(&self.0);
        s.fail_after = Some(s.ops + n);
    }

    /// Number of mutating operations attempted so far.
    pub fn ops(&self) -> u64 {
        guard(&self.0).ops
    }

    /// The disk after a power failure. `seed` picks which volatile state
    /// happened to survive. `self` is left untouched and disconnected.
    pub fn crash(&self, seed: u64) -> SimFs {
        let mut state = seed;
        let mut rand = move |bound: usize| {
            // SplitMix64.
            state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = state;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            ((z ^ (z >> 31)) % (bound as u64 + 1)) as usize
        };
        let sim = guard(&self.0);
        let mut map = sim.durable.clone();
        for op in &sim.pending {
            if rand(1) == 1 {
                apply(&mut map, op);
            }
        }
        let mut disk = BTreeMap::new();
        for (path, inode) in map {
            let inode = guard(&inode);
            let volatile = inode.data.len() - inode.synced;
            let kept = inode.synced + rand(volatile);
            let mut data = inode.data[..kept].to_vec();
            if rand(3) == 0 {
                data.resize(inode.data.len(), 0);
            }
            let synced = data.len();
            disk.insert(path, Arc::new(Mutex::new(Inode { data, synced })));
        }
        SimFs(Arc::new(Mutex::new(Sim {
            live: disk.clone(),
            durable: disk,
            ..Sim::default()
        })))
    }

    /// Flips the bits in `mask` at `offset`, simulating media corruption.
    ///
    /// # Panics
    /// If the file does not exist or is shorter than `offset`.
    pub fn corrupt(&self, path: &Path, offset: usize, mask: u8) {
        let s = guard(&self.0);
        let inode = s.live.get(path).expect("no such file");
        guard(inode).data[offset] ^= mask;
    }

    /// Shortens a file to `len` bytes.
    ///
    /// # Panics
    /// If the file does not exist.
    pub fn truncate(&self, path: &Path, len: usize) {
        let s = guard(&self.0);
        let mut inode = guard(s.live.get(path).expect("no such file"));
        inode.data.truncate(len);
        inode.synced = inode.synced.min(len);
    }
}

struct SimWriter(Arc<Mutex<Sim>>, Arc<Mutex<Inode>>);

impl WritableFile for SimWriter {
    fn append(&mut self, data: &[u8]) -> io::Result<()> {
        let r = guard(&self.0).step();
        // A failed append may still have put bytes in the page cache.
        guard(&self.1).data.extend_from_slice(data);
        r
    }
    fn sync(&mut self) -> io::Result<()> {
        guard(&self.0).step()?;
        let mut i = guard(&self.1);
        i.synced = i.data.len();
        Ok(())
    }
}

struct SimReader(Arc<Mutex<Inode>>);

impl ReadableFile for SimReader {
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        let i = guard(&self.0);
        let start = offset as usize;
        let src = i
            .data
            .get(start..start + buf.len())
            .ok_or(io::ErrorKind::UnexpectedEof)?;
        buf.copy_from_slice(src);
        Ok(())
    }
    fn size(&self) -> io::Result<u64> {
        Ok(guard(&self.0).data.len() as u64)
    }
}

struct SimLock(Arc<Mutex<Sim>>, PathBuf);

impl DirLock for SimLock {}

impl Drop for SimLock {
    fn drop(&mut self) {
        guard(&self.0).locks.remove(&self.1);
    }
}

impl SimFs {
    /// Performs the operation `make` builds from the current directory.
    fn dir_op(&self, make: impl FnOnce(&Sim) -> io::Result<DirOp>) -> io::Result<()> {
        let mut s = guard(&self.0);
        s.step()?;
        let op = make(&s)?;
        apply(&mut s.live, &op);
        s.pending.push(op);
        Ok(())
    }
}

impl Fs for SimFs {
    fn create_dir_all(&self, _: &Path) -> io::Result<()> {
        Ok(())
    }
    fn create(&self, path: &Path) -> io::Result<Box<dyn WritableFile>> {
        let inode = Arc::new(Mutex::new(Inode::default()));
        self.dir_op(|_| Ok(DirOp::Link(path.into(), inode.clone())))?;
        Ok(Box::new(SimWriter(self.0.clone(), inode)))
    }
    fn open(&self, path: &Path) -> io::Result<Box<dyn ReadableFile>> {
        let s = guard(&self.0);
        let inode = s.live.get(path).ok_or(io::ErrorKind::NotFound)?;
        Ok(Box::new(SimReader(inode.clone())))
    }
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.dir_op(|s| {
            let inode = s.live.get(from).ok_or(io::ErrorKind::NotFound)?;
            Ok(DirOp::Rename(from.into(), to.into(), inode.clone()))
        })
    }
    fn remove(&self, path: &Path) -> io::Result<()> {
        self.dir_op(|s| {
            s.live.get(path).ok_or(io::ErrorKind::NotFound)?;
            Ok(DirOp::Remove(path.into()))
        })
    }
    fn list(&self, dir: &Path) -> io::Result<Vec<String>> {
        Ok(guard(&self.0)
            .live
            .keys()
            .filter(|p| p.parent() == Some(dir))
            .filter_map(|p| Some(p.file_name()?.to_string_lossy().into_owned()))
            .collect())
    }
    fn sync_dir(&self, _: &Path) -> io::Result<()> {
        let mut s = guard(&self.0);
        s.step()?;
        s.pending.clear();
        s.durable = s.live.clone();
        Ok(())
    }
    fn lock(&self, path: &Path) -> io::Result<Box<dyn DirLock>> {
        if !guard(&self.0).locks.insert(path.into()) {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        Ok(Box::new(SimLock(self.0.clone(), path.into())))
    }
}

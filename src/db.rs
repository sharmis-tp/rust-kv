use crate::{
    batch::{self, WriteBatch},
    bloom,
    cache::BlockCache,
    compaction::{self, Levels, Plan, Retention},
    fs::{DirLock, WritableFile},
    iter::{InternalIter, MergeIter, Range},
    manifest::{self, Manifest},
    memtable::MemTable,
    table::{self, RunIter, Table, TableBuilder},
    wal, Error, Options, Result, SyncMode, WalRecovery, LEVELS,
};
use std::{
    collections::BTreeMap,
    io,
    ops::{Bound, RangeBounds},
    panic::{catch_unwind, AssertUnwindSafe},
    path::{Path, PathBuf},
    sync::{
        atomic::{
            AtomicBool, AtomicU64,
            Ordering::{Acquire, Relaxed, Release},
        },
        Arc, Condvar, Mutex, MutexGuard, OnceLock, PoisonError, RwLock,
    },
    thread::{self, JoinHandle, Thread},
};

/// An open database. Share it between threads by reference or in an `Arc`.
///
/// Dropping it stops background work and syncs the log. Snapshots keep the
/// directory locked until they are dropped too.
pub struct Db {
    inner: Arc<Inner>,
    threads: Vec<JoinHandle<()>>,
}

/// What readers see. Immutable; replaced wholesale when it changes.
#[derive(Clone)]
struct State {
    mem: Arc<MemTable>,
    /// Full memtables waiting to be flushed, oldest first.
    imm: Vec<Arc<MemTable>>,
    /// L0 is oldest first and may overlap; deeper levels are sorted and disjoint.
    levels: Levels,
}

struct Commit {
    log: Box<dyn WritableFile>,
    next_seq: u64,
}

struct Request {
    batch: Mutex<WriteBatch>,
    writer: Thread,
    /// Set when the previous leader hands over.
    lead: AtomicBool,
    result: OnceLock<std::result::Result<(), String>>,
}

#[derive(Default)]
struct Queue {
    pending: Vec<Arc<Request>>,
    has_leader: bool,
}

#[derive(Default)]
struct Control {
    shutdown: bool,
    failure: Option<String>,
}

#[derive(Default)]
struct Counters {
    user_bytes: AtomicU64,
    wal_bytes: AtomicU64,
    wal_syncs: AtomicU64,
    flushed_bytes: AtomicU64,
    compacted_bytes: AtomicU64,
    flushes: AtomicU64,
    compactions: AtomicU64,
    stalls: AtomicU64,
}

/// Lock order: `commit` → `compacting` → `manifest` → `control` → `state`.
/// `queue` and `snapshots` are leaves: nothing else is locked while holding them.
struct Inner {
    dir: PathBuf,
    opts: Options,
    state: RwLock<Arc<State>>,
    /// Every write up to this sequence number is in the memtable.
    visible: AtomicU64,
    next_file: AtomicU64,
    queue: Mutex<Queue>,
    commit: Mutex<Commit>,
    /// Serialises changes to the table set. Holds the manifest's `first_log`.
    manifest: Mutex<u64>,
    /// Held by whoever is compacting; holds the per-level cursors.
    compacting: Mutex<Vec<Vec<u8>>>,
    snapshots: Mutex<BTreeMap<u64, usize>>,
    control: Mutex<Control>,
    changed: Condvar,
    stopping: AtomicBool,
    cache: Arc<BlockCache>,
    bloom_skips: Arc<AtomicU64>,
    counters: Counters,
    _lock: Box<dyn DirLock>,
}

/// A consistent, read-only view of the database at one moment.
///
/// Old versions it can see are kept on disk until it is dropped.
pub struct Snapshot {
    inner: Arc<Inner>,
    seq: u64,
}

/// Counters since the database was opened, plus the current tree shape.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct Stats {
    /// Bytes of encoded batches accepted from callers.
    pub user_bytes: u64,
    /// Bytes appended to the log.
    pub wal_bytes: u64,
    /// Log syncs. Fewer than writes when group commit is effective.
    pub wal_syncs: u64,
    /// Table bytes written by flushes.
    pub flushed_bytes: u64,
    /// Table bytes written by compactions.
    pub compacted_bytes: u64,
    /// Memtables flushed.
    pub flushes: u64,
    /// Compactions finished.
    pub compactions: u64,
    /// Times a writer had to wait for flushing or compaction.
    pub stalls: u64,
    /// Block cache hits.
    pub cache_hits: u64,
    /// Block cache misses.
    pub cache_misses: u64,
    /// Table lookups avoided by a Bloom filter.
    pub bloom_skips: u64,
    /// `(tables, bytes)` per level.
    pub levels: Vec<(usize, u64)>,
}

impl Stats {
    /// Bytes written to storage per byte accepted from callers.
    pub fn write_amplification(&self) -> f64 {
        let disk = self.wal_bytes + self.flushed_bytes + self.compacted_bytes;
        disk as f64 / self.user_bytes.max(1) as f64
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

fn panicked(what: &str) -> Error {
    Error::Io(io::Error::other(format!("{what} panicked")))
}

fn log_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("{id:012}.wal"))
}

fn parse_id(name: &str, ext: &str) -> Option<u64> {
    name.strip_suffix(ext)?.parse().ok()
}

impl Db {
    /// Opens or creates a database with default options.
    pub fn open(dir: impl AsRef<Path>) -> Result<Self> {
        Self::open_with(dir, Options::default())
    }

    /// Opens or creates a database, replaying any unflushed log.
    pub fn open_with(dir: impl AsRef<Path>, opts: Options) -> Result<Self> {
        opts.validate()?;
        let inner = Arc::new(Inner::recover(dir.as_ref().to_path_buf(), opts)?);
        let mut db = Db {
            inner,
            threads: Vec::new(),
        };
        type Job = (&'static str, fn(&Inner) -> bool, fn(&Inner) -> Result<()>);
        let jobs: [Job; 2] = [
            ("rust-kv-flush", Inner::flush_ready, Inner::flush_oldest),
            ("rust-kv-compact", Inner::compact_ready, Inner::compact_once),
        ];
        for (name, ready, job) in jobs {
            let inner = db.inner.clone();
            let t = thread::Builder::new().name(name.into());
            db.threads
                .push(t.spawn(move || inner.background(ready, job))?);
        }
        Ok(db)
    }

    /// Inserts or overwrites one key.
    pub fn put(&self, key: impl AsRef<[u8]>, value: impl AsRef<[u8]>) -> Result<()> {
        let mut b = WriteBatch::new();
        b.put(key, value);
        self.write(b)
    }

    /// Deletes one key. Deleting a missing key is not an error.
    pub fn delete(&self, key: impl AsRef<[u8]>) -> Result<()> {
        let mut b = WriteBatch::new();
        b.delete(key);
        self.write(b)
    }

    /// Applies a batch atomically.
    pub fn write(&self, batch: WriteBatch) -> Result<()> {
        self.inner.write(batch)
    }

    /// Reads the latest value of `key`.
    pub fn get(&self, key: impl AsRef<[u8]>) -> Result<Option<Vec<u8>>> {
        self.inner.get(key.as_ref(), None)
    }

    /// Iterates keys within `range` in ascending order, as of now.
    pub fn range<'a>(&self, range: impl RangeBounds<&'a [u8]>) -> Result<Range> {
        self.inner.range(range, None)
    }

    /// Captures a consistent view for later reads.
    pub fn snapshot(&self) -> Snapshot {
        let mut snaps = lock(&self.inner.snapshots);
        // Read under the lock so a compaction either sees this snapshot or
        // computed its horizon from an earlier-or-equal sequence number.
        let seq = self.inner.visible.load(Acquire);
        *snaps.entry(seq).or_default() += 1;
        Snapshot {
            inner: self.inner.clone(),
            seq,
        }
    }

    /// Makes every write that has returned durable. Only useful with [`SyncMode::Os`].
    pub fn sync(&self) -> Result<()> {
        let mut c = lock(&self.inner.commit);
        self.inner.check()?;
        self.inner.poison_on_error(self.inner.sync_log(&mut c))
    }

    /// Writes buffered data to tables and waits for that to finish.
    pub fn flush(&self) -> Result<()> {
        self.inner.flush()
    }

    /// Flushes, then merges the whole tree into a single level.
    pub fn compact(&self) -> Result<()> {
        self.inner.flush()?;
        let _cursors = lock(&self.inner.compacting);
        let state = self.inner.state();
        let Some(plan) = compaction::full(&state.levels) else {
            return Ok(());
        };
        self.inner.poison_on_error(self.inner.run_compaction(&plan))
    }

    /// Reads every table block back from disk and checks it.
    pub fn verify(&self) -> Result<()> {
        let state = self.inner.state();
        state.levels.iter().flatten().try_for_each(Table::verify)
    }

    /// Current statistics.
    pub fn stats(&self) -> Stats {
        let i = &self.inner;
        let c = &i.counters;
        let get = |a: &AtomicU64| a.load(Relaxed);
        Stats {
            user_bytes: get(&c.user_bytes),
            wal_bytes: get(&c.wal_bytes),
            wal_syncs: get(&c.wal_syncs),
            flushed_bytes: get(&c.flushed_bytes),
            compacted_bytes: get(&c.compacted_bytes),
            flushes: get(&c.flushes),
            compactions: get(&c.compactions),
            stalls: get(&c.stalls),
            cache_hits: get(&i.cache.hits),
            cache_misses: get(&i.cache.misses),
            bloom_skips: get(&i.bloom_skips),
            levels: (i.state().levels.iter())
                .map(|l| (l.len(), compaction::level_bytes(l)))
                .collect(),
        }
    }
}

impl Drop for Db {
    fn drop(&mut self) {
        self.inner.stopping.store(true, Relaxed);
        lock(&self.inner.control).shutdown = true;
        self.inner.changed.notify_all();
        for t in self.threads.drain(..) {
            let _ = t.join();
        }
        if self.inner.check().is_ok() {
            let _ = lock(&self.inner.commit).log.sync();
        }
    }
}

impl Snapshot {
    /// Reads `key` as of the snapshot.
    pub fn get(&self, key: impl AsRef<[u8]>) -> Result<Option<Vec<u8>>> {
        self.inner.get(key.as_ref(), Some(self.seq))
    }

    /// Iterates keys within `range` as of the snapshot.
    pub fn range<'a>(&self, range: impl RangeBounds<&'a [u8]>) -> Result<Range> {
        self.inner.range(range, Some(self.seq))
    }
}

impl Drop for Snapshot {
    fn drop(&mut self) {
        let mut snaps = lock(&self.inner.snapshots);
        if let Some(n) = snaps.get_mut(&self.seq) {
            *n -= 1;
            if *n == 0 {
                snaps.remove(&self.seq);
            }
        }
    }
}

impl Inner {
    fn state(&self) -> Arc<State> {
        let g = self.state.read().unwrap_or_else(PoisonError::into_inner);
        g.clone()
    }

    fn update_state(&self, f: impl FnOnce(&mut State)) {
        let mut g = self.state.write().unwrap_or_else(PoisonError::into_inner);
        let mut next = (**g).clone();
        f(&mut next);
        let old = std::mem::replace(&mut *g, Arc::new(next));
        drop(g);
        drop(old); // May delete files; do it outside the lock.
        self.notify();
    }

    /// Taking `control` first means a waiter cannot check its condition,
    /// miss this change, and then sleep through the notification.
    fn notify(&self) {
        drop(lock(&self.control));
        self.changed.notify_all();
    }

    fn check(&self) -> Result<()> {
        match &lock(&self.control).failure {
            Some(m) => Err(Error::ReadOnly(m.clone())),
            None => Ok(()),
        }
    }

    /// After a failed write or sync the kernel may have dropped dirty pages,
    /// so retrying could report durability that never happened. Stop instead.
    fn poison_on_error<T>(&self, r: Result<T>) -> Result<T> {
        if let Err(e) = &r {
            lock(&self.control)
                .failure
                .get_or_insert_with(|| e.to_string());
            self.changed.notify_all();
        }
        r
    }

    fn new_file_id(&self) -> u64 {
        self.next_file.fetch_add(1, Relaxed)
    }

    // ---- recovery -------------------------------------------------------

    fn recover(dir: PathBuf, opts: Options) -> Result<Self> {
        let fs = opts.fs.clone();
        fs.create_dir_all(&dir)?;
        let dir_lock = fs.lock(&dir.join("LOCK")).map_err(|e| match e.kind() {
            io::ErrorKind::WouldBlock => Error::Locked(dir.clone()),
            _ => Error::Io(e),
        })?;
        let mut names = fs.list(&dir)?;
        names.sort();
        let ids = |ext: &'static str| names.iter().filter_map(move |n| parse_id(n, ext));

        let manifest = match Manifest::load(&*fs, &dir)? {
            Some(m) => m,
            // The manifest is the first file we ever make durable, so data
            // without one means it was lost, not that the database is new.
            None if ids(".sst").chain(ids(".wal")).next().is_some() => {
                return Err(Error::corrupt(
                    dir.display().to_string(),
                    "data files exist but the manifest is missing",
                ))
            }
            None => Manifest {
                levels: vec![Vec::new(); LEVELS],
                ..Manifest::default()
            },
        };
        let max_id = ids(".sst").chain(ids(".wal")).max().unwrap_or(0);
        let next_file = AtomicU64::new(manifest.next_file.max(max_id + 1));

        let cache = Arc::new(BlockCache::new(opts.block_cache_bytes));
        let bloom_skips = Arc::new(AtomicU64::new(0));
        let open = |id| {
            Table::open(fs.clone(), &dir, id, cache.clone(), bloom_skips.clone()).map(Arc::new)
        };
        let mut levels: Levels = (manifest.levels.iter())
            .map(|l| l.iter().map(|id| open(*id)).collect())
            .collect::<Result<_>>()?;

        let mut last_seq = manifest.last_seq;
        let replayed = MemTable::new(0);
        let logs: Vec<u64> = ids(".wal").filter(|id| *id >= manifest.first_log).collect();
        for (i, id) in logs.iter().enumerate() {
            let path = log_path(&dir, *id);
            let data = manifest::read_all(&*fs, &path)?;
            let (records, end) = wal::read(&data);
            let bad = |d: String| Error::corrupt(path.display().to_string(), d);
            for r in records {
                let b = batch::decode(r).filter(|b| b.count as usize == b.ops.len());
                let b = b.ok_or_else(|| bad("undecodable batch".into()))?;
                for (seq, op) in (b.first_seq..).zip(b.ops) {
                    replayed.insert(seq, op);
                    last_seq = last_seq.max(seq);
                }
            }
            // A log is synced before its successor is created, so only the
            // last one may legitimately end mid-record.
            let is_last = i + 1 == logs.len();
            let damage = match end {
                wal::End::Clean => continue,
                wal::End::Torn(_) if is_last => continue,
                wal::End::Torn(at) => format!("log ends early at byte {at} but a newer log exists"),
                wal::End::Corrupt(at) => format!("damaged record at byte {at}"),
            };
            match opts.wal_recovery {
                WalRecovery::Strict => return Err(bad(damage)),
                WalRecovery::PointInTime => break,
            }
        }

        // Persist the replayed writes as a table and start a fresh log, so we
        // never append after a torn tail.
        let new_id = || next_file.fetch_add(1, Relaxed);
        if !replayed.is_empty() {
            let id = new_id();
            let mut b = TableBuilder::new(&*fs, &table::path(&dir, id), &opts)?;
            let mut it = Arc::new(replayed).iter_from(b"");
            while let Some(e) = it.current() {
                b.add(e)?;
                it.advance()?;
            }
            b.finish()?;
            levels[0].push(open(id)?);
        }
        let log_id = new_id();
        Manifest {
            next_file: next_file.load(Relaxed),
            last_seq,
            first_log: log_id,
            levels: table_ids(&levels),
        }
        .store(&*fs, &dir)?;
        // The new log must not exist until the manifest has retired the old
        // ones: a second crash in between would leave a torn log with a
        // successor, which is indistinguishable from corruption.
        let log = fs.create(&log_path(&dir, log_id))?;
        fs.sync_dir(&dir)?;

        // Only now is it safe to drop logs and tables nobody refers to.
        let live: Vec<u64> = levels.iter().flatten().map(|t| t.id).collect();
        for n in &names {
            let dead_table = parse_id(n, ".sst").is_some_and(|id| !live.contains(&id));
            let dead_log = parse_id(n, ".wal").is_some_and(|id| id != log_id);
            if dead_table || dead_log || n == manifest::TEMP {
                match fs.remove(&dir.join(n)) {
                    // `store` has just renamed the temporary file away.
                    Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e.into()),
                    _ => {}
                }
            }
        }

        Ok(Self {
            state: RwLock::new(Arc::new(State {
                mem: Arc::new(MemTable::new(log_id)),
                imm: Vec::new(),
                levels,
            })),
            visible: AtomicU64::new(last_seq),
            next_file,
            queue: Mutex::default(),
            commit: Mutex::new(Commit {
                log,
                next_seq: last_seq + 1,
            }),
            manifest: Mutex::new(log_id),
            compacting: Mutex::new(vec![Vec::new(); LEVELS]),
            snapshots: Mutex::default(),
            control: Mutex::default(),
            changed: Condvar::new(),
            stopping: AtomicBool::new(false),
            cache,
            bloom_skips,
            counters: Counters::default(),
            _lock: dir_lock,
            dir,
            opts,
        })
    }

    // ---- writes ---------------------------------------------------------

    /// Group commit. The first writer to find no leader becomes one; the rest
    /// queue and park. A leader commits everything queued with a single sync,
    /// then hands over to the oldest writer that arrived meanwhile.
    ///
    /// Followers are handed their result directly. Having them take the
    /// `commit` lock to find it lets a busy leader starve them.
    fn write(&self, batch: WriteBatch) -> Result<()> {
        batch.validate()?;
        if batch.is_empty() {
            return Ok(());
        }
        let req = Arc::new(Request {
            batch: Mutex::new(batch),
            writer: thread::current(),
            lead: AtomicBool::new(false),
            result: OnceLock::new(),
        });
        let mut leading = {
            let mut q = lock(&self.queue);
            q.pending.push(req.clone());
            !std::mem::replace(&mut q.has_leader, true)
        };
        loop {
            if leading {
                self.lead_group();
            }
            if let Some(r) = req.result.get() {
                return r.clone().map_err(Error::ReadOnly);
            }
            thread::park();
            leading = req.lead.load(Acquire);
        }
    }

    fn lead_group(&self) {
        let mut commit = lock(&self.commit);
        let group = std::mem::take(&mut lock(&self.queue).pending);
        let r = self.check().and_then(|()| {
            // A panic here must not strand the followers.
            let work = AssertUnwindSafe(|| self.commit_group(&mut commit, &group));
            let r = catch_unwind(work).unwrap_or_else(|_| Err(panicked("commit")));
            self.poison_on_error(r)
        });
        drop(commit);
        let r = r.map_err(|e| match e {
            Error::ReadOnly(m) => m,
            e => e.to_string(),
        });
        for g in &group {
            let _ = g.result.set(r.clone());
            g.writer.unpark();
        }
        let mut q = lock(&self.queue);
        match q.pending.first() {
            Some(next) => {
                next.lead.store(true, Release);
                next.writer.unpark();
            }
            None => q.has_leader = false,
        }
    }

    fn commit_group(&self, commit: &mut Commit, group: &[Arc<Request>]) -> Result<()> {
        self.make_room(commit)?;
        let mut buf = Vec::new();
        let first = commit.next_seq;
        let mut seq = first;
        for g in group {
            let mut b = lock(&g.batch);
            wal::frame(&mut buf, b.seal(seq));
            seq += b.len() as u64;
            let n = b.encoded_len() as u64;
            self.counters.user_bytes.fetch_add(n, Relaxed);
        }
        commit.log.append(&buf)?;
        self.counters.wal_bytes.fetch_add(buf.len() as u64, Relaxed);
        if self.opts.sync == SyncMode::Always {
            self.sync_log(commit)?;
        }
        commit.next_seq = seq;
        let mem = self.state().mem.clone();
        let mut seqs = first..;
        for g in group {
            let b = lock(&g.batch);
            let ops = batch::decode(b.bytes()).into_iter().flat_map(|d| d.ops);
            for (op, seq) in ops.zip(&mut seqs) {
                mem.insert(seq, op);
            }
        }
        // Publish: readers now see all of the group, never part of a batch.
        self.visible.store(seq - 1, Release);
        Ok(())
    }

    fn sync_log(&self, commit: &mut Commit) -> Result<()> {
        commit.log.sync()?;
        self.counters.wal_syncs.fetch_add(1, Relaxed);
        Ok(())
    }

    /// Rotates a full memtable, first waiting if background work is behind.
    fn make_room(&self, commit: &mut Commit) -> Result<()> {
        if self.state().mem.bytes() < self.opts.memtable_bytes {
            return Ok(());
        }
        let mut ctl = lock(&self.control);
        let mut stalled = false;
        loop {
            if let Some(m) = &ctl.failure {
                return Err(Error::ReadOnly(m.clone()));
            }
            let s = self.state();
            if s.imm.len() < self.opts.max_immutable_memtables
                && s.levels[0].len() < self.opts.l0_stall_trigger
            {
                break;
            }
            if !std::mem::replace(&mut stalled, true) {
                self.counters.stalls.fetch_add(1, Relaxed);
            }
            ctl = self
                .changed
                .wait(ctl)
                .unwrap_or_else(PoisonError::into_inner);
        }
        drop(ctl);
        self.rotate(commit)
    }

    fn rotate(&self, commit: &mut Commit) -> Result<()> {
        // Sync before the successor exists: recovery relies on it.
        self.sync_log(commit)?;
        let id = self.new_file_id();
        commit.log = self.opts.fs.create(&log_path(&self.dir, id))?;
        self.opts.fs.sync_dir(&self.dir)?;
        self.update_state(|s| {
            let full = std::mem::replace(&mut s.mem, Arc::new(MemTable::new(id)));
            s.imm.push(full);
        });
        Ok(())
    }

    fn flush(&self) -> Result<()> {
        let last = {
            let mut c = lock(&self.commit);
            self.check()?;
            if !self.state().mem.is_empty() {
                self.poison_on_error(self.rotate(&mut c))?;
            }
            match self.state().imm.last() {
                Some(m) => m.wal_id,
                None => return Ok(()),
            }
        };
        let mut ctl = lock(&self.control);
        while self.state().imm.iter().any(|m| m.wal_id <= last) {
            if let Some(m) = &ctl.failure {
                return Err(Error::ReadOnly(m.clone()));
            }
            ctl = self
                .changed
                .wait(ctl)
                .unwrap_or_else(PoisonError::into_inner);
        }
        Ok(())
    }

    // ---- reads ----------------------------------------------------------

    /// The state must be loaded *before* the sequence number. The other way
    /// round, a flush and compaction in between could discard the version
    /// that the (by then stale) sequence number needs.
    fn view(&self, seq: Option<u64>) -> (Arc<State>, u64) {
        let state = self.state();
        (state, seq.unwrap_or_else(|| self.visible.load(Acquire)))
    }

    fn get(&self, key: &[u8], seq: Option<u64>) -> Result<Option<Vec<u8>>> {
        let (s, seq) = self.view(seq);
        for m in std::iter::once(&s.mem).chain(s.imm.iter().rev()) {
            if let Some(v) = m.get(key, seq) {
                return Ok(v);
            }
        }
        let hash = bloom::hash(key);
        for t in s.levels[0].iter().rev() {
            if let Some(v) = t.get(key, hash, seq)? {
                return Ok(v);
            }
        }
        for level in &s.levels[1..] {
            let i = level.partition_point(|t| &t.largest[..] < key);
            if let Some(t) = level.get(i) {
                if let Some(v) = t.get(key, hash, seq)? {
                    return Ok(v);
                }
            }
        }
        Ok(None)
    }

    fn range<'a>(&self, range: impl RangeBounds<&'a [u8]>, seq: Option<u64>) -> Result<Range> {
        let (s, seq) = self.view(seq);
        // The immediate successor of `k` in byte order is `k` + 0x00.
        let start = match range.start_bound() {
            Bound::Included(k) => k.to_vec(),
            Bound::Excluded(k) => [k, &[0][..]].concat(),
            Bound::Unbounded => Vec::new(),
        };
        let end = range.end_bound().map(|k| k.to_vec());
        let mut children: Vec<Box<dyn InternalIter>> = Vec::new();
        for m in std::iter::once(&s.mem).chain(&s.imm) {
            children.push(Box::new(m.iter_from(&start)));
        }
        for t in &s.levels[0] {
            children.push(Box::new(RunIter::seek(vec![t.clone()], &start)?));
        }
        for level in s.levels[1..].iter().filter(|l| !l.is_empty()) {
            children.push(Box::new(RunIter::seek(level.clone(), &start)?));
        }
        Ok(Range::new(MergeIter::new(children), seq, end))
    }

    // ---- background work ------------------------------------------------

    /// Runs `job` whenever `ready` says there is work, until shutdown.
    fn background(&self, ready: fn(&Inner) -> bool, job: fn(&Inner) -> Result<()>) {
        loop {
            let mut ctl = lock(&self.control);
            loop {
                if ctl.shutdown || ctl.failure.is_some() {
                    return;
                }
                if ready(self) {
                    break;
                }
                ctl = self
                    .changed
                    .wait(ctl)
                    .unwrap_or_else(PoisonError::into_inner);
            }
            drop(ctl);
            // A panic must not leave writers waiting for a thread that is gone.
            let run = catch_unwind(AssertUnwindSafe(|| job(self)));
            let r = run.unwrap_or_else(|_| Err(panicked("background work")));
            let _ = self.poison_on_error(r);
        }
    }

    fn flush_ready(&self) -> bool {
        !self.state().imm.is_empty()
    }

    fn compact_ready(&self) -> bool {
        let mut cursors = vec![Vec::new(); LEVELS];
        compaction::pick(&self.opts, &self.state().levels, &mut cursors).is_some()
    }

    /// Writes the oldest full memtable to L0 and retires its log.
    fn flush_oldest(&self) -> Result<()> {
        let state = self.state();
        let Some(mem) = state.imm.first() else {
            return Ok(());
        };
        let id = self.new_file_id();
        let mut b = self.table_builder(id)?;
        let mut it = mem.iter_from(b"");
        while let Some(e) = it.current() {
            b.add(e)?;
            it.advance()?;
        }
        let size = b.finish()?;
        let table = self.open_table(id)?;
        let next_log = state.imm.get(1).unwrap_or(&state.mem).wal_id;
        self.install(Some(next_log), |s| {
            s.imm.retain(|m| m.wal_id != mem.wal_id);
            s.levels[0].push(table);
        })?;
        self.counters.flushed_bytes.fetch_add(size, Relaxed);
        self.counters.flushes.fetch_add(1, Relaxed);
        self.opts.fs.remove(&log_path(&self.dir, mem.wal_id))?;
        Ok(())
    }

    fn compact_once(&self) -> Result<()> {
        let mut cursors = lock(&self.compacting);
        let state = self.state();
        match compaction::pick(&self.opts, &state.levels, &mut cursors) {
            Some(plan) => self.run_compaction(&plan),
            None => Ok(()),
        }
    }

    /// The caller must hold `compacting`.
    fn run_compaction(&self, plan: &Plan) -> Result<()> {
        // `plan` was made first, so everything in its inputs is <= `now`, and
        // any snapshot taken from here on reads at >= `now`.
        let readers = {
            let snaps = lock(&self.snapshots);
            let now = self.visible.load(Acquire);
            snaps.keys().copied().chain([now]).collect()
        };
        // Only compaction changes levels >= 1, so this view stays accurate.
        let state = self.state();
        let mut retain = Retention {
            readers,
            deeper: &state.levels[plan.output_level + 1..],
            key: None,
            newer_seq: 0,
        };
        let mut outputs: Vec<Arc<Table>> = Vec::new();
        let mut current: Option<(u64, TableBuilder)> = None;
        let mut written = 0;
        let mut finish = |(id, b): (u64, TableBuilder)| -> Result<()> {
            written += b.finish()?;
            outputs.push(self.open_table(id)?);
            Ok(())
        };
        let mut it = plan.iter()?;
        while let Some(e) = it.current() {
            if self.stopping.load(Relaxed) {
                // Nothing was installed; the next open sweeps partial outputs.
                return Ok(());
            }
            // Never split one key's versions across tables: lookups in L1 and
            // below consult a single table per level.
            let full = |c: &mut (u64, TableBuilder)| c.1.size() >= self.opts.table_bytes;
            if retain.is_new_key(&e) {
                if let Some(done) = current.take_if(full) {
                    finish(done)?;
                }
            }
            if retain.keep(&e) {
                if current.is_none() {
                    let id = self.new_file_id();
                    current = Some((id, self.table_builder(id)?));
                }
                if let Some((_, b)) = &mut current {
                    b.add(e)?;
                }
            }
            it.advance()?;
        }
        if let Some(done) = current {
            finish(done)?;
        }
        let dead: Vec<u64> = plan.inputs.iter().map(|(_, t)| t.id).collect();
        self.install(None, |s| {
            for level in &mut s.levels {
                level.retain(|t| !dead.contains(&t.id));
            }
            let out = &mut s.levels[plan.output_level];
            out.extend(outputs);
            out.sort_by(|a, b| a.smallest.cmp(&b.smallest));
        })?;
        plan.inputs.iter().for_each(|(_, t)| t.mark_obsolete());
        self.counters.compacted_bytes.fetch_add(written, Relaxed);
        self.counters.compactions.fetch_add(1, Relaxed);
        Ok(())
    }

    /// Makes a table-set change durable, then visible, in that order.
    fn install(&self, first_log: Option<u64>, edit: impl FnOnce(&mut State)) -> Result<()> {
        let mut log = lock(&self.manifest);
        // Rotation may push to `imm` concurrently, so take only `levels` and
        // the flushed memtable from the edited copy when publishing.
        let before = self.state();
        let mut next = (*before).clone();
        edit(&mut next);
        *log = first_log.unwrap_or(*log);
        Manifest {
            next_file: self.next_file.load(Relaxed),
            last_seq: self.visible.load(Acquire),
            first_log: *log,
            levels: table_ids(&next.levels),
        }
        .store(&*self.opts.fs, &self.dir)?;
        let flushed = before.imm.len() - next.imm.len();
        self.update_state(|s| {
            s.imm.drain(..flushed);
            s.levels = next.levels;
        });
        Ok(())
    }

    fn table_builder(&self, id: u64) -> Result<TableBuilder> {
        TableBuilder::new(&*self.opts.fs, &table::path(&self.dir, id), &self.opts)
    }

    fn open_table(&self, id: u64) -> Result<Arc<Table>> {
        let (cache, skips) = (self.cache.clone(), self.bloom_skips.clone());
        Table::open(self.opts.fs.clone(), &self.dir, id, cache, skips).map(Arc::new)
    }
}

fn table_ids(levels: &Levels) -> Vec<Vec<u64>> {
    let ids = |l: &Vec<Arc<Table>>| l.iter().map(|t| t.id).collect();
    levels.iter().map(ids).collect()
}

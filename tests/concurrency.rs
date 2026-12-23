//! Readers, writers and compaction running at once.
#![allow(missing_docs)]

use rust_kv::{
    fs::{DirLock, Fs, ReadableFile, SimFs, WritableFile},
    Db, Options, SyncMode, WriteBatch,
};
use std::{
    io,
    path::Path,
    sync::{
        atomic::{AtomicBool, Ordering::Relaxed},
        Arc,
    },
    thread,
    time::{Duration, Instant},
};

fn options() -> Options {
    Options {
        sync: SyncMode::Os,
        memtable_bytes: 16 << 10,
        level_base_bytes: 32 << 10,
        table_bytes: 8 << 10,
        block_size: 512,
        l0_compaction_trigger: 2,
        l0_stall_trigger: 4,
        ..Options::default()
    }
}

/// Transfers keep the total constant, so any torn or stale-mixed read shows.
#[test]
fn every_view_is_consistent_during_flush_and_compaction() {
    const ACCOUNTS: u64 = 50;
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open_with(dir.path(), options()).unwrap();
    let mut b = WriteBatch::new();
    (0..ACCOUNTS).for_each(|i| {
        b.put(format!("{i:03}"), 1000i64.to_le_bytes());
    });
    db.write(b).unwrap();
    let total = |r: rust_kv::Range| {
        let vals = r.map(|x| i64::from_le_bytes(x.unwrap().1.try_into().unwrap()));
        let v: Vec<_> = vals.collect();
        assert_eq!(v.len() as u64, ACCOUNTS);
        v.iter().sum::<i64>()
    };
    let done = AtomicBool::new(false);
    thread::scope(|s| {
        for _ in 0..4 {
            s.spawn(|| {
                let mut views = 0;
                while !done.load(Relaxed) || views == 0 {
                    assert_eq!(total(db.range(..).unwrap()), 50_000);
                    let snap = db.snapshot();
                    let first = snap.get("007").unwrap();
                    assert_eq!(total(snap.range(..).unwrap()), 50_000);
                    assert_eq!(snap.get("007").unwrap(), first);
                    views += 1;
                }
            });
        }
        // Point reads: a key that always exists must never look missing.
        s.spawn(|| {
            while !done.load(Relaxed) {
                assert!(db.get("013").unwrap().is_some());
            }
        });
        let start = Instant::now();
        let mut i = 0u64;
        while start.elapsed() < Duration::from_secs(3) {
            let (from, to) = (i * 7 % ACCOUNTS, (i * 13 + 1) % ACCOUNTS);
            i += 1;
            if from == to {
                continue;
            }
            let read = |k| {
                let v = db.get(format!("{k:03}")).unwrap().unwrap();
                i64::from_le_bytes(v.try_into().unwrap())
            };
            let mut b = WriteBatch::new();
            b.put(format!("{from:03}"), (read(from) - 1).to_le_bytes());
            b.put(format!("{to:03}"), (read(to) + 1).to_le_bytes());
            db.write(b).unwrap();
        }
        done.store(true, Relaxed);
    });
    let s = db.stats();
    assert!(s.flushes > 5 && s.compactions > 2, "too idle: {s:?}");
}

/// A disk whose syncs take a fixed, realistic time.
struct SlowSync(SimFs);
struct SlowFile(Box<dyn WritableFile>);

impl WritableFile for SlowFile {
    fn append(&mut self, data: &[u8]) -> io::Result<()> {
        self.0.append(data)
    }
    fn sync(&mut self) -> io::Result<()> {
        thread::sleep(Duration::from_millis(1));
        self.0.sync()
    }
}

impl Fs for SlowSync {
    fn create_dir_all(&self, p: &Path) -> io::Result<()> {
        self.0.create_dir_all(p)
    }
    fn create(&self, p: &Path) -> io::Result<Box<dyn WritableFile>> {
        Ok(Box::new(SlowFile(self.0.create(p)?)))
    }
    fn open(&self, p: &Path) -> io::Result<Box<dyn ReadableFile>> {
        self.0.open(p)
    }
    fn rename(&self, a: &Path, b: &Path) -> io::Result<()> {
        self.0.rename(a, b)
    }
    fn remove(&self, p: &Path) -> io::Result<()> {
        self.0.remove(p)
    }
    fn list(&self, p: &Path) -> io::Result<Vec<String>> {
        self.0.list(p)
    }
    fn sync_dir(&self, p: &Path) -> io::Result<()> {
        self.0.sync_dir(p)
    }
    fn lock(&self, p: &Path) -> io::Result<Box<dyn DirLock>> {
        self.0.lock(p)
    }
}

#[test]
fn concurrent_writers_lose_nothing_and_share_syncs() {
    let opts = Options {
        sync: SyncMode::Always,
        fs: Arc::new(SlowSync(SimFs::new())),
        ..options()
    };
    let (threads, each) = (16, 200);
    {
        let db = Db::open_with("/db", opts.clone()).unwrap();
        thread::scope(|s| {
            for t in 0..threads {
                let db = &db;
                s.spawn(move || {
                    for i in 0..each {
                        let k = format!("{t}-{i}");
                        let start = Instant::now();
                        db.put(&k, &k).unwrap();
                        let took = start.elapsed();
                        assert!(took < Duration::from_secs(1), "starved for {took:?}");
                        assert_eq!(db.get(&k).unwrap().unwrap(), k.as_bytes());
                    }
                });
            }
        });
        let s = db.stats();
        assert!(s.wal_syncs * 4 < threads * each, "poor grouping: {s:?}");
    }
    let db = Db::open_with("/db", opts).unwrap();
    assert_eq!(db.range(..).unwrap().count() as u64, threads * each);
}

/// A reader that picks its sequence number too early can have the version it
/// needs compacted away. Oversubscribing the CPU makes readers get preempted
/// inside that window.
#[test]
fn compaction_never_takes_a_version_from_under_a_reader() {
    let opts = Options {
        fs: Arc::new(SimFs::new()),
        ..options()
    };
    let db = Db::open_with("/db", opts).unwrap();
    db.put("k", "v").unwrap();
    let done = AtomicBool::new(false);
    let readers = 3 * thread::available_parallelism().map_or(8, usize::from);
    thread::scope(|s| {
        for _ in 0..readers {
            s.spawn(|| {
                while !done.load(Relaxed) {
                    assert!(db.get("k").unwrap().is_some(), "key vanished");
                }
            });
        }
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(3) {
            db.put("k", "v").unwrap();
            db.compact().unwrap();
        }
        done.store(true, Relaxed);
    });
}

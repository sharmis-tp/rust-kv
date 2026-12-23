//! Power loss, disk failure and media corruption on a simulated disk.
#![allow(missing_docs)]

use rust_kv::{
    fs::{Fs, SimFs},
    Db, Error, Options, SyncMode, WalRecovery, WriteBatch,
};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering::Relaxed},
        Arc,
    },
    thread,
};

type Model = BTreeMap<Vec<u8>, Vec<u8>>;
const WRITES: usize = 240;

fn options(fs: &SimFs, sync: SyncMode) -> Options {
    Options {
        sync,
        memtable_bytes: 1500,
        block_size: 128,
        level_base_bytes: 1024,
        table_bytes: 512,
        l0_compaction_trigger: 2,
        l0_stall_trigger: 3,
        fs: Arc::new(fs.clone()),
        ..Options::default()
    }
}

/// The `i`th write: a two-key batch, so a torn batch is detectable.
fn batch(i: usize) -> [(Vec<u8>, Option<Vec<u8>>); 2] {
    let k = i * 31 % 17;
    let v = (!i.is_multiple_of(5)).then(|| format!("value-{i}").into_bytes());
    [
        (format!("a{k}").into_bytes(), v.clone()),
        (format!("b{k}").into_bytes(), v),
    ]
}

/// `histories()[n]` is the expected content after exactly `n` writes.
fn histories() -> Vec<Model> {
    let mut m = Model::new();
    let mut all = vec![m.clone()];
    for i in 0..WRITES {
        for (k, v) in batch(i) {
            match v {
                Some(v) => m.insert(k, v),
                None => m.remove(&k),
            };
        }
        all.push(m.clone());
    }
    all
}

/// Runs the workload until it ends or the disk fails; returns acknowledged writes.
fn workload(fs: &SimFs, sync: SyncMode) -> usize {
    let Ok(db) = Db::open_with("/db", options(fs, sync)) else {
        return 0;
    };
    for i in 0..WRITES {
        let mut b = WriteBatch::new();
        for (k, v) in batch(i) {
            match v {
                Some(v) => b.put(k, v),
                None => b.delete(k),
            };
        }
        if db.write(b).is_err() {
            return i;
        }
    }
    WRITES
}

fn contents(db: &Db) -> Model {
    db.verify().unwrap();
    db.range(..).unwrap().map(Result::unwrap).collect()
}

/// Kills the disk after every possible number of operations, cuts the power,
/// and checks recovery. Returns how many crash points were tried.
fn crash_everywhere(sync: SyncMode, check: impl Fn(&Model, usize, &[Model], &str) + Sync) -> u64 {
    let histories = histories();
    let probe = SimFs::new();
    assert_eq!(workload(&probe, sync), WRITES);
    // Background scheduling varies the total between runs, so overshoot.
    let points = probe.ops() + 20;
    let next = AtomicU64::new(0);
    thread::scope(|s| {
        for _ in 0..8 {
            s.spawn(|| loop {
                let n = next.fetch_add(1, Relaxed);
                if n >= points {
                    break;
                }
                let fs = SimFs::new();
                fs.fail_after(n);
                let acked = workload(&fs, sync);
                for seed in 0..4 {
                    let what = format!("{sync:?}, failure after op {n}, seed {seed}");
                    let disk = fs.crash(seed);
                    // Half the time, lose power again part-way through recovery.
                    let disk = if seed % 2 == 1 {
                        disk.fail_after(n % 12);
                        drop(Db::open_with("/db", options(&disk, sync)));
                        disk.crash(seed)
                    } else {
                        disk
                    };
                    let db = Db::open_with("/db", options(&disk, sync))
                        .unwrap_or_else(|e| panic!("{what}: cannot reopen: {e}"));
                    check(&contents(&db), acked, &histories, &what);
                    db.put("after", "crash").unwrap();
                }
            });
        }
    });
    points
}

#[test]
fn synced_writes_survive_a_crash_at_every_io_operation() {
    let points = crash_everywhere(SyncMode::Always, |got, acked, hist, what| {
        // The write in flight may have landed or not; nothing else is allowed.
        let ok = *got == hist[acked] || hist.get(acked + 1).is_some_and(|h| got == h);
        assert!(ok, "{what}: {acked} writes acknowledged, but found {got:?}");
    });
    assert!(points > 400, "workload too small: {points}");
}

#[test]
fn unsynced_writes_recover_to_some_prefix() {
    crash_everywhere(SyncMode::Os, |got, acked, hist, what| {
        let end = (acked + 1).min(WRITES);
        assert!(hist[..=end].contains(got), "{what}: not a prefix: {got:?}");
    });
}

#[test]
fn a_disk_failure_stops_writes_but_not_reads() {
    let fs = SimFs::new();
    let db = Db::open_with("/db", options(&fs, SyncMode::Always)).unwrap();
    db.put("k", "v").unwrap();
    fs.fail_after(0);
    assert!(matches!(db.put("k", "lost"), Err(Error::ReadOnly(_))));
    assert!(matches!(db.put("x", "y"), Err(Error::ReadOnly(_))));
    assert!(matches!(db.flush(), Err(Error::ReadOnly(_))));
    assert_eq!(db.get("k").unwrap().unwrap(), b"v");
}

fn files(fs: &SimFs, ext: &str) -> Vec<PathBuf> {
    let names = fs.list(Path::new("/db")).unwrap();
    let hit = names.into_iter().filter(|n| n.ends_with(ext));
    hit.map(|n| Path::new("/db").join(n)).collect()
}

#[test]
fn table_corruption_is_reported_never_returned_as_data() {
    let fs = SimFs::new();
    let opts = options(&fs, SyncMode::Always);
    let db = Db::open_with("/db", opts.clone()).unwrap();
    (0..20).for_each(|i| db.put(format!("k{i:02}"), format!("v{i}")).unwrap());
    db.compact().unwrap();
    drop(db);
    let [table] = &files(&fs, ".sst")[..] else {
        panic!("expected one table")
    };
    let size = fs.open(table).unwrap().size().unwrap() as usize;
    for at in 0..size {
        fs.corrupt(table, at, 0x40);
        let r = Db::open_with("/db", opts.clone()).and_then(|db| {
            for i in 0..20 {
                // A read may fail, but must not lie.
                if let Ok(v) = db.get(format!("k{i:02}")) {
                    assert_eq!(v, Some(format!("v{i}").into_bytes()), "byte {at}");
                }
            }
            db.verify()
        });
        assert!(
            matches!(r, Err(Error::Corruption { .. })),
            "byte {at}: {r:?}"
        );
        fs.corrupt(table, at, 0x40);
    }
    Db::open_with("/db", opts).unwrap().verify().unwrap();
}

#[test]
fn log_corruption_is_refused_unless_told_otherwise() {
    let fs = SimFs::new();
    let mut opts = options(&fs, SyncMode::Always);
    opts.memtable_bytes = 1 << 20;
    let db = Db::open_with("/db", opts.clone()).unwrap();
    (0..10).for_each(|i| db.put(format!("k{i}"), "v").unwrap());
    drop(db);
    let log = files(&fs, ".wal").pop().unwrap();
    let size = fs.open(&log).unwrap().size().unwrap() as usize;
    fs.corrupt(&log, size / 2, 1);
    let r = Db::open_with("/db", opts.clone());
    assert!(matches!(r, Err(Error::Corruption { .. })));

    opts.wal_recovery = WalRecovery::PointInTime;
    let db = Db::open_with("/db", opts).unwrap();
    assert_eq!(contents(&db).len(), 5);
    db.put("new", "write").unwrap();
}

#[test]
fn a_lost_manifest_is_an_error_not_an_empty_database() {
    let fs = SimFs::new();
    let opts = options(&fs, SyncMode::Always);
    let db = Db::open_with("/db", opts.clone()).unwrap();
    db.put("k", "v").unwrap();
    db.flush().unwrap();
    drop(db);
    fs.remove(Path::new("/db/MANIFEST")).unwrap();
    assert!(matches!(
        Db::open_with("/db", opts),
        Err(Error::Corruption { .. })
    ));
    assert_eq!(files(&fs, ".sst").len(), 1, "evidence must be left intact");
}

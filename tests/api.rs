//! Behaviour of the public API on a real file system.
#![allow(missing_docs)]

use rust_kv::{Db, Error, Options, SyncMode, WriteBatch};
use std::ops::Bound;

fn small() -> Options {
    Options {
        sync: SyncMode::Os,
        memtable_bytes: 32 << 10,
        level_base_bytes: 64 << 10,
        table_bytes: 16 << 10,
        block_size: 512,
        ..Options::default()
    }
}

fn key(i: u32) -> String {
    format!("key{i:06}")
}

#[test]
fn put_get_delete_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = Db::open(dir.path()).unwrap();
        db.put("a", "1").unwrap();
        db.put("a", "2").unwrap();
        db.put("b", "").unwrap();
        db.put("", "empty key").unwrap();
        db.put("c", "3").unwrap();
        db.delete("c").unwrap();
        db.delete("never existed").unwrap();
    }
    let db = Db::open(dir.path()).unwrap();
    assert_eq!(db.get("a").unwrap().unwrap(), b"2");
    assert_eq!(db.get("b").unwrap().unwrap(), b"");
    assert_eq!(db.get("").unwrap().unwrap(), b"empty key");
    assert_eq!(db.get("c").unwrap(), None);
}

#[test]
fn range_bounds_are_respected() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path()).unwrap();
    for k in ["a", "b", "b\0", "c", "d"] {
        db.put(k, k).unwrap();
    }
    let keys = |lo, hi| -> Vec<String> {
        let r = db.range((lo, hi)).unwrap();
        r.map(|x| String::from_utf8(x.unwrap().0).unwrap())
            .collect()
    };
    let (b, c): (&[u8], &[u8]) = (b"b", b"c");
    use Bound::{Excluded, Included, Unbounded};
    assert_eq!(keys(Included(b), Excluded(c)), ["b", "b\0"]);
    assert_eq!(keys(Excluded(b), Included(c)), ["b\0", "c"]);
    assert_eq!(keys(Unbounded, Excluded(b)), ["a"]);
    assert_eq!(keys(Unbounded, Unbounded).len(), 5);
    assert!(keys(Included(c), Excluded(b)).is_empty());
}

#[test]
fn data_survives_flushes_compactions_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let n = 20_000;
    {
        let db = Db::open_with(dir.path(), small()).unwrap();
        for i in 0..n {
            db.put(key(i * 7919 % n), i.to_string()).unwrap();
        }
        for i in (0..n).step_by(3) {
            db.delete(key(i)).unwrap();
        }
        db.flush().unwrap();
        let s = db.stats();
        assert!(s.compactions > 0, "{s:?}");
    }
    let db = Db::open_with(dir.path(), small()).unwrap();
    db.verify().unwrap();
    for i in 0..n {
        assert_eq!(db.get(key(i)).unwrap().is_none(), i % 3 == 0, "{i}");
    }
    let live = db.range(..).unwrap().map(Result::unwrap).count();
    assert_eq!(live as u32, n - n.div_ceil(3));
}

#[test]
fn compaction_reclaims_space_once_snapshots_are_gone() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open_with(dir.path(), small()).unwrap();
    (0..2_000).for_each(|i| db.put(key(i), "old").unwrap());
    let snap = db.snapshot();
    (0..2_000).for_each(|i| db.delete(key(i)).unwrap());

    db.compact().unwrap();
    assert_eq!(db.range(..).unwrap().count(), 0);
    assert_eq!(snap.range(..).unwrap().count(), 2_000);
    assert_eq!(snap.get(key(5)).unwrap().unwrap(), b"old");

    // An iterator outlives both its snapshot and the files it reads.
    let iter = snap.range(..).unwrap();
    drop(snap);
    db.compact().unwrap();
    assert_eq!(iter.map(Result::unwrap).count(), 2_000);
    assert_eq!(db.stats().levels.iter().map(|l| l.0).sum::<usize>(), 0);
    let tables = std::fs::read_dir(dir.path()).unwrap().filter(|e| {
        let p = e.as_ref().unwrap().path();
        p.extension().is_some_and(|x| x == "sst")
    });
    assert_eq!(tables.count(), 0, "obsolete tables were not deleted");
}

#[test]
fn batches_apply_in_order() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let mut b = WriteBatch::new();
    b.put("k", "1")
        .delete("k")
        .put("k", "2")
        .put("j", "x")
        .delete("j");
    assert_eq!(b.len(), 5);
    db.write(b).unwrap();
    db.write(WriteBatch::new()).unwrap();
    assert_eq!(db.get("k").unwrap().unwrap(), b"2");
    assert_eq!(db.get("j").unwrap(), None);
}

#[test]
fn a_directory_can_be_open_only_once() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path()).unwrap();
    assert!(matches!(Db::open(dir.path()), Err(Error::Locked(_))));
    drop(db);
    Db::open(dir.path()).unwrap();
}

#[test]
fn oversized_keys_and_bad_options_are_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let r = db.put(vec![0; 70_000], "");
    assert!(matches!(r, Err(Error::InvalidArgument(_))));
    db.put("still", "works").unwrap();
    let opts = Options {
        max_immutable_memtables: 0,
        ..Options::default()
    };
    let r = Db::open_with(dir.path().join("x"), opts);
    assert!(matches!(r, Err(Error::InvalidArgument(_))));
}

#[test]
fn values_larger_than_blocks_and_memtables_work() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open_with(dir.path(), small()).unwrap();
    let big = vec![7u8; 1 << 20];
    (0..5).for_each(|i| db.put(key(i), &big).unwrap());
    db.compact().unwrap();
    (0..5).for_each(|i| assert_eq!(db.get(key(i)).unwrap().unwrap(), big));
}

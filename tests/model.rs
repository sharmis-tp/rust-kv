//! Random operation sequences, checked against a `BTreeMap`.
#![allow(missing_docs)]

use proptest::prelude::*;
use rust_kv::{fs::SimFs, Db, Options, Snapshot, WriteBatch};
use std::{collections::BTreeMap, ops::Bound, sync::Arc};

type Model = BTreeMap<Vec<u8>, Vec<u8>>;

#[derive(Debug, Clone)]
enum Op {
    Put(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
    Batch(Vec<(Vec<u8>, Option<Vec<u8>>)>),
    Range(Bound<Vec<u8>>, Bound<Vec<u8>>),
    Snapshot,
    DropSnapshot,
    Flush,
    Compact,
    Reopen,
}

fn key() -> impl Strategy<Value = Vec<u8>> {
    prop::collection::vec(0u8..4, 0..4)
}

fn value() -> impl Strategy<Value = Vec<u8>> {
    prop::collection::vec(any::<u8>(), 0..60)
}

fn bound() -> impl Strategy<Value = Bound<Vec<u8>>> {
    prop_oneof![
        key().prop_map(Bound::Included),
        key().prop_map(Bound::Excluded),
        Just(Bound::Unbounded),
    ]
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        20 => (key(), value()).prop_map(|(k, v)| Op::Put(k, v)),
        8 => key().prop_map(Op::Delete),
        4 => prop::collection::vec((key(), prop::option::of(value())), 1..6).prop_map(Op::Batch),
        4 => (bound(), bound()).prop_map(|(a, b)| Op::Range(a, b)),
        2 => Just(Op::Snapshot),
        1 => Just(Op::DropSnapshot),
        2 => Just(Op::Flush),
        1 => Just(Op::Compact),
        1 => Just(Op::Reopen),
    ]
}

fn options(fs: &SimFs) -> Options {
    Options {
        memtable_bytes: 2048,
        block_size: 64,
        level_base_bytes: 1024,
        table_bytes: 256,
        l0_compaction_trigger: 2,
        l0_stall_trigger: 4,
        block_cache_bytes: 16 << 10,
        fs: Arc::new(fs.clone()),
        ..Options::default()
    }
}

fn collect(r: rust_kv::Range) -> Vec<(Vec<u8>, Vec<u8>)> {
    r.map(Result::unwrap).collect()
}

fn pairs(m: &Model) -> Vec<(Vec<u8>, Vec<u8>)> {
    m.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
}

proptest! {
    #![proptest_config(ProptestConfig { failure_persistence: None, ..ProptestConfig::with_cases(400) })]
    #[test]
    fn behaves_like_a_btreemap(ops in prop::collection::vec(op(), 1..250)) {
        let fs = SimFs::new();
        let mut db = Db::open_with("/db", options(&fs)).unwrap();
        let mut model = Model::new();
        let mut snaps: Vec<(Snapshot, Model)> = Vec::new();
        for op in ops {
            match op {
                Op::Put(k, v) => {
                    db.put(&k, &v).unwrap();
                    model.insert(k, v);
                }
                Op::Delete(k) => {
                    db.delete(&k).unwrap();
                    model.remove(&k);
                }
                Op::Batch(ops) => {
                    let mut b = WriteBatch::new();
                    for (k, v) in ops {
                        match v {
                            Some(v) => { b.put(&k, &v); model.insert(k, v); }
                            None => { b.delete(&k); model.remove(&k); }
                        }
                    }
                    db.write(b).unwrap();
                }
                Op::Range(lo, hi) => {
                    let r = (lo.as_ref().map(|k| &k[..]), hi.as_ref().map(|k| &k[..]));
                    // BTreeMap panics on inverted ranges, so filter instead.
                    let want: Vec<_> = pairs(&model).into_iter()
                        .filter(|(k, _)| std::ops::RangeBounds::contains(&r, &&k[..])).collect();
                    prop_assert_eq!(collect(db.range(r).unwrap()), want);
                }
                Op::Snapshot => snaps.push((db.snapshot(), model.clone())),
                Op::DropSnapshot => { snaps.pop(); }
                Op::Flush => db.flush().unwrap(),
                Op::Compact => db.compact().unwrap(),
                Op::Reopen => {
                    snaps.clear();
                    drop(db);
                    db = Db::open_with("/db", options(&fs)).unwrap();
                }
            }
        }
        db.verify().unwrap();
        prop_assert_eq!(collect(db.range(..).unwrap()), pairs(&model));
        for (snap, model) in &snaps {
            prop_assert_eq!(collect(snap.range(..).unwrap()), pairs(model));
            for a in 0..4u8 {
                prop_assert_eq!(snap.get([a]).unwrap(), model.get(&[a][..]).cloned());
            }
        }
        for a in 0..4u8 { for b in 0..4u8 {
            prop_assert_eq!(db.get([a, b]).unwrap(), model.get(&[a, b][..]).cloned());
        }}
    }
}

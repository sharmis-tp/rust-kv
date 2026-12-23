use crate::{
    batch::Op,
    coding::cmp_internal,
    iter::{Entry, InternalIter},
    Result,
};
use crossbeam_skiplist::SkipMap;
use std::{
    cmp::Ordering,
    ops::Bound,
    sync::{
        atomic::{AtomicUsize, Ordering::Relaxed},
        Arc,
    },
};

#[derive(Clone, PartialEq, Eq)]
struct Key(Arc<[u8]>, u64);

impl Ord for Key {
    fn cmp(&self, o: &Self) -> Ordering {
        cmp_internal((&self.0, self.1), (&o.0, o.1))
    }
}
impl PartialOrd for Key {
    fn partial_cmp(&self, o: &Self) -> Option<Ordering> {
        Some(self.cmp(o))
    }
}

type Value = Option<Arc<[u8]>>;

/// Rough per-entry cost of the skip-list node and the two `Arc` headers.
const OVERHEAD: usize = 96;

/// Recent writes, readable without locks while the single writer inserts.
pub(crate) struct MemTable {
    map: SkipMap<Key, Value>,
    bytes: AtomicUsize,
    /// Log holding exactly this table's writes.
    pub wal_id: u64,
}

impl MemTable {
    pub fn new(wal_id: u64) -> Self {
        Self {
            map: SkipMap::new(),
            bytes: AtomicUsize::new(0),
            wal_id,
        }
    }

    pub fn insert(&self, seq: u64, (key, value): Op<'_>) {
        let size = key.len() + value.map_or(0, <[u8]>::len) + OVERHEAD;
        self.map.insert(Key(key.into(), seq), value.map(Arc::from));
        self.bytes.fetch_add(size, Relaxed);
    }

    /// Newest version at or below `seq`: `Some(None)` is a tombstone.
    pub fn get(&self, key: &[u8], seq: u64) -> Option<Option<Vec<u8>>> {
        let e = self
            .map
            .lower_bound(Bound::Included(&Key(key.into(), seq)))?;
        (*e.key().0 == *key).then(|| e.value().as_deref().map(<[u8]>::to_vec))
    }

    pub fn bytes(&self) -> usize {
        self.bytes.load(Relaxed)
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    pub fn iter_from(self: &Arc<Self>, key: &[u8]) -> MemIter {
        let mut it = MemIter {
            mem: self.clone(),
            cur: None,
        };
        it.seek(Bound::Included(&Key(key.into(), u64::MAX)));
        it
    }
}

/// Owns its table, so it re-seeks on each step instead of borrowing a node.
pub(crate) struct MemIter {
    mem: Arc<MemTable>,
    cur: Option<(Key, Value)>,
}

impl MemIter {
    fn seek(&mut self, b: Bound<&Key>) {
        let e = self.mem.map.lower_bound(b);
        self.cur = e.map(|e| (e.key().clone(), e.value().clone()));
    }
}

impl InternalIter for MemIter {
    fn current(&self) -> Option<Entry<'_>> {
        self.cur.as_ref().map(|(k, v)| Entry {
            key: &k.0,
            seq: k.1,
            value: v.as_deref(),
        })
    }
    fn advance(&mut self) -> Result<()> {
        if let Some((k, _)) = self.cur.take() {
            self.seek(Bound::Excluded(&k));
        }
        Ok(())
    }
}

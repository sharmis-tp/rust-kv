//! Sharded, byte-bounded LRU cache of decoded blocks.

use crate::block::Block;
use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        atomic::{AtomicU64, Ordering::Relaxed},
        Arc, Mutex, PoisonError,
    },
};

const SHARDS: usize = 16;
type Key = (u64, u32);

#[derive(Default)]
struct Shard {
    map: HashMap<Key, (Arc<Block>, u64)>,
    by_age: BTreeMap<u64, Key>,
    tick: u64,
    bytes: usize,
}

pub(crate) struct BlockCache {
    shards: Vec<Mutex<Shard>>,
    per_shard: usize,
    pub hits: AtomicU64,
    pub misses: AtomicU64,
}

impl BlockCache {
    pub fn new(capacity: usize) -> Self {
        Self {
            shards: (0..SHARDS).map(|_| Mutex::default()).collect(),
            per_shard: capacity / SHARDS,
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
        }
    }

    fn shard(&self, k: Key) -> std::sync::MutexGuard<'_, Shard> {
        let h = (k.0 ^ (u64::from(k.1) << 32)).wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 60;
        self.shards[h as usize]
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    pub fn get(&self, key: Key) -> Option<Arc<Block>> {
        let mut guard = self.shard(key);
        let s = &mut *guard;
        let Some((block, age)) = s.map.get_mut(&key) else {
            self.misses.fetch_add(1, Relaxed);
            return None;
        };
        s.tick += 1;
        s.by_age.remove(age);
        s.by_age.insert(s.tick, key);
        *age = s.tick;
        self.hits.fetch_add(1, Relaxed);
        Some(block.clone())
    }

    pub fn insert(&self, key: Key, block: Arc<Block>) {
        if block.size() > self.per_shard {
            return;
        }
        let mut guard = self.shard(key);
        let s = &mut *guard;
        s.tick += 1;
        s.bytes += block.size();
        if let Some((old, age)) = s.map.insert(key, (block, s.tick)) {
            s.bytes -= old.size();
            s.by_age.remove(&age);
        }
        s.by_age.insert(s.tick, key);
        while s.bytes > self.per_shard {
            let Some((_, victim)) = s.by_age.pop_first() else {
                break;
            };
            if let Some((b, _)) = s.map.remove(&victim) {
                s.bytes -= b.size();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::block::BlockBuilder;

    #[test]
    fn stays_within_its_budget_and_evicts_the_oldest() {
        let mut b = BlockBuilder::new(16);
        b.add(b"k", 1, Some(&[0; 1000]));
        let block = Arc::new(Block::decode(b.finish(), "t").unwrap());
        let cache = BlockCache::new(SHARDS * 5000);
        (0..1000).for_each(|i| cache.insert((1, i), block.clone()));
        for s in &cache.shards {
            let s = s.lock().unwrap();
            assert!(s.bytes <= 5000);
            assert_eq!(s.map.len(), s.by_age.len());
        }
        assert!(cache.get((1, 999)).is_some());
        assert!(cache.get((1, 0)).is_none());
    }
}

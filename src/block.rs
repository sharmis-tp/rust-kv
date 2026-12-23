//! Prefix-compressed sorted blocks.
//!
//! ```text
//! block := entry* | restart_offset:u32* | restart_count:u32 | crc:u32
//! entry := shared:varint | unshared:varint | value_len:varint | tag:u64 | key_suffix | value
//! tag   := seq << 1 | is_value
//! ```
//!
//! Every `interval` entries the key is stored in full (a restart point), so a
//! lookup binary-searches the restarts and then scans a few entries.

use crate::{
    coding::{cmp_internal, put_varint, Reader},
    iter::{Entry, InternalIter},
    Error, Result,
};
use std::{cmp::Ordering, sync::Arc};

pub(crate) struct BlockBuilder {
    buf: Vec<u8>,
    restarts: Vec<u32>,
    last_key: Vec<u8>,
    interval: usize,
    since_restart: usize,
}

impl BlockBuilder {
    pub fn new(interval: usize) -> Self {
        Self {
            buf: Vec::new(),
            restarts: Vec::new(),
            last_key: Vec::new(),
            interval,
            since_restart: 0,
        }
    }

    pub fn add(&mut self, key: &[u8], seq: u64, value: Option<&[u8]>) {
        let shared = if self.restarts.is_empty() || self.since_restart == self.interval {
            self.restarts.push(self.buf.len() as u32);
            self.since_restart = 0;
            0
        } else {
            let pairs = self.last_key.iter().zip(key);
            pairs.take_while(|(a, b)| a == b).count()
        };
        self.since_restart += 1;
        let v = value.unwrap_or_default();
        put_varint(&mut self.buf, shared as u64);
        put_varint(&mut self.buf, (key.len() - shared) as u64);
        put_varint(&mut self.buf, v.len() as u64);
        let tag = seq << 1 | u64::from(value.is_some());
        self.buf.extend_from_slice(&tag.to_le_bytes());
        self.buf.extend_from_slice(&key[shared..]);
        self.buf.extend_from_slice(v);
        self.last_key.truncate(shared);
        self.last_key.extend_from_slice(&key[shared..]);
    }

    pub fn size(&self) -> usize {
        self.buf.len()
    }

    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    /// Returns the encoded block and resets the builder.
    pub fn finish(&mut self) -> Vec<u8> {
        let mut out = std::mem::take(&mut self.buf);
        for r in &self.restarts {
            out.extend_from_slice(&r.to_le_bytes());
        }
        out.extend_from_slice(&(self.restarts.len() as u32).to_le_bytes());
        out.extend_from_slice(&crc32fast::hash(&out).to_le_bytes());
        self.restarts.clear();
        self.last_key.clear();
        out
    }
}

pub(crate) struct Block {
    data: Vec<u8>,
    entries_end: usize,
    restarts: Vec<u32>,
    file: Arc<str>,
}

impl Block {
    pub fn decode(data: Vec<u8>, file: impl Into<Arc<str>>) -> Result<Self> {
        let file = file.into();
        let bad = |d: &str| Error::corrupt(&*file, d);
        let body = data
            .len()
            .checked_sub(4)
            .ok_or_else(|| bad("short block"))?;
        let stored = Reader::new(&data[body..]).u32();
        if stored != Some(crc32fast::hash(&data[..body])) {
            return Err(bad("block checksum mismatch"));
        }
        let count_at = body.checked_sub(4).ok_or_else(|| bad("short block"))?;
        let count = Reader::new(&data[count_at..]).u32().unwrap_or(0) as usize;
        let entries_end = count
            .checked_mul(4)
            .and_then(|n| count_at.checked_sub(n))
            .ok_or_else(|| bad("bad restart count"))?;
        let mut r = Reader::new(&data[entries_end..count_at]);
        let restarts: Vec<u32> = std::iter::from_fn(|| r.u32()).collect();
        if restarts.iter().any(|o| *o as usize >= entries_end) {
            return Err(bad("restart out of range"));
        }
        Ok(Self {
            data,
            entries_end,
            restarts,
            file,
        })
    }

    pub fn size(&self) -> usize {
        self.data.len()
    }
}

pub(crate) struct BlockIter {
    block: Arc<Block>,
    next: usize,
    key: Vec<u8>,
    seq: u64,
    /// Byte range of the current value; `None` for a tombstone.
    value: Option<(usize, usize)>,
    valid: bool,
}

impl BlockIter {
    /// Positions at the first entry.
    pub fn new(block: Arc<Block>) -> Result<Self> {
        let mut it = Self {
            block,
            next: 0,
            key: Vec::new(),
            seq: 0,
            value: None,
            valid: false,
        };
        it.advance()?;
        Ok(it)
    }

    /// Positions at the first entry at or after `(key, seq)`.
    pub fn seek(block: Arc<Block>, key: &[u8], seq: u64) -> Result<Self> {
        let mut it = Self::new(block)?;
        let (mut lo, mut hi) = (0, it.block.restarts.len());
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            it.jump(mid)?;
            if cmp_internal((&it.key, it.seq), (key, seq)) == Ordering::Less {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        if !it.block.restarts.is_empty() {
            it.jump(lo.saturating_sub(1))?;
        }
        while it.valid && cmp_internal((&it.key, it.seq), (key, seq)) == Ordering::Less {
            it.advance()?;
        }
        Ok(it)
    }

    fn jump(&mut self, restart: usize) -> Result<()> {
        self.next = self.block.restarts[restart] as usize;
        self.key.clear();
        self.advance()
    }

    fn parse(&mut self) -> Option<()> {
        let mut r = Reader::new(&self.block.data[self.next..self.block.entries_end]);
        let (shared, unshared, vlen) = (r.len()?, r.len()?, r.len()?);
        let tag = r.u64()?;
        let suffix = r.take(unshared)?;
        let start = self.next + r.pos();
        r.take(vlen)?;
        if shared > self.key.len() {
            return None;
        }
        self.key.truncate(shared);
        self.key.extend_from_slice(suffix);
        self.seq = tag >> 1;
        self.value = (tag & 1 == 1).then_some((start, start + vlen));
        self.next += r.pos();
        Some(())
    }
}

impl InternalIter for BlockIter {
    fn current(&self) -> Option<Entry<'_>> {
        self.valid.then(|| Entry {
            key: &self.key,
            seq: self.seq,
            value: self.value.map(|(a, b)| &self.block.data[a..b]),
        })
    }

    fn advance(&mut self) -> Result<()> {
        self.valid = self.next < self.block.entries_end;
        if self.valid && self.parse().is_none() {
            self.valid = false;
            return Err(Error::corrupt(&*self.block.file, "malformed block entry"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use std::collections::BTreeMap;

    proptest! {
        #[test]
        fn seek_agrees_with_a_sorted_map(
            m in prop::collection::btree_map(
                prop::collection::vec(0u8..4, 0..6),
                prop::option::of(prop::collection::vec(any::<u8>(), 0..10)), 1..60),
            probe in prop::collection::vec(0u8..4, 0..6),
            interval in 1usize..20,
        ) {
            let m: BTreeMap<Vec<u8>, Option<Vec<u8>>> = m;
            let mut b = BlockBuilder::new(interval);
            for (k, v) in &m { b.add(k, 7, v.as_deref()); }
            let block = Arc::new(Block::decode(b.finish(), "t").unwrap());
            let mut it = BlockIter::seek(block, &probe, u64::MAX).unwrap();
            for (k, v) in m.range(probe..) {
                let e = it.current().unwrap();
                prop_assert_eq!((e.key, e.seq, e.value), (&k[..], 7, v.as_deref()));
                it.advance().unwrap();
            }
            prop_assert!(it.current().is_none());
        }

        /// Valid checksum, hostile contents: must error, not panic.
        #[test]
        fn malformed_blocks_never_panic(mut data: Vec<u8>, probe: Vec<u8>) {
            data.extend_from_slice(&crc32fast::hash(&data).to_le_bytes());
            if let Ok(b) = Block::decode(data, "t") {
                let b = Arc::new(b);
                let _ = BlockIter::seek(b.clone(), &probe, 0);
                if let Ok(mut it) = BlockIter::new(b) {
                    while it.current().is_some() && it.advance().is_ok() {}
                }
            }
        }
    }
}

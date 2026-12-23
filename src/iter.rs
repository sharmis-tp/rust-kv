use crate::{coding::cmp_internal, Result};
use std::{cmp::Ordering, ops::Bound};

/// One version of one key. `value` is `None` for a tombstone.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Entry<'a> {
    pub key: &'a [u8],
    pub seq: u64,
    pub value: Option<&'a [u8]>,
}

/// Iterates versions in internal order (key ascending, newest first).
pub(crate) trait InternalIter: Send {
    fn current(&self) -> Option<Entry<'_>>;
    fn advance(&mut self) -> Result<()>;
}

/// K-way merge. `k` is small (memtables + L0 files + one per level), so a
/// linear scan for the minimum beats maintaining a heap of borrowed keys.
pub(crate) struct MergeIter {
    children: Vec<Box<dyn InternalIter>>,
    min: Option<usize>,
}

impl MergeIter {
    pub fn new(children: Vec<Box<dyn InternalIter>>) -> Self {
        let mut it = Self {
            children,
            min: None,
        };
        it.find_min();
        it
    }

    fn find_min(&mut self) {
        let mut best: Option<(usize, Entry<'_>)> = None;
        for (i, c) in self.children.iter().enumerate() {
            let Some(e) = c.current() else { continue };
            if best
                .is_none_or(|(_, b)| cmp_internal((e.key, e.seq), (b.key, b.seq)) == Ordering::Less)
            {
                best = Some((i, e));
            }
        }
        self.min = best.map(|(i, _)| i);
    }
}

impl InternalIter for MergeIter {
    fn current(&self) -> Option<Entry<'_>> {
        self.children[self.min?].current()
    }
    fn advance(&mut self) -> Result<()> {
        if let Some(i) = self.min {
            self.children[i].advance()?;
            self.find_min();
        }
        Ok(())
    }
}

/// Iterator over live key-value pairs in ascending key order.
///
/// It observes the database exactly as it was when the iterator was created.
/// After yielding an error it ends.
pub struct Range {
    inner: MergeIter,
    seq: u64,
    end: Bound<Vec<u8>>,
    last_key: Option<Vec<u8>>,
    done: bool,
}

impl Range {
    pub(crate) fn new(inner: MergeIter, seq: u64, end: Bound<Vec<u8>>) -> Self {
        Self {
            inner,
            seq,
            end,
            last_key: None,
            done: false,
        }
    }

    fn step(&mut self) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
        while let Some(e) = self.inner.current() {
            let past_end = match &self.end {
                Bound::Included(b) => e.key > &b[..],
                Bound::Excluded(b) => e.key >= &b[..],
                Bound::Unbounded => false,
            };
            if past_end {
                break;
            }
            // Skip versions newer than our view and versions already shadowed.
            if e.seq > self.seq || self.last_key.as_deref() == Some(e.key) {
                self.inner.advance()?;
                continue;
            }
            let last = self.last_key.get_or_insert_default();
            last.clear();
            last.extend_from_slice(e.key);
            let found = e.value.map(|v| (e.key.to_vec(), v.to_vec()));
            self.inner.advance()?;
            if found.is_some() {
                return Ok(found);
            }
        }
        Ok(None)
    }
}

impl Iterator for Range {
    type Item = Result<(Vec<u8>, Vec<u8>)>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let item = self.step().transpose();
        self.done = !matches!(item, Some(Ok(_)));
        item
    }
}

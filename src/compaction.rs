//! Choosing what to compact, and which versions survive.

use crate::{
    iter::{Entry, InternalIter, MergeIter},
    table::{RunIter, Table},
    Options, Result, LEVELS,
};
use std::sync::Arc;

pub(crate) type Levels = Vec<Vec<Arc<Table>>>;

/// A planned merge of `inputs` into `output_level`.
pub(crate) struct Plan {
    pub inputs: Vec<(usize, Arc<Table>)>,
    pub output_level: usize,
}

pub(crate) fn level_target(opts: &Options, level: usize) -> u64 {
    opts.level_base_bytes
        .saturating_mul(10u64.saturating_pow(level as u32 - 1))
}

pub(crate) fn level_bytes(level: &[Arc<Table>]) -> u64 {
    level.iter().map(|t| t.size).sum()
}

fn overlapping(level: &[Arc<Table>], inputs: &[Arc<Table>]) -> Vec<Arc<Table>> {
    let lo = inputs.iter().map(|t| &t.smallest).min();
    let hi = inputs.iter().map(|t| &t.largest).max();
    let (Some(lo), Some(hi)) = (lo, hi) else {
        return Vec::new();
    };
    let hit = level.iter().filter(|t| t.overlaps(lo, hi));
    hit.cloned().collect()
}

/// Picks the level most over budget, if any. `cursors` rotates through each
/// level's key space so that work is spread evenly.
pub(crate) fn pick(opts: &Options, levels: &Levels, cursors: &mut [Vec<u8>]) -> Option<Plan> {
    let l0 = levels[0].len() as f64 / opts.l0_compaction_trigger as f64;
    let deeper = (1..LEVELS - 1).map(|l| {
        (
            l,
            level_bytes(&levels[l]) as f64 / level_target(opts, l) as f64,
        )
    });
    let (level, score) = std::iter::once((0, l0))
        .chain(deeper)
        .max_by(|a, b| a.1.total_cmp(&b.1))?;
    // Deeper levels compact when over target, not at it.
    if score < 1.0 || (level > 0 && score <= 1.0) {
        return None;
    }
    let upper = if level == 0 {
        // Always all of L0: leaving an older file behind while dropping a
        // tombstone from a newer one would resurrect deleted keys.
        levels[0].clone()
    } else {
        let l = &levels[level];
        let i = l.partition_point(|t| t.smallest <= cursors[level]) % l.len();
        cursors[level] = l[i].smallest.clone();
        vec![l[i].clone()]
    };
    let lower = overlapping(&levels[level + 1], &upper);
    let tag = |l| move |t| (l, t);
    Some(Plan {
        inputs: upper
            .into_iter()
            .map(tag(level))
            .chain(lower.into_iter().map(tag(level + 1)))
            .collect(),
        output_level: level + 1,
    })
}

/// Merges everything into the deepest level in use.
pub(crate) fn full(levels: &Levels) -> Option<Plan> {
    let deepest = levels.iter().rposition(|l| !l.is_empty())?;
    let inputs = levels.iter().enumerate();
    Some(Plan {
        inputs: inputs
            .flat_map(|(l, ts)| ts.iter().map(move |t| (l, t.clone())))
            .collect(),
        output_level: deepest.max(1),
    })
}

impl Plan {
    pub fn iter(&self) -> Result<MergeIter> {
        let mut children: Vec<Box<dyn InternalIter>> = Vec::new();
        for level in 0..LEVELS {
            let tables = self.inputs.iter().filter(|(l, _)| *l == level);
            let tables: Vec<_> = tables.map(|(_, t)| t.clone()).collect();
            if level == 0 {
                for t in tables {
                    children.push(Box::new(RunIter::seek(vec![t], b"")?));
                }
            } else if !tables.is_empty() {
                children.push(Box::new(RunIter::seek(tables, b"")?));
            }
        }
        Ok(MergeIter::new(children))
    }
}

/// Decides, version by version, what a merge may discard.
pub(crate) struct Retention<'a> {
    /// Sequence numbers someone may still read at, including "now".
    pub readers: Vec<u64>,
    /// Levels below the output, which may hold older versions.
    pub deeper: &'a [Vec<Arc<Table>>],
    pub key: Option<Vec<u8>>,
    pub newer_seq: u64,
}

impl Retention<'_> {
    pub fn is_new_key(&self, e: &Entry<'_>) -> bool {
        self.key.as_deref() != Some(e.key)
    }

    /// Entries must be offered in internal order.
    pub fn keep(&mut self, e: &Entry<'_>) -> bool {
        let newest = self.is_new_key(e);
        if newest {
            let k = self.key.get_or_insert_default();
            k.clear();
            k.extend_from_slice(e.key);
        }
        let newer = std::mem::replace(&mut self.newer_seq, e.seq);
        // A reader at `s` sees this version iff nothing newer is also <= s.
        let visible = newest || self.readers.iter().any(|s| e.seq <= *s && *s < newer);
        let obsolete_tombstone = e.value.is_none()
            && self.readers.iter().all(|s| e.seq <= *s)
            && !self
                .deeper
                .iter()
                .flatten()
                .any(|t| t.overlaps(e.key, e.key));
        visible && !obsolete_tombstone
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kept(readers: &[u64], versions: &[(u64, bool)]) -> Vec<u64> {
        let mut r = Retention {
            readers: readers.to_vec(),
            deeper: &[],
            key: None,
            newer_seq: 0,
        };
        let entry = |&(seq, live): &(u64, bool)| Entry {
            key: b"k",
            seq,
            value: live.then_some(&b"v"[..]),
        };
        let vs = versions.iter().map(entry);
        vs.filter(|e| r.keep(e)).map(|e| e.seq).collect()
    }

    #[test]
    fn keeps_exactly_what_readers_can_see() {
        let v = [(9, true), (7, true), (5, true), (3, true)];
        assert_eq!(kept(&[10], &v), [9]);
        assert_eq!(kept(&[10, 7], &v), [9, 7]);
        assert_eq!(kept(&[10, 6, 4], &v), [9, 5, 3]);
        assert_eq!(kept(&[10, 2], &v), [9]);
    }

    #[test]
    fn drops_tombstones_only_when_no_reader_is_older() {
        assert_eq!(kept(&[10], &[(9, false), (5, true)]), []);
        assert_eq!(kept(&[10, 6], &[(9, false), (5, true)]), [9, 5]);
    }
}

//! Write-ahead log framing.
//!
//! ```text
//! record := len:u32 | crc(len):u32 | crc(payload):u32 | payload
//! ```
//!
//! The length has its own checksum so that a record running past the end of
//! the file is known to be an interrupted append, not a damaged length that
//! would silently hide every record after it.

use crate::coding::Reader;

pub(crate) const HEADER: usize = 12;

pub(crate) fn frame(out: &mut Vec<u8>, payload: &[u8]) {
    let len = (payload.len() as u32).to_le_bytes();
    out.extend_from_slice(&len);
    out.extend_from_slice(&crc32fast::hash(&len).to_le_bytes());
    out.extend_from_slice(&crc32fast::hash(payload).to_le_bytes());
    out.extend_from_slice(payload);
}

/// How a log ends.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum End {
    Clean,
    /// The final append was cut short. Expected after a crash.
    Torn(usize),
    /// Damage that an interrupted append cannot explain.
    Corrupt(usize),
}

/// Splits a log into its valid leading records and says how it ended.
pub(crate) fn read(data: &[u8]) -> (Vec<&[u8]>, End) {
    let mut records = Vec::new();
    let mut at = 0;
    let zeros = |from: usize| data[from..].iter().all(|b| *b == 0);
    loop {
        let rest = &data[at..];
        if rest.is_empty() {
            return (records, End::Clean);
        }
        let mut r = Reader::new(rest);
        let (Some(len), Some(len_crc), Some(crc)) = (r.u32(), r.u32(), r.u32()) else {
            return (records, End::Torn(at));
        };
        if crc32fast::hash(&len.to_le_bytes()) != len_crc {
            let end = if zeros(at + HEADER) {
                End::Torn(at)
            } else {
                End::Corrupt(at)
            };
            return (records, end);
        }
        let Some(payload) = r.take(len as usize) else {
            return (records, End::Torn(at));
        };
        let next = at + HEADER + payload.len();
        if crc32fast::hash(payload) != crc {
            let end = if zeros(next) {
                End::Torn(at)
            } else {
                End::Corrupt(at)
            };
            return (records, end);
        }
        records.push(payload);
        at = next;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn log(records: &[Vec<u8>]) -> Vec<u8> {
        let mut out = Vec::new();
        records.iter().for_each(|r| frame(&mut out, r));
        out
    }

    proptest! {
        #[test]
        fn any_truncation_yields_a_prefix(
            recs in prop::collection::vec(prop::collection::vec(any::<u8>(), 0..40), 1..8),
            cut: prop::sample::Index,
            zero_fill: bool,
        ) {
            let full = log(&recs);
            let cut = cut.index(full.len());
            let mut data = full[..cut].to_vec();
            if zero_fill { data.resize(full.len(), 0); }
            let (got, end) = read(&data);
            prop_assert!(!matches!(end, End::Corrupt(_)));
            prop_assert!(got.len() <= recs.len());
            for (g, r) in got.iter().zip(&recs) { prop_assert_eq!(*g, &r[..]); }
        }

        #[test]
        fn a_flip_before_the_last_record_is_corruption(
            recs in prop::collection::vec(prop::collection::vec(1u8.., 1..40), 2..8),
            at: prop::sample::Index,
            bit in 0u8..8,
        ) {
            let mut data = log(&recs);
            let last = HEADER + recs.last().unwrap().len();
            let at = at.index(data.len() - last);
            data[at] ^= 1 << bit;
            prop_assert!(matches!(read(&data).1, End::Corrupt(_)));
        }

        #[test]
        fn arbitrary_bytes_never_panic(data: Vec<u8>) { read(&data); }
    }
}

//! Bloom filter with double hashing. The hash is part of the on-disk format.

pub(crate) fn hash(key: &[u8]) -> u64 {
    // FNV-1a followed by the MurmurHash3 finaliser.
    let mut h = 0xcbf2_9ce4_8422_2325u64;
    for b in key {
        h = (h ^ u64::from(*b)).wrapping_mul(0x0100_0000_01b3);
    }
    h = (h ^ (h >> 33)).wrapping_mul(0xff51_afd7_ed55_8ccd);
    h = (h ^ (h >> 33)).wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    h ^ (h >> 33)
}

fn probes(h: u64, k: u8, bits: u64) -> impl Iterator<Item = u64> {
    let step = h.rotate_left(32) | 1;
    (0..u64::from(k)).map(move |i| h.wrapping_add(i.wrapping_mul(step)) % bits)
}

/// Encodes a filter as `bits.. | k:u8`. Zero bits per key disables it.
pub(crate) fn build(hashes: &[u64], bits_per_key: usize) -> Vec<u8> {
    if bits_per_key == 0 || hashes.is_empty() {
        return Vec::new();
    }
    let k = ((bits_per_key as f64 * std::f64::consts::LN_2).round() as u8).clamp(1, 30);
    let bytes = (hashes.len() * bits_per_key).max(64).div_ceil(8);
    let mut out = vec![0u8; bytes + 1];
    out[bytes] = k;
    for h in hashes {
        for bit in probes(*h, k, bytes as u64 * 8) {
            out[(bit / 8) as usize] |= 1 << (bit % 8);
        }
    }
    out
}

pub(crate) fn may_contain(filter: &[u8], h: u64) -> bool {
    match filter {
        [] | [_] => true,
        [bits @ .., k] => probes(h, *k, bits.len() as u64 * 8)
            .all(|bit| bits[(bit / 8) as usize] & (1 << (bit % 8)) != 0),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_false_negatives_and_about_one_percent_false_positives() {
        let hashes: Vec<_> = (0..20_000u32).map(|i| hash(&i.to_be_bytes())).collect();
        let f = build(&hashes, 10);
        assert!(hashes.iter().all(|h| may_contain(&f, *h)));
        let fp = (20_000..120_000u32)
            .filter(|i| may_contain(&f, hash(&i.to_be_bytes())))
            .count();
        assert!(fp < 1_500, "{fp} false positives in 100000");
    }

    #[test]
    fn a_disabled_filter_matches_everything() {
        assert!(may_contain(&build(&[1, 2], 0), 99));
    }
}

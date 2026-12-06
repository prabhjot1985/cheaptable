//! Contiguous `u64` hash-range shard routing over `xxh3_64(PartitionKey)` (spec §4.1).

use xxhash_rust::xxh3::xxh3_64;

use crate::{CoreError, Result};

pub const MAX_SHARDS: u32 = 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShardRange {
    pub shard_id: u32,
    pub hash_start: u64,
    /// Inclusive.
    pub hash_end: u64,
}

impl ShardRange {
    pub fn contains(&self, h: u64) -> bool {
        h >= self.hash_start && h <= self.hash_end
    }
}

pub fn partition_hash(pk: &str) -> u64 {
    xxh3_64(pk.as_bytes())
}

/// Splits `[0, u64::MAX]` into `shard_count` contiguous, non-overlapping ranges.
pub fn split_ranges(shard_count: u32) -> Result<Vec<ShardRange>> {
    if shard_count == 0 || shard_count > MAX_SHARDS {
        return Err(CoreError::InvalidShardCount(shard_count));
    }
    let n = shard_count as u128;
    let space = u64::MAX as u128 + 1;
    Ok((0..n)
        .map(|i| ShardRange {
            shard_id: i as u32,
            hash_start: (space * i / n) as u64,
            hash_end: (space * (i + 1) / n - 1) as u64,
        })
        .collect())
}

/// Resolves the shard owning `pk` given a sorted, contiguous range map.
pub fn shard_for_key(ranges: &[ShardRange], pk: &str) -> Option<ShardRange> {
    let h = partition_hash(pk);
    let idx = ranges.partition_point(|r| r.hash_end < h);
    ranges.get(idx).copied().filter(|r| r.contains(h))
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn ranges_cover_full_space() {
        for n in [1u32, 2, 3, 6, 7, 1024] {
            let r = split_ranges(n).unwrap();
            assert_eq!(r.len(), n as usize);
            assert_eq!(r[0].hash_start, 0);
            assert_eq!(r.last().unwrap().hash_end, u64::MAX);
            for w in r.windows(2) {
                assert_eq!(w[0].hash_end + 1, w[1].hash_start);
            }
        }
    }

    #[test]
    fn rejects_bad_counts() {
        assert!(split_ranges(0).is_err());
        assert!(split_ranges(1025).is_err());
    }

    /// `(PartitionKey, xxh3_64, shard for 3 / 6 / 1024 shards)`. Hashes come from the
    /// reference C xxHash (`python xxhash.xxh3_64_intdigest`), so these pin both the
    /// hash and the range split; CI runs them on x86_64 (Linux) and aarch64 (macOS).
    const GOLDEN: [(&str, u64, [u32; 3]); 5] = [
        ("", 0x2d06800538d394c2, [0, 1, 180]),
        ("a", 0xe6c632b61e964e1f, [2, 5, 923]),
        ("tenant_1", 0x40b0aca1da0afa2e, [0, 1, 258]),
        ("user#42", 0x2c804a0ed36d6076, [0, 1, 178]),
        ("ünïcødé", 0x76ff80bbd5b8aa91, [1, 2, 475]),
    ];

    #[test]
    fn golden_routing_is_stable_across_platforms() {
        for (pk, hash, shards) in GOLDEN {
            assert_eq!(partition_hash(pk), hash, "hash of {pk:?}");
            for (n, want) in [3, 6, 1024].into_iter().zip(shards) {
                let ranges = split_ranges(n).unwrap();
                assert_eq!(
                    shard_for_key(&ranges, pk).unwrap().shard_id,
                    want,
                    "{pk:?} with {n} shards"
                );
            }
        }
    }

    #[test]
    fn long_key_hash_matches_reference() {
        // Exercises xxh3's >240-byte code path.
        assert_eq!(partition_hash(&"x".repeat(1000)), 0xc0a4877b962cba82);
    }

    proptest! {
        #[test]
        fn every_key_routes(pk in ".{1,64}", n in 1u32..=1024) {
            let r = split_ranges(n).unwrap();
            prop_assert!(shard_for_key(&r, &pk).is_some());
        }

        /// Binary search agrees with a linear scan, and every range is non-empty.
        #[test]
        fn routing_matches_linear_scan(h in any::<u64>(), n in 1u32..=1024) {
            let r = split_ranges(n).unwrap();
            prop_assert!(r.iter().all(|x| x.hash_start <= x.hash_end));
            let idx = r.partition_point(|x| x.hash_end < h);
            let linear = r.iter().position(|x| x.contains(h));
            prop_assert_eq!(Some(idx), linear);
        }
    }
}

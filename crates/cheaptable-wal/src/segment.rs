//! Ring-buffer segment naming: `wal_<start_lsn:020>.seg` (spec §10.1).

pub fn segment_file_name(start_lsn: u64) -> String {
    format!("wal_{start_lsn:020}.seg")
}

pub fn parse_segment_file_name(name: &str) -> Option<u64> {
    name.strip_prefix("wal_")?
        .strip_suffix(".seg")?
        .parse()
        .ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_and_sorts() {
        let a = segment_file_name(9);
        let b = segment_file_name(10);
        assert_eq!(a, "wal_00000000000000000009.seg");
        assert!(a < b);
        assert_eq!(parse_segment_file_name(&b), Some(10));
    }
}

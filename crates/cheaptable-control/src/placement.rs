//! AZ-aware weighted node placement (spec §4.2).
//!
//! TODO(M2): candidate filtering, HA triplet selection with primary-AZ
//! rotation and soft anti-affinity, Non-HA single-node selection.

#[derive(Debug, Clone)]
pub struct NodeLoad {
    pub node_id: String,
    pub az: String,
    pub primaries: u32,
    pub max_primaries: u32,
    pub total_shards: u32,
    pub max_shards: u32,
    pub nvme_used: u64,
    pub nvme_total: u64,
    /// Normalized IOPS EWMA in `[0, 1]`.
    pub iops_ewma_norm: f64,
}

fn ratio(a: f64, b: f64) -> f64 {
    if b <= 0.0 { 1.0 } else { a / b }
}

/// `0.40·primaries + 0.25·shards + 0.20·nvme + 0.15·iops` (lower is better).
pub fn score(n: &NodeLoad) -> f64 {
    0.40 * ratio(n.primaries as f64, n.max_primaries as f64)
        + 0.25 * ratio(n.total_shards as f64, n.max_shards as f64)
        + 0.20 * ratio(n.nvme_used as f64, n.nvme_total as f64)
        + 0.15 * n.iops_ewma_norm
}

/// Primary AZ index for shard `k` (spreads primaries across AZs).
pub fn primary_az_idx(table_seed: u64, k: u32, num_azs: usize) -> usize {
    ((table_seed + k as u64) % num_azs as u64) as usize
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn idle_node_scores_zero() {
        let n = NodeLoad {
            node_id: "n1".into(),
            az: "us-west-2a".into(),
            primaries: 0,
            max_primaries: 10,
            total_shards: 0,
            max_shards: 30,
            nvme_used: 0,
            nvme_total: 100,
            iops_ewma_norm: 0.0,
        };
        assert_eq!(score(&n), 0.0);
    }

    #[test]
    fn primaries_rotate_across_azs() {
        let azs: Vec<_> = (0..6).map(|k| primary_az_idx(7, k, 3)).collect();
        assert_eq!(azs, vec![1, 2, 0, 1, 2, 0]);
    }
}

//! AZ-aware weighted node placement (spec §4.2).
//!
//! 1. **Candidate filter:** live, `READY`, not draining, NVMe free above the
//!    watermark, below `max_shards`, and in the tenant's pool (`DEDICATED` tenants
//!    only on nodes dedicated to them, everyone else only on `SHARED` nodes). A
//!    primary also needs `primaries < max_primaries`.
//! 2. **Score** ([`score`], lower is better) plus a soft anti-affinity penalty per
//!    shard of the same table the node already holds (and, when picking a primary,
//!    per primary of that table it already runs).
//! 3. **HA triplets:** the primary AZ rotates as `azs[(seed + k) % azs.len()]`; the
//!    two backups go to the two other AZs whose best candidate scores lowest.
//! 4. **Non-HA:** rotate the target AZ the same way and take its best node.
//!
//! Loads are updated after every pick, so the shards of one table spread out.

use std::collections::{BTreeSet, HashMap, HashSet};

use cheaptable_meta::{DurabilityMode, Pool, TenantTier};

#[derive(Debug, Clone)]
pub struct NodeLoad {
    pub node_id: String,
    pub az: String,
    pub pool: Pool,
    pub dedicated_tenant_id: Option<String>,
    /// Alive, `READY` and not draining.
    pub schedulable: bool,
    pub primaries: u32,
    pub max_primaries: u32,
    pub total_shards: u32,
    pub max_shards: u32,
    pub nvme_used: u64,
    pub nvme_total: u64,
    /// Normalized IOPS EWMA in `[0, 1]` (0 until nodes report it).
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
    ((table_seed % num_azs as u64 + k as u64 % num_azs as u64) % num_azs as u64) as usize
}

/// Who may run a tenant's shards (spec §8.3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Isolation {
    Shared,
    Dedicated(String),
}

impl Isolation {
    pub fn for_tenant(tenant_id: &str, tier: TenantTier) -> Self {
        match tier {
            TenantTier::Shared => Isolation::Shared,
            TenantTier::Dedicated => Isolation::Dedicated(tenant_id.to_owned()),
        }
    }

    fn admits(&self, n: &NodeLoad) -> bool {
        match self {
            Isolation::Shared => n.pool == Pool::Shared,
            Isolation::Dedicated(t) => n.dedicated_tenant_id.as_deref() == Some(t.as_str()),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Policy {
    /// Minimum free NVMe as a fraction of total (spec: 15 %).
    pub min_free_ratio: f64,
    /// Added to a node's score per shard of the same table it already holds.
    pub affinity_penalty: f64,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            min_free_ratio: 0.15,
            affinity_penalty: 0.5,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Placement {
    pub primary: String,
    pub replicas: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PlacementError {
    #[error("HA tables need eligible nodes in 3 availability zones, found {found:?}")]
    NotEnoughAzs { found: Vec<String> },
    #[error("no eligible node for {what}")]
    NoCandidate { what: String },
}

/// Shards of the table being placed that a node already holds.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TableShare {
    pub copies: u32,
    pub primaries: u32,
}

/// Placement state for one decision: node loads plus each node's share of the
/// table being placed.
pub struct Placer<'a> {
    nodes: Vec<NodeLoad>,
    index: HashMap<String, usize>,
    iso: Isolation,
    policy: &'a Policy,
    table_counts: HashMap<String, TableShare>,
}

impl<'a> Placer<'a> {
    pub fn new(
        nodes: Vec<NodeLoad>,
        iso: Isolation,
        policy: &'a Policy,
        table_counts: HashMap<String, TableShare>,
    ) -> Self {
        let index = nodes
            .iter()
            .enumerate()
            .map(|(i, n)| (n.node_id.clone(), i))
            .collect();
        Self {
            nodes,
            index,
            iso,
            policy,
            table_counts,
        }
    }

    /// Switches to another table and tenant, keeping the node loads.
    pub fn retarget(&mut self, iso: Isolation, table_counts: HashMap<String, TableShare>) {
        self.iso = iso;
        self.table_counts = table_counts;
    }

    pub fn node(&self, id: &str) -> Option<&NodeLoad> {
        self.index.get(id).map(|&i| &self.nodes[i])
    }

    fn eligible(&self, n: &NodeLoad, as_primary: bool) -> bool {
        let nvme_ok = n.nvme_total == 0
            || (n.nvme_total.saturating_sub(n.nvme_used) as f64)
                >= self.policy.min_free_ratio * n.nvme_total as f64;
        n.schedulable
            && nvme_ok
            && n.total_shards < n.max_shards
            && (!as_primary || n.primaries < n.max_primaries)
            && self.iso.admits(n)
    }

    fn cost(&self, n: &NodeLoad, as_primary: bool) -> f64 {
        let share = self
            .table_counts
            .get(&n.node_id)
            .copied()
            .unwrap_or_default();
        let held = share.copies + if as_primary { share.primaries } else { 0 };
        score(n) + self.policy.affinity_penalty * held as f64
    }

    /// Lowest-cost eligible node matching `filter`; ties go to the smaller id.
    fn best(&self, as_primary: bool, filter: impl Fn(&NodeLoad) -> bool) -> Option<&NodeLoad> {
        self.nodes
            .iter()
            .filter(|n| self.eligible(n, as_primary) && filter(n))
            .min_by(|a, b| {
                self.cost(a, as_primary)
                    .total_cmp(&self.cost(b, as_primary))
                    .then_with(|| a.node_id.cmp(&b.node_id))
            })
    }

    /// Sorted AZs that have at least one eligible node.
    fn azs(&self, as_primary: bool) -> Vec<String> {
        self.nodes
            .iter()
            .filter(|n| self.eligible(n, as_primary))
            .map(|n| n.az.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    }

    /// Records a new assignment of `node_id` in the loads.
    pub fn add(&mut self, node_id: &str, primary: bool) {
        if let Some(&i) = self.index.get(node_id) {
            let n = &mut self.nodes[i];
            n.total_shards += 1;
            if primary {
                n.primaries += 1;
            }
        }
        let share = self.table_counts.entry(node_id.to_owned()).or_default();
        share.copies += 1;
        if primary {
            share.primaries += 1;
        }
    }

    /// Removes an assignment of `node_id` from the loads.
    pub fn remove(&mut self, node_id: &str, primary: bool) {
        if let Some(&i) = self.index.get(node_id) {
            let n = &mut self.nodes[i];
            n.total_shards = n.total_shards.saturating_sub(1);
            if primary {
                n.primaries = n.primaries.saturating_sub(1);
            }
        }
        if let Some(s) = self.table_counts.get_mut(node_id) {
            s.copies = s.copies.saturating_sub(1);
            if primary {
                s.primaries = s.primaries.saturating_sub(1);
            }
        }
    }

    /// Places `shard_count` shards of a new table. HA places every primary first
    /// and then the backups, so primaries spread evenly over nodes before backups
    /// fill in around them.
    pub fn place_table(
        &mut self,
        mode: DurabilityMode,
        table_seed: u64,
        shard_count: u32,
    ) -> Result<Vec<Placement>, PlacementError> {
        match mode {
            DurabilityMode::NonHaSingleNode => (0..shard_count)
                .map(|k| self.place_single(table_seed, k))
                .collect(),
            DurabilityMode::HaMultiAz => {
                let azs = self.azs(false);
                if azs.len() < 3 {
                    return Err(PlacementError::NotEnoughAzs { found: azs });
                }
                let primaries = (0..shard_count)
                    .map(|k| self.place_ha_primary(&azs, table_seed, k))
                    .collect::<Result<Vec<_>, _>>()?;
                primaries
                    .into_iter()
                    .enumerate()
                    .map(|(k, (primary, az))| {
                        let replicas = self.place_ha_backups(&azs, &az, k as u32)?;
                        Ok(Placement { primary, replicas })
                    })
                    .collect()
            }
        }
    }

    /// The primary AZ rotates; if it has no primary-eligible node, the next one.
    fn place_ha_primary(
        &mut self,
        azs: &[String],
        seed: u64,
        k: u32,
    ) -> Result<(String, String), PlacementError> {
        let start = primary_az_idx(seed, k, azs.len());
        let (primary, az) = (0..azs.len())
            .map(|i| &azs[(start + i) % azs.len()])
            .find_map(|az| {
                self.best(true, |n| &n.az == az)
                    .map(|n| (n.node_id.clone(), az.clone()))
            })
            .ok_or_else(|| PlacementError::NoCandidate {
                what: format!("the primary of shard {k}"),
            })?;
        self.add(&primary, true);
        Ok((primary, az))
    }

    /// The two other AZs whose best node costs least.
    fn place_ha_backups(
        &mut self,
        azs: &[String],
        primary_az: &str,
        k: u32,
    ) -> Result<Vec<String>, PlacementError> {
        let mut options: Vec<(f64, String, String)> = azs
            .iter()
            .filter(|az| *az != primary_az)
            .filter_map(|az| {
                self.best(false, |n| &n.az == az)
                    .map(|n| (self.cost(n, false), az.clone(), n.node_id.clone()))
            })
            .collect();
        options.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        if options.len() < 2 {
            return Err(PlacementError::NoCandidate {
                what: format!("the backups of shard {k}"),
            });
        }
        let replicas: Vec<String> = options.into_iter().take(2).map(|o| o.2).collect();
        for r in &replicas {
            self.add(r, false);
        }
        Ok(replicas)
    }

    fn place_single(&mut self, seed: u64, k: u32) -> Result<Placement, PlacementError> {
        let azs = self.azs(true);
        if azs.is_empty() {
            return Err(PlacementError::NoCandidate {
                what: format!("shard {k}"),
            });
        }
        let az = &azs[primary_az_idx(seed, k, azs.len())];
        let primary = self
            .best(true, |n| &n.az == az)
            .or_else(|| self.best(true, |_| true))
            .map(|n| n.node_id.clone())
            .ok_or_else(|| PlacementError::NoCandidate {
                what: format!("shard {k}"),
            })?;
        self.add(&primary, true);
        Ok(Placement {
            primary,
            replicas: vec![],
        })
    }

    /// A node to take over a member's role: not in `exclude`, not in an AZ from
    /// `avoid_azs`, preferably in `prefer_az`.
    pub fn replacement(
        &self,
        as_primary: bool,
        exclude: &HashSet<&str>,
        prefer_az: Option<&str>,
        avoid_azs: &HashSet<&str>,
    ) -> Option<String> {
        let ok = |n: &NodeLoad| {
            !exclude.contains(n.node_id.as_str()) && !avoid_azs.contains(n.az.as_str())
        };
        prefer_az
            .and_then(|az| self.best(as_primary, |n| ok(n) && n.az == az))
            .or_else(|| self.best(as_primary, ok))
            .map(|n| n.node_id.clone())
    }

    /// The lowest-cost primary-eligible node among `ids`.
    pub fn best_of(&self, ids: &[&str]) -> Option<String> {
        self.best(true, |n| ids.contains(&n.node_id.as_str()))
            .map(|n| n.node_id.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(id: &str, az: &str) -> NodeLoad {
        NodeLoad {
            node_id: id.into(),
            az: az.into(),
            pool: Pool::Shared,
            dedicated_tenant_id: None,
            schedulable: true,
            primaries: 0,
            max_primaries: 100,
            total_shards: 0,
            max_shards: 300,
            nvme_used: 0,
            nvme_total: 1000,
            iops_ewma_norm: 0.0,
        }
    }

    /// 6 nodes, 2 per AZ (the M2 local cluster).
    fn cluster() -> Vec<NodeLoad> {
        ["a", "b", "c"]
            .iter()
            .flat_map(|az| (1..=2).map(move |i| node(&format!("{az}{i}"), az)))
            .collect()
    }

    fn placer(nodes: Vec<NodeLoad>, policy: &Policy) -> Placer<'_> {
        Placer::new(nodes, Isolation::Shared, policy, HashMap::new())
    }

    #[test]
    fn idle_node_scores_zero() {
        assert_eq!(score(&node("n", "a")), 0.0);
    }

    #[test]
    fn primaries_rotate_across_azs() {
        let azs: Vec<_> = (0..6).map(|k| primary_az_idx(7, k, 3)).collect();
        assert_eq!(azs, vec![1, 2, 0, 1, 2, 0]);
        assert_eq!(primary_az_idx(u64::MAX, u32::MAX, 3), {
            ((u64::MAX as u128 + u32::MAX as u128) % 3) as usize
        });
    }

    #[test]
    fn ha_table_spans_three_azs_and_balances() {
        let policy = Policy::default();
        let mut p = placer(cluster(), &policy);
        let placed = p.place_table(DurabilityMode::HaMultiAz, 7, 6).unwrap();
        let az = |id: &str| p.node(id).unwrap().az.clone();
        let mut primaries_per_az: HashMap<String, u32> = HashMap::new();
        let mut per_node: HashMap<String, u32> = HashMap::new();
        for pl in &placed {
            let mut azs: Vec<_> = std::iter::once(&pl.primary)
                .chain(&pl.replicas)
                .map(|n| az(n))
                .collect();
            azs.sort();
            azs.dedup();
            assert_eq!(azs.len(), 3, "triplet {pl:?} not in 3 AZs");
            *primaries_per_az.entry(az(&pl.primary)).or_default() += 1;
            for n in std::iter::once(&pl.primary).chain(&pl.replicas) {
                *per_node.entry(n.clone()).or_default() += 1;
            }
        }
        assert!(
            primaries_per_az.values().all(|&c| c == 2),
            "{primaries_per_az:?}"
        );
        // 18 shard copies over 6 nodes: exactly 3 each.
        assert!(per_node.values().all(|&c| c == 3), "{per_node:?}");
        for i in 0..6 {
            let n = p
                .node(&format!("{}{}", ["a", "b", "c"][i / 2], i % 2 + 1))
                .unwrap();
            assert_eq!(n.primaries, 1, "{}", n.node_id);
        }
    }

    #[test]
    fn ha_needs_three_azs() {
        let policy = Policy::default();
        let nodes: Vec<_> = cluster().into_iter().filter(|n| n.az != "c").collect();
        let err = placer(nodes, &policy)
            .place_table(DurabilityMode::HaMultiAz, 0, 1)
            .unwrap_err();
        assert!(matches!(err, PlacementError::NotEnoughAzs { .. }));
    }

    #[test]
    fn non_ha_rotates_azs() {
        let policy = Policy::default();
        let mut p = placer(cluster(), &policy);
        let placed = p
            .place_table(DurabilityMode::NonHaSingleNode, 0, 3)
            .unwrap();
        let azs: Vec<_> = placed
            .iter()
            .map(|pl| p.node(&pl.primary).unwrap().az.clone())
            .collect();
        assert_eq!(azs, vec!["a", "b", "c"]);
        assert!(placed.iter().all(|pl| pl.replicas.is_empty()));
    }

    #[test]
    fn filters_candidates() {
        let policy = Policy::default();
        let mut nodes = cluster();
        nodes[0].schedulable = false; // a1 draining
        nodes[1].nvme_used = 900; // a2 above the watermark
        let mut p = placer(nodes.clone(), &policy);
        assert!(matches!(
            p.place_table(DurabilityMode::HaMultiAz, 0, 1),
            Err(PlacementError::NotEnoughAzs { .. })
        ));
        let placed = p
            .place_table(DurabilityMode::NonHaSingleNode, 0, 4)
            .unwrap();
        assert!(placed.iter().all(|pl| !pl.primary.starts_with('a')));

        // Full nodes and primary caps.
        nodes[1].nvme_used = 0;
        nodes[1].max_primaries = 0;
        let mut p = placer(nodes.clone(), &policy);
        let pl = p.place_table(DurabilityMode::HaMultiAz, 0, 3).unwrap();
        assert!(pl.iter().all(|pl| pl.primary != "a2"));
        assert!(pl.iter().any(|pl| pl.replicas.contains(&"a2".to_string())));
    }

    #[test]
    fn isolation() {
        let policy = Policy::default();
        let mut nodes = cluster();
        for n in nodes.iter_mut().filter(|n| n.node_id.ends_with('2')) {
            n.pool = Pool::Dedicated;
            n.dedicated_tenant_id = Some("big".into());
        }
        let mut p = Placer::new(
            nodes.clone(),
            Isolation::Dedicated("big".into()),
            &policy,
            HashMap::new(),
        );
        let pl = p.place_table(DurabilityMode::HaMultiAz, 0, 4).unwrap();
        assert!(
            pl.iter()
                .flat_map(|pl| std::iter::once(&pl.primary).chain(&pl.replicas))
                .all(|n| n.ends_with('2'))
        );
        let mut p = placer(nodes, &policy);
        let pl = p.place_table(DurabilityMode::HaMultiAz, 0, 4).unwrap();
        assert!(
            pl.iter()
                .flat_map(|pl| std::iter::once(&pl.primary).chain(&pl.replicas))
                .all(|n| n.ends_with('1'))
        );
    }

    #[test]
    fn anti_affinity_spreads_a_table() {
        // Node a1 is much emptier than a2, but already holds this table's shards.
        let policy = Policy::default();
        let mut nodes = cluster();
        nodes[1].total_shards = 30; // a2: 0.025 worse
        let counts = HashMap::from([(
            "a1".to_string(),
            TableShare {
                copies: 2,
                primaries: 0,
            },
        )]);
        let mut p = Placer::new(nodes, Isolation::Shared, &policy, counts);
        let pl = p
            .place_table(DurabilityMode::NonHaSingleNode, 0, 1)
            .unwrap();
        assert_eq!(pl[0].primary, "a2");
    }

    #[test]
    fn replacement_prefers_az_and_avoids_members() {
        let policy = Policy::default();
        let p = placer(cluster(), &policy);
        let exclude = HashSet::from(["a1", "b1", "c1"]);
        let avoid = HashSet::from(["b", "c"]);
        assert_eq!(
            p.replacement(false, &exclude, Some("a"), &avoid).as_deref(),
            Some("a2")
        );
        let exclude = HashSet::from(["a1", "a2", "b1", "c1"]);
        assert_eq!(p.replacement(false, &exclude, Some("a"), &avoid), None);
        let none = HashSet::new();
        assert_eq!(
            p.replacement(true, &HashSet::from(["a1"]), Some("a"), &none)
                .as_deref(),
            Some("a2")
        );
        assert_eq!(p.best_of(&["b2", "c1"]).as_deref(), Some("b2"));
    }
}

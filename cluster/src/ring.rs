use xxhash_rust::xxh3::xxh3_64;

pub fn key_hash(key: &[u8]) -> u64 {
    xxh3_64(key)
}

#[derive(Clone, Debug)]
pub struct Ring {
    nodes: Vec<String>,
    vnodes: usize,
    points: Vec<(u64, u32)>,
}

impl Ring {
    pub fn new(nodes: &[String], vnodes: usize) -> Result<Ring, String> {
        if vnodes == 0 {
            return Err("the number of virtual nodes >= 1".into());
        }
        let mut nodes = nodes.to_vec();
        nodes.sort();
        nodes.dedup();
        if nodes.is_empty() {
            return Err("a ring needs at least one node".into());
        }
        let mut points = Vec::with_capacity(nodes.len() * vnodes);
        for (idx, node) in nodes.iter().enumerate() {
            for i in 0..vnodes {
                points.push((xxh3_64(format!("{node}#{i}").as_bytes()), idx as u32));
            }
        }
        points.sort_unstable();
        Ok(Ring { nodes, vnodes, points })
    }


    pub fn owner(&self, key: &[u8]) -> &str {
        self.owner_of_hash(key_hash(key))
    }

    pub fn owner_of_hash(&self, h: u64) -> &str {
        let i = self.points.partition_point(|&(p, _)| p < h);
        let (_, idx) = self.points[if i == self.points.len() { 0 } else { i }];
        &self.nodes[idx as usize]
    }

    pub fn nodes(&self) -> &[String] {
        &self.nodes
    }

    pub fn vnodes(&self) -> usize {
        self.vnodes
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn nodes(n: usize) -> Vec<String> {
        (1..=n).map(|i| format!("127.0.0.1:{}", 7000 + i)).collect()
    }

    #[test]
    fn rejects_bad_configs() {
        assert!(Ring::new(&[], 10).is_err());
        assert!(Ring::new(&nodes(3), 0).is_err());
    }

    #[test]
    fn same_ring_regardless_of_node_order_or_duplicates() {
        let a = Ring::new(&nodes(3), 50).unwrap();
        let mut shuffled = nodes(3);
        shuffled.reverse();
        shuffled.push("127.0.0.1:7001".into());
        let b = Ring::new(&shuffled, 50).unwrap();
        assert_eq!(a.nodes(), b.nodes());
        for i in 0..2000 {
            let key = format!("key:{i}");
            assert_eq!(a.owner(key.as_bytes()), b.owner(key.as_bytes()));
        }
    }

    #[test]
    fn owner_is_always_a_member_and_the_ring_wraps() {
        let ring = Ring::new(&nodes(3), 10).unwrap();
        for i in 0..1000 {
            assert!(ring.nodes().iter().any(|n| n == ring.owner(format!("k{i}").as_bytes())));
        }
        assert_eq!(ring.owner_of_hash(u64::MAX), ring.owner_of_hash(0));
    }

    #[test]
    fn a_single_node_owns_everything() {
        let ring = Ring::new(&nodes(1), 1).unwrap();
        assert_eq!(ring.owner(b"anything"), "127.0.0.1:7001");
    }

    #[test]
    fn keys_spread_evenly_with_many_vnodes() {
        let ring = Ring::new(&nodes(3), 100).unwrap();
        let mut counts: HashMap<&str, usize> = HashMap::new();
        let total = 30_000;
        for i in 0..total {
            *counts.entry(ring.owner(format!("key:{i}").as_bytes())).or_default() += 1;
        }
        let avg = total as f64 / 3.0;
        let max = *counts.values().max().unwrap() as f64;
        assert_eq!(counts.len(), 3);
        assert!(max / avg < 1.3, "fullest node holds {:.2}x the average", max / avg);
    }

    #[test]
    fn adding_a_node_only_moves_keys_onto_it() {
        let before = Ring::new(&nodes(3), 100).unwrap();
        let after = Ring::new(&nodes(4), 100).unwrap();
        let new_node = "127.0.0.1:7004";
        let total = 30_000;
        let mut moved = 0;
        for i in 0..total {
            let key = format!("key:{i}");
            let (a, b) = (before.owner(key.as_bytes()), after.owner(key.as_bytes()));
            if a != b {
                moved += 1;
                assert_eq!(b, new_node, "a key moved between two old nodes");
            }
        }
        let frac = moved as f64 / total as f64;
        // The ideal is 1/4 of the keys.
        assert!((0.15..0.35).contains(&frac), "moved fraction {frac:.3}");
    }
}

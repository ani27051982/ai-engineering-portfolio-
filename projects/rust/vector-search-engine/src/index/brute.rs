// Author: Animesh Kumar Dubey

//! Exact (flat) index: the baseline the HNSW graph is measured against.

use super::IndexError;
use super::filter::{Filter, Metadata};
use super::hnsw::Hit;
use super::metric::Metric;

/// Stores vectors in a flat array and answers queries by scanning all of them.
#[derive(Debug, Clone)]
pub struct FlatIndex {
    dim: usize,
    metric: Metric,
    ids: Vec<String>,
    vectors: Vec<f32>,
    metadata: Vec<Metadata>,
}

impl FlatIndex {
    /// Creates an empty flat index.
    pub fn new(dim: usize, metric: Metric) -> Self {
        Self { dim, metric, ids: Vec::new(), vectors: Vec::new(), metadata: Vec::new() }
    }

    /// Number of vectors.
    pub fn len(&self) -> usize {
        self.ids.len()
    }

    /// True when empty.
    pub fn is_empty(&self) -> bool {
        self.ids.is_empty()
    }

    /// Appends a vector (no upsert semantics; the baseline is append only).
    pub fn add(&mut self, id: &str, vector: &[f32], metadata: Metadata) -> Result<(), IndexError> {
        if vector.len() != self.dim {
            return Err(IndexError::DimensionMismatch { expected: self.dim, got: vector.len() });
        }
        let mut v = vector.to_vec();
        self.metric.prepare(&mut v);
        self.ids.push(id.to_string());
        self.vectors.extend_from_slice(&v);
        self.metadata.push(metadata);
        Ok(())
    }

    /// The exact `k` nearest neighbours, ties broken by insertion order.
    pub fn search(&self, query: &[f32], k: usize, filter: Option<&Filter>) -> Result<Vec<Hit>, IndexError> {
        if query.len() != self.dim {
            return Err(IndexError::DimensionMismatch { expected: self.dim, got: query.len() });
        }
        let mut q = query.to_vec();
        self.metric.prepare(&mut q);
        let mut scored: Vec<(f32, usize)> = (0..self.ids.len())
            .filter(|&i| filter.is_none_or(|f| f.matches(&self.metadata[i])))
            .map(|i| (self.metric.distance(&q, &self.vectors[i * self.dim..(i + 1) * self.dim]), i))
            .collect();
        let k = k.min(scored.len());
        if k == 0 {
            return Ok(Vec::new());
        }
        scored.select_nth_unstable_by(k - 1, |a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
        scored.truncate(k);
        scored.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
        Ok(scored
            .into_iter()
            .map(|(d, i)| Hit {
                id: self.ids[i].clone(),
                score: self.metric.score(d),
                distance: self.metric.reported_distance(d),
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::index::hnsw::{Hnsw, HnswParams};
    use crate::index::rng::SplitMix64;
    use proptest::prelude::*;

    #[test]
    fn returns_sorted_exact_neighbours() {
        let mut f = FlatIndex::new(1, Metric::L2);
        for (i, x) in [5.0, 1.0, 3.0, 9.0].iter().enumerate() {
            f.add(&format!("p{i}"), &[*x], Metadata::new()).unwrap();
        }
        let hits = f.search(&[2.9], 3, None).unwrap();
        let ids: Vec<&str> = hits.iter().map(|h| h.id.as_str()).collect();
        assert_eq!(ids, vec!["p2", "p1", "p0"]);
        assert!((hits[0].distance - 0.1).abs() < 1e-5);
        assert!(f.search(&[1.0, 2.0], 1, None).is_err());
        assert!(FlatIndex::new(2, Metric::Dot).search(&[1.0, 1.0], 5, None).unwrap().is_empty());
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(24))]
        /// The HNSW index's own exact path and the flat baseline agree on any data.
        #[test]
        fn hnsw_exact_search_matches_flat_baseline(seed in any::<u64>(), n in 1usize..120, k in 1usize..15) {
            let mut r = SplitMix64::new(seed);
            let mut h = Hnsw::new(6, Metric::L2, HnswParams::default()).unwrap();
            let mut f = FlatIndex::new(6, Metric::L2);
            for i in 0..n {
                let v: Vec<f32> = (0..6).map(|_| r.gaussian() as f32).collect();
                h.insert(&format!("{i}"), &v, Metadata::new()).unwrap();
                f.add(&format!("{i}"), &v, Metadata::new()).unwrap();
            }
            let q: Vec<f32> = (0..6).map(|_| r.gaussian() as f32).collect();
            let a: Vec<String> = h.exact_search(&q, k, None).unwrap().into_iter().map(|x| x.id).collect();
            let b: Vec<String> = f.search(&q, k, None).unwrap().into_iter().map(|x| x.id).collect();
            prop_assert_eq!(a, b);
        }

        /// Whatever the operations, the graph keeps its invariants and never returns a
        /// deleted id, and the approximate results are a subset of the live ids.
        #[test]
        fn random_insert_delete_sequences_keep_invariants(seed in any::<u64>(), ops in 1usize..300) {
            let mut r = SplitMix64::new(seed);
            let mut h = Hnsw::new(4, Metric::Cosine, HnswParams { m: 4, ef_construction: 16, ef_search: 16, seed }).unwrap();
            let mut live = std::collections::HashSet::new();
            for _ in 0..ops {
                let id = format!("{}", r.below(60));
                if r.next_f64() < 0.7 {
                    let v: Vec<f32> = (0..4).map(|_| r.gaussian() as f32).collect();
                    h.insert(&id, &v, Metadata::new()).unwrap();
                    live.insert(id);
                } else {
                    prop_assert_eq!(h.delete(&id), live.remove(&id));
                }
            }
            prop_assert!(h.check_invariants().is_ok(), "{:?}", h.check_invariants());
            prop_assert_eq!(h.len(), live.len());
            let q = [0.5, -0.5, 0.25, 1.0];
            let out = h.search(&crate::index::hnsw::SearchRequest { vector: &q, k: 10, ef: None, filter: None }).unwrap();
            for hit in out.hits {
                prop_assert!(live.contains(&hit.id));
            }
            let rebuilt = h.rebuild();
            prop_assert!(rebuilt.check_invariants().is_ok());
            prop_assert_eq!(rebuilt.len(), live.len());
        }
    }
}

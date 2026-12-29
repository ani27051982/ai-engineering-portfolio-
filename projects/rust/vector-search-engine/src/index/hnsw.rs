// Author: Animesh Kumar Dubey

//! Hierarchical Navigable Small World graph (Malkov and Yashunin, 2016/2018), written
//! for this project rather than taken from a crate.
//!
//! * Layered graph: every node gets a random top layer `floor(-ln(U) * mL)` with
//!   `mL = 1 / ln(M)`; layer 0 holds every node and allows `2 * M` links, higher layers
//!   allow `M`.
//! * Insertion greedily descends from the entry point, then runs a beam search with
//!   `ef_construction` on each layer the node lives on and links it to neighbours chosen
//!   with the paper's heuristic (Algorithm 4, with pruned connections kept to fill up).
//! * Deletes are tombstones: the node stays in the graph as a stepping stone but never
//!   appears in results and is not chosen as a new neighbour. [`Hnsw::rebuild`] builds a
//!   fresh graph from the live nodes, which the engine runs when tombstones pile up.
//! * A graph search that finds fewer than `k` live nodes is answered by an exact scan.
//! * Filtered search estimates the filter's selectivity on a sample, widens `ef` by its
//!   inverse, and falls back to an exact scan of the matching vectors when few match or
//!   when the widened graph search would compute more distances than the scan
//!   (see [`FilterPolicy`]).
//!
//! The struct is not internally synchronised: the engine wraps it in a `RwLock`, so any
//! number of searches run in parallel and writes are exclusive.

use std::cell::RefCell;
use std::cmp::{Ordering, Reverse};
use std::collections::{BinaryHeap, HashMap};

use serde::{Deserialize, Serialize};

use super::IndexError;
use super::filter::{Filter, Metadata};
use super::metric::Metric;
use super::rng::SplitMix64;

/// Tunable parameters of the graph.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct HnswParams {
    /// Links per node on layers above 0 (layer 0 allows twice as many).
    pub m: usize,
    /// Beam width while inserting.
    pub ef_construction: usize,
    /// Default beam width while searching (a request can override it).
    pub ef_search: usize,
    /// Seed of the level generator, so a build is reproducible.
    pub seed: u64,
}

impl Default for HnswParams {
    fn default() -> Self {
        Self { m: 16, ef_construction: 200, ef_search: 64, seed: 0x5EED }
    }
}

impl HnswParams {
    /// Checks the parameters are in a sensible range.
    pub fn validate(&self) -> Result<(), IndexError> {
        if !(2..=128).contains(&self.m) {
            return Err(IndexError::InvalidParams(format!("m must be in 2..=128, got {}", self.m)));
        }
        if !(1..=4096).contains(&self.ef_construction) {
            return Err(IndexError::InvalidParams(format!(
                "ef_construction must be in 1..=4096, got {}",
                self.ef_construction
            )));
        }
        if !(1..=4096).contains(&self.ef_search) {
            return Err(IndexError::InvalidParams(format!("ef_search must be in 1..=4096, got {}", self.ef_search)));
        }
        Ok(())
    }
}

/// Knobs of filtered and tombstone-aware search.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FilterPolicy {
    /// Below this estimated number of matching live vectors, search scans them exactly.
    pub brute_force_below: usize,
    /// Upper bound of the widened `ef`.
    pub max_ef: usize,
    /// Number of nodes sampled to estimate a filter's selectivity.
    pub sample_size: usize,
    /// Cost of one filter check relative to one distance computation, used to compare
    /// a filtered graph search (about `ef * M` distances) with an exact scan (one
    /// filter check per live vector plus one distance per match).
    pub filter_check_cost: f64,
}

impl Default for FilterPolicy {
    fn default() -> Self {
        Self { brute_force_below: 512, max_ef: 2048, sample_size: 512, filter_check_cost: 0.1 }
    }
}

/// One search request against the index.
#[derive(Debug, Clone, Copy)]
pub struct SearchRequest<'a> {
    /// Query vector (not yet prepared; the index normalises it for cosine).
    pub vector: &'a [f32],
    /// Number of results.
    pub k: usize,
    /// Beam width; `None` uses the index default.
    pub ef: Option<usize>,
    /// Optional metadata filter.
    pub filter: Option<&'a Filter>,
}

/// One result.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Hit {
    /// External id of the vector.
    pub id: String,
    /// Similarity (higher is better), see [`Metric::score`].
    pub score: f32,
    /// Distance (lower is better), see [`Metric::reported_distance`].
    pub distance: f32,
}

/// How a search was executed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Strategy {
    /// Beam search over the graph.
    Hnsw,
    /// Exact scan of the live (and matching) vectors.
    BruteForce,
    /// The index has no live vectors.
    Empty,
}

impl Strategy {
    /// `hnsw`, `brute_force` or `empty`.
    pub fn as_str(self) -> &'static str {
        match self {
            Strategy::Hnsw => "hnsw",
            Strategy::BruteForce => "brute_force",
            Strategy::Empty => "empty",
        }
    }
}

/// Diagnostics of a search, returned to callers and exported as metrics.
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct SearchStats {
    /// Graph search or exact scan.
    pub strategy: Strategy,
    /// Beam width actually used (after widening for filters and tombstones).
    pub ef: usize,
    /// Distance evaluations on the bottom layer or in the scan (the few of the greedy
    /// descent through the upper layers are not counted).
    pub distance_computations: usize,
    /// Estimated share of live vectors that pass the filter (1.0 without a filter).
    pub selectivity: f64,
}

/// Results plus diagnostics.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct SearchOutcome {
    /// Up to `k` hits, closest first.
    pub hits: Vec<Hit>,
    /// How the search ran.
    pub stats: SearchStats,
}

/// A float that orders totally, for heaps.
#[derive(Debug, Clone, Copy, PartialEq)]
struct OrdF32(f32);
impl Eq for OrdF32 {}
impl PartialOrd for OrdF32 {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for OrdF32 {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.total_cmp(&other.0)
    }
}

/// Per-thread visited marks, reused across searches: a generation counter avoids
/// clearing the array between searches.
struct Visited {
    marks: Vec<u32>,
    generation: u32,
}

impl Visited {
    fn prepare(&mut self, n: usize) {
        if self.marks.len() < n {
            self.marks.resize(n, 0);
        }
        self.generation = self.generation.wrapping_add(1);
        if self.generation == 0 {
            self.marks.iter_mut().for_each(|m| *m = 0);
            self.generation = 1;
        }
    }

    /// Marks `i`; returns true when it was not marked before.
    #[inline]
    fn insert(&mut self, i: u32) -> bool {
        let slot = &mut self.marks[i as usize];
        if *slot == self.generation {
            false
        } else {
            *slot = self.generation;
            true
        }
    }
}

thread_local! {
    static VISITED: RefCell<Visited> = const { RefCell::new(Visited { marks: Vec::new(), generation: 0 }) };
}

/// The HNSW index. See the module documentation.
#[derive(Debug, Clone)]
pub struct Hnsw {
    pub(crate) params: HnswParams,
    pub(crate) dim: usize,
    pub(crate) metric: Metric,
    pub(crate) vectors: Vec<f32>,
    pub(crate) ids: Vec<String>,
    pub(crate) metadata: Vec<Metadata>,
    pub(crate) levels: Vec<u8>,
    /// `links[node][layer]` holds the neighbours of `node` on `layer`.
    pub(crate) links: Vec<Vec<Vec<u32>>>,
    pub(crate) deleted: Vec<bool>,
    pub(crate) deleted_count: usize,
    pub(crate) id_to_node: HashMap<String, u32>,
    pub(crate) entry: Option<u32>,
    pub(crate) max_level: usize,
    pub(crate) rng: SplitMix64,
    pub(crate) policy: FilterPolicy,
    /// Incremented on every insert or delete, so a background rebuild can tell whether
    /// the index changed while it was building.
    pub(crate) mutations: u64,
}

/// Highest layer a node can be assigned; with M >= 2 reaching it is astronomically rare.
const MAX_LAYER: usize = 31;

impl Hnsw {
    /// Creates an empty index.
    pub fn new(dim: usize, metric: Metric, params: HnswParams) -> Result<Self, IndexError> {
        params.validate()?;
        if !(1..=8192).contains(&dim) {
            return Err(IndexError::InvalidParams(format!("dimension must be in 1..=8192, got {dim}")));
        }
        Ok(Self {
            params,
            dim,
            metric,
            vectors: Vec::new(),
            ids: Vec::new(),
            metadata: Vec::new(),
            levels: Vec::new(),
            links: Vec::new(),
            deleted: Vec::new(),
            deleted_count: 0,
            id_to_node: HashMap::new(),
            entry: None,
            max_level: 0,
            rng: SplitMix64::new(params.seed),
            policy: FilterPolicy::default(),
            mutations: 0,
        })
    }

    /// Replaces the filtered-search policy.
    pub fn with_policy(mut self, policy: FilterPolicy) -> Self {
        self.policy = policy;
        self
    }

    /// The graph parameters.
    pub fn params(&self) -> HnswParams {
        self.params
    }

    /// Vector dimension.
    pub fn dim(&self) -> usize {
        self.dim
    }

    /// Distance metric.
    pub fn metric(&self) -> Metric {
        self.metric
    }

    /// Number of live (not deleted) vectors.
    pub fn len(&self) -> usize {
        self.ids.len() - self.deleted_count
    }

    /// True when there are no live vectors.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Number of nodes in the graph, tombstones included.
    pub fn node_count(&self) -> usize {
        self.ids.len()
    }

    /// Number of tombstoned nodes.
    pub fn deleted_count(&self) -> usize {
        self.deleted_count
    }

    /// Share of graph nodes that are tombstones.
    pub fn tombstone_ratio(&self) -> f64 {
        if self.ids.is_empty() { 0.0 } else { self.deleted_count as f64 / self.ids.len() as f64 }
    }

    /// Mutation counter (inserts plus deletes since creation or load).
    pub fn mutations(&self) -> u64 {
        self.mutations
    }

    /// Highest layer in use.
    pub fn max_level(&self) -> usize {
        self.max_level
    }

    /// True when a live vector with this id exists.
    pub fn contains(&self, id: &str) -> bool {
        self.id_to_node.contains_key(id)
    }

    /// The stored (prepared) vector and metadata of a live id.
    pub fn get(&self, id: &str) -> Option<(&[f32], &Metadata)> {
        let node = *self.id_to_node.get(id)? as usize;
        Some((self.vector(node), &self.metadata[node]))
    }

    /// Ids of all live vectors, in insertion order.
    pub fn live_ids(&self) -> impl Iterator<Item = &str> {
        self.ids.iter().zip(&self.deleted).filter(|(_, d)| !**d).map(|(id, _)| id.as_str())
    }

    /// Approximate heap memory used by vectors, links, ids and metadata, in bytes.
    pub fn memory_bytes(&self) -> usize {
        let vectors = self.vectors.capacity() * 4;
        let links: usize = self
            .links
            .iter()
            .map(|layers| {
                std::mem::size_of::<Vec<Vec<u32>>>()
                    + layers.iter().map(|l| std::mem::size_of::<Vec<u32>>() + l.capacity() * 4).sum::<usize>()
            })
            .sum();
        let ids: usize = self.ids.iter().map(|s| s.capacity() + std::mem::size_of::<String>()).sum();
        // id_to_node: key copy plus value plus about one word of table overhead per slot
        let map: usize = self.id_to_node.keys().map(|k| k.capacity() + std::mem::size_of::<String>() + 12).sum();
        let meta: usize = self
            .metadata
            .iter()
            .map(|m| {
                std::mem::size_of::<Metadata>()
                    + if m.is_empty() { 0 } else { serde_json::to_vec(m).map(|v| v.len() * 2).unwrap_or(0) }
            })
            .sum();
        vectors + links + ids + map + meta + self.levels.capacity() + self.deleted.capacity()
    }

    #[inline]
    fn vector(&self, node: usize) -> &[f32] {
        &self.vectors[node * self.dim..(node + 1) * self.dim]
    }

    #[inline]
    fn dist_to(&self, q: &[f32], node: u32) -> f32 {
        self.metric.distance(q, self.vector(node as usize))
    }

    #[inline]
    fn dist_nodes(&self, a: u32, b: u32) -> f32 {
        self.metric.distance(self.vector(a as usize), self.vector(b as usize))
    }

    fn max_links(&self, layer: usize) -> usize {
        if layer == 0 { self.params.m * 2 } else { self.params.m }
    }

    fn random_level(&mut self) -> usize {
        let ml = 1.0 / (self.params.m as f64).ln();
        let u = self.rng.next_f64().max(f64::MIN_POSITIVE);
        ((-u.ln() * ml).floor() as usize).min(MAX_LAYER)
    }

    fn check_vector(&self, v: &[f32]) -> Result<(), IndexError> {
        if v.len() != self.dim {
            return Err(IndexError::DimensionMismatch { expected: self.dim, got: v.len() });
        }
        if v.iter().any(|x| !x.is_finite()) {
            return Err(IndexError::NonFinite);
        }
        Ok(())
    }

    /// Inserts or replaces a vector. Replacing tombstones the old node and adds a new one.
    pub fn insert(&mut self, id: &str, vector: &[f32], metadata: Metadata) -> Result<(), IndexError> {
        if id.is_empty() {
            return Err(IndexError::EmptyId);
        }
        self.check_vector(vector)?;
        if self.ids.len() >= u32::MAX as usize - 1 {
            return Err(IndexError::InvalidParams("index is full".into()));
        }
        self.delete(id);
        if self.is_empty() {
            self.drop_tombstones();
        }
        let mut q = vector.to_vec();
        self.metric.prepare(&mut q);

        let node = self.ids.len() as u32;
        let level = self.random_level();
        self.vectors.extend_from_slice(&q);
        self.ids.push(id.to_string());
        self.metadata.push(metadata);
        self.levels.push(level as u8);
        self.links.push(vec![Vec::new(); level + 1]);
        self.deleted.push(false);
        self.id_to_node.insert(id.to_string(), node);
        self.mutations += 1;

        let Some(entry) = self.entry else {
            self.entry = Some(node);
            self.max_level = level;
            return Ok(());
        };

        VISITED.with(|cell| {
            let mut visited = cell.borrow_mut();
            let mut ep = (self.dist_to(&q, entry), entry);
            // Greedy descent through the layers above the new node's top layer.
            for layer in ((level + 1)..=self.max_level).rev() {
                ep = self.greedy_closest(&q, ep, layer);
            }
            let mut eps = vec![ep];
            for layer in (0..=level.min(self.max_level)).rev() {
                let ef = self.params.ef_construction;
                visited.prepare(self.ids.len());
                let live = |n: u32| !self.deleted[n as usize] && n != node;
                let mut found = self.search_layer(&q, &eps, ef, layer, &live, &mut visited, &mut 0);
                if found.is_empty() {
                    // Every node reachable on this layer is a tombstone. Link to those: a
                    // node without links could never be found again.
                    visited.prepare(self.ids.len());
                    found = self.search_layer(&q, &eps, ef, layer, &|n| n != node, &mut visited, &mut 0);
                }
                let neighbours = self.select_neighbours(&found, self.params.m);
                self.links[node as usize][layer] = neighbours.iter().map(|&(_, n)| n).collect();
                for &(_, nb) in &neighbours {
                    self.link_back(nb, node, layer);
                }
                eps = found;
            }
        });

        if level > self.max_level {
            self.max_level = level;
            self.entry = Some(node);
        }
        Ok(())
    }

    /// Empties a graph in which every node is a tombstone. New nodes link to live nodes
    /// only, so the first one after such a state must become the entry point.
    fn drop_tombstones(&mut self) {
        self.vectors.clear();
        self.ids.clear();
        self.metadata.clear();
        self.levels.clear();
        self.links.clear();
        self.deleted.clear();
        self.deleted_count = 0;
        self.entry = None;
        self.max_level = 0;
    }

    /// Adds `node` to `nb`'s links on `layer`, shrinking with the heuristic when full. A
    /// tombstone never keeps a new node out: around a document that is replaced again and
    /// again its old versions would fill every list, and nothing would lead to the new one.
    fn link_back(&mut self, nb: u32, node: u32, layer: usize) {
        let max = self.max_links(layer);
        let current = &self.links[nb as usize][layer];
        if current.len() < max {
            self.links[nb as usize][layer].push(node);
            return;
        }
        let mut candidates: Vec<(f32, u32)> =
            current.iter().chain(std::iter::once(&node)).map(|&c| (self.dist_nodes(nb, c), c)).collect();
        candidates.sort_by(|a, b| a.0.total_cmp(&b.0));
        let mut kept = self.select_neighbours(&candidates, max);
        if kept.iter().all(|&(_, n)| n != node) {
            // The new node takes the place of the closest tombstone, whose role it can play.
            let to_node = |&(_, n): &(f32, u32)| self.dist_nodes(node, n);
            let tombstones = (0..kept.len()).filter(|&i| self.deleted[kept[i].1 as usize]);
            if let Some(i) = tombstones.min_by(|&a, &b| to_node(&kept[a]).total_cmp(&to_node(&kept[b]))) {
                kept[i].1 = node;
            }
        }
        self.links[nb as usize][layer] = kept.into_iter().map(|(_, n)| n).collect();
    }

    /// The paper's neighbour selection heuristic: walk candidates from the closest and
    /// keep one only if it is closer to the base than to every neighbour kept so far,
    /// which spreads links over directions; then fill up with the pruned ones. A neighbour
    /// that is a copy of the base (every other node is equally far from both) stands in
    /// nobody's way: otherwise copies would link to copies only and become an island.
    /// `candidates` must be sorted by distance to the base, ascending.
    fn select_neighbours(&self, candidates: &[(f32, u32)], m: usize) -> Vec<(f32, u32)> {
        if candidates.len() <= m {
            return candidates.to_vec();
        }
        let mut selected: Vec<(f32, u32)> = Vec::with_capacity(m);
        let mut pruned: Vec<(f32, u32)> = Vec::new();
        for &(d, c) in candidates {
            if selected.len() >= m {
                break;
            }
            let spread = |&(ds, s): &(f32, u32)| {
                let to_selected = self.dist_nodes(c, s);
                to_selected > d || (to_selected == d && ds < d)
            };
            if selected.iter().all(spread) {
                selected.push((d, c));
            } else {
                pruned.push((d, c));
            }
        }
        for p in pruned {
            if selected.len() >= m {
                break;
            }
            selected.push(p);
        }
        selected
    }

    /// Greedy walk on one layer to the closest node reachable from `ep`.
    fn greedy_closest(&self, q: &[f32], mut ep: (f32, u32), layer: usize) -> (f32, u32) {
        loop {
            let mut changed = false;
            for &nb in &self.links[ep.1 as usize][layer] {
                let d = self.dist_to(q, nb);
                if d < ep.0 {
                    ep = (d, nb);
                    changed = true;
                }
            }
            if !changed {
                return ep;
            }
        }
    }

    /// Beam search on one layer (Algorithm 2). Every reachable node is a stepping stone;
    /// only nodes for which `accept` holds enter the result set. Returns up to `ef`
    /// accepted nodes sorted by distance.
    #[allow(clippy::too_many_arguments)]
    fn search_layer(
        &self,
        q: &[f32],
        eps: &[(f32, u32)],
        ef: usize,
        layer: usize,
        accept: &dyn Fn(u32) -> bool,
        visited: &mut Visited,
        computations: &mut usize,
    ) -> Vec<(f32, u32)> {
        let mut candidates: BinaryHeap<Reverse<(OrdF32, u32)>> = BinaryHeap::new();
        let mut results: BinaryHeap<(OrdF32, u32)> = BinaryHeap::new();
        for &(d, n) in eps {
            if visited.insert(n) {
                candidates.push(Reverse((OrdF32(d), n)));
                if accept(n) {
                    results.push((OrdF32(d), n));
                }
            }
        }
        while let Some(Reverse((OrdF32(d), c))) = candidates.pop() {
            if results.len() >= ef {
                if let Some(&(OrdF32(worst), _)) = results.peek() {
                    if d > worst {
                        break;
                    }
                }
            }
            for &nb in &self.links[c as usize][layer] {
                if !visited.insert(nb) {
                    continue;
                }
                let dn = self.dist_to(q, nb);
                *computations += 1;
                let worst = results.peek().map(|&(OrdF32(w), _)| w).unwrap_or(f32::INFINITY);
                if results.len() < ef || dn < worst {
                    candidates.push(Reverse((OrdF32(dn), nb)));
                    if accept(nb) {
                        results.push((OrdF32(dn), nb));
                        if results.len() > ef {
                            results.pop();
                        }
                    }
                }
            }
        }
        let mut out: Vec<(f32, u32)> = results.into_iter().map(|(OrdF32(d), n)| (d, n)).collect();
        out.sort_by(|a, b| a.0.total_cmp(&b.0));
        out
    }

    /// Tombstones a vector. Returns false when the id is unknown.
    pub fn delete(&mut self, id: &str) -> bool {
        match self.id_to_node.remove(id) {
            Some(node) => {
                self.deleted[node as usize] = true;
                self.deleted_count += 1;
                self.mutations += 1;
                true
            }
            None => false,
        }
    }

    /// Estimates the share of live vectors that pass `filter` from an evenly strided
    /// sample of up to `policy.sample_size` nodes.
    fn estimate_selectivity(&self, filter: &Filter) -> f64 {
        let n = self.ids.len();
        let step = (n / self.policy.sample_size.max(1)).max(1);
        let (mut seen, mut matched) = (0usize, 0usize);
        let mut i = 0;
        while i < n {
            if !self.deleted[i] {
                seen += 1;
                if filter.matches(&self.metadata[i]) {
                    matched += 1;
                }
            }
            i += step;
        }
        if seen == 0 { 0.0 } else { matched as f64 / seen as f64 }
    }

    /// Approximate k nearest neighbours.
    pub fn search(&self, req: &SearchRequest<'_>) -> Result<SearchOutcome, IndexError> {
        self.check_vector(req.vector)?;
        let k = req.k.max(1);
        let base_ef = req.ef.unwrap_or(self.params.ef_search).max(k);
        let live = self.len();
        if live == 0 {
            return Ok(SearchOutcome {
                hits: Vec::new(),
                stats: SearchStats {
                    strategy: Strategy::Empty,
                    ef: base_ef,
                    distance_computations: 0,
                    selectivity: 0.0,
                },
            });
        }
        let mut q = req.vector.to_vec();
        self.metric.prepare(&mut q);

        let selectivity = req.filter.map(|f| self.estimate_selectivity(f)).unwrap_or(1.0);
        let expected_matches = selectivity * live as f64;
        // Widen the beam so that, after tombstones and the filter remove candidates,
        // roughly `base_ef` acceptable ones are still found.
        let live_share = live as f64 / self.ids.len() as f64;
        let widen = 1.0 / (selectivity * live_share).max(1e-9);
        let ef = ((base_ef as f64 * widen).ceil() as usize).clamp(base_ef, self.policy.max_ef.max(base_ef));
        if req.filter.is_some() {
            let graph_cost = (ef * self.params.m) as f64;
            let scan_cost = expected_matches + live as f64 * self.policy.filter_check_cost;
            if expected_matches < self.policy.brute_force_below as f64 || graph_cost > scan_cost {
                return Ok(self.scan(&q, k, req.filter, selectivity, base_ef));
            }
        }

        let entry = self.entry.ok_or(IndexError::Corrupt("entry point missing".into()))?;
        let mut computations = 0usize;
        let hits = VISITED.with(|cell| {
            let mut visited = cell.borrow_mut();
            let mut ep = (self.dist_to(&q, entry), entry);
            for layer in (1..=self.max_level).rev() {
                ep = self.greedy_closest(&q, ep, layer);
            }
            visited.prepare(self.ids.len());
            let accept =
                |n: u32| !self.deleted[n as usize] && req.filter.is_none_or(|f| f.matches(&self.metadata[n as usize]));
            self.search_layer(&q, &[ep], ef, 0, &accept, &mut visited, &mut computations)
        });
        if hits.len() < k.min(live) {
            // Links are directed and pruned, so a live node can become unreachable. Too few
            // hits mean that, or a filter that matches less than estimated: scan instead.
            let mut out = self.scan(&q, k, req.filter, selectivity, ef);
            out.stats.distance_computations += computations;
            return Ok(out);
        }
        Ok(SearchOutcome {
            hits: hits.into_iter().take(k).map(|(d, n)| self.hit(d, n)).collect(),
            stats: SearchStats { strategy: Strategy::Hnsw, ef, distance_computations: computations, selectivity },
        })
    }

    /// Exact k nearest neighbours over the live vectors (optionally filtered).
    pub fn exact_search(&self, vector: &[f32], k: usize, filter: Option<&Filter>) -> Result<Vec<Hit>, IndexError> {
        self.check_vector(vector)?;
        let mut q = vector.to_vec();
        self.metric.prepare(&mut q);
        Ok(self.scan(&q, k.max(1), filter, 1.0, 0).hits)
    }

    fn scan(&self, q: &[f32], k: usize, filter: Option<&Filter>, selectivity: f64, ef: usize) -> SearchOutcome {
        let mut heap: BinaryHeap<(OrdF32, u32)> = BinaryHeap::with_capacity(k + 1);
        let mut computations = 0;
        for n in 0..self.ids.len() {
            if self.deleted[n] || filter.is_some_and(|f| !f.matches(&self.metadata[n])) {
                continue;
            }
            let d = self.dist_to(q, n as u32);
            computations += 1;
            if heap.len() < k {
                heap.push((OrdF32(d), n as u32));
            } else if let Some(&(OrdF32(worst), _)) = heap.peek() {
                if d < worst {
                    heap.pop();
                    heap.push((OrdF32(d), n as u32));
                }
            }
        }
        let mut found: Vec<(f32, u32)> = heap.into_iter().map(|(OrdF32(d), n)| (d, n)).collect();
        found.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
        SearchOutcome {
            hits: found.into_iter().map(|(d, n)| self.hit(d, n)).collect(),
            stats: SearchStats { strategy: Strategy::BruteForce, ef, distance_computations: computations, selectivity },
        }
    }

    fn hit(&self, d: f32, node: u32) -> Hit {
        Hit {
            id: self.ids[node as usize].clone(),
            score: self.metric.score(d),
            distance: self.metric.reported_distance(d),
        }
    }

    /// Metadata of a live id.
    pub fn metadata(&self, id: &str) -> Option<&Metadata> {
        self.id_to_node.get(id).map(|&n| &self.metadata[n as usize])
    }

    /// Builds a new graph from the live vectors only (compaction). The level generator
    /// continues from the current state, so the result is deterministic.
    pub fn rebuild(&self) -> Hnsw {
        let mut fresh = Hnsw {
            params: self.params,
            dim: self.dim,
            metric: self.metric,
            vectors: Vec::with_capacity(self.len() * self.dim),
            ids: Vec::with_capacity(self.len()),
            metadata: Vec::with_capacity(self.len()),
            levels: Vec::with_capacity(self.len()),
            links: Vec::with_capacity(self.len()),
            deleted: Vec::with_capacity(self.len()),
            deleted_count: 0,
            id_to_node: HashMap::with_capacity(self.len()),
            entry: None,
            max_level: 0,
            rng: SplitMix64::new(self.rng.state() ^ 0xA5A5_A5A5),
            policy: self.policy,
            mutations: 0,
        };
        for n in 0..self.ids.len() {
            if self.deleted[n] {
                continue;
            }
            // Vectors are already prepared (normalised); preparing again is a no-op.
            let v = self.vector(n).to_vec();
            fresh
                .insert(&self.ids[n], &v, self.metadata[n].clone())
                .expect("a vector that was valid on insert stays valid");
        }
        fresh
    }

    /// Checks the graph's structural invariants; used by tests and after loading a
    /// snapshot. Returns a description of the first violation.
    pub fn check_invariants(&self) -> Result<(), String> {
        let n = self.ids.len();
        if self.vectors.len() != n * self.dim {
            return Err("vector storage length mismatch".into());
        }
        if [self.metadata.len(), self.levels.len(), self.links.len(), self.deleted.len()].iter().any(|&l| l != n) {
            return Err("per-node arrays have different lengths".into());
        }
        let deleted = self.deleted.iter().filter(|d| **d).count();
        if deleted != self.deleted_count {
            return Err(format!("deleted_count {} but {} tombstones", self.deleted_count, deleted));
        }
        if self.id_to_node.len() != n - deleted {
            return Err("id map size does not match live nodes".into());
        }
        for (id, &node) in &self.id_to_node {
            if node as usize >= n || self.deleted[node as usize] || &self.ids[node as usize] != id {
                return Err(format!("id map entry {id:?} is wrong"));
            }
        }
        match self.entry {
            None if n > 0 => return Err("no entry point".into()),
            Some(e) if e as usize >= n || self.levels[e as usize] as usize != self.max_level => {
                return Err("entry point is not on the top layer".into());
            }
            _ => {}
        }
        for (node, layers) in self.links.iter().enumerate() {
            if layers.len() != self.levels[node] as usize + 1 {
                return Err(format!("node {node} has {} layers, level {}", layers.len(), self.levels[node]));
            }
            for (layer, nbs) in layers.iter().enumerate() {
                if nbs.len() > self.max_links(layer) {
                    return Err(format!("node {node} has {} links on layer {layer}", nbs.len()));
                }
                for &nb in nbs {
                    if nb as usize >= n || nb as usize == node {
                        return Err(format!("node {node} has invalid link {nb}"));
                    }
                    if (self.levels[nb as usize] as usize) < layer {
                        return Err(format!("node {node} links to {nb} on layer {layer} above its level"));
                    }
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn random_vectors(n: usize, dim: usize, seed: u64) -> Vec<Vec<f32>> {
        let mut r = SplitMix64::new(seed);
        (0..n).map(|_| (0..dim).map(|_| r.gaussian() as f32).collect()).collect()
    }

    fn build(vectors: &[Vec<f32>], metric: Metric, params: HnswParams) -> Hnsw {
        let mut h = Hnsw::new(vectors[0].len(), metric, params).unwrap();
        for (i, v) in vectors.iter().enumerate() {
            let meta = json!({"group": i % 10, "even": i % 2 == 0}).as_object().cloned().unwrap();
            h.insert(&format!("v{i}"), v, meta).unwrap();
        }
        h
    }

    fn recall(h: &Hnsw, queries: &[Vec<f32>], k: usize, ef: usize, filter: Option<&Filter>) -> f64 {
        let mut found = 0;
        for q in queries {
            let exact: Vec<String> = h.exact_search(q, k, filter).unwrap().into_iter().map(|h| h.id).collect();
            let approx = h.search(&SearchRequest { vector: q, k, ef: Some(ef), filter }).unwrap();
            found += approx.hits.iter().filter(|hit| exact.contains(&hit.id)).count();
        }
        found as f64 / (queries.len() * k) as f64
    }

    #[test]
    fn copies_of_a_vector_do_not_become_an_island() {
        // As boilerplate texts do: 30 vectors with 60 copies each.
        let distinct = random_vectors(30, 16, 5);
        for metric in [Metric::Cosine, Metric::Dot, Metric::L2] {
            let vectors: Vec<Vec<f32>> = (0..1800).map(|i| distinct[i % 30].clone()).collect();
            let h = build(&vectors, metric, HnswParams { ef_construction: 100, ..HnswParams::default() });
            for v in &distinct {
                let best = h.exact_search(v, 1, None).unwrap()[0].distance;
                let req = SearchRequest { vector: v, k: 1, ef: None, filter: None };
                let hit = h.search(&req).unwrap().hits[0].distance;
                assert!((hit - best).abs() < 1e-3, "{metric}: found {hit}, the nearest is at {best}");
            }
        }
    }

    #[test]
    fn rejects_bad_params_and_vectors() {
        assert!(Hnsw::new(0, Metric::Cosine, HnswParams::default()).is_err());
        assert!(Hnsw::new(4, Metric::Cosine, HnswParams { m: 1, ..Default::default() }).is_err());
        assert!(Hnsw::new(4, Metric::Cosine, HnswParams { ef_search: 0, ..Default::default() }).is_err());
        let mut h = Hnsw::new(3, Metric::L2, HnswParams::default()).unwrap();
        assert!(matches!(
            h.insert("a", &[1.0, 2.0], Metadata::new()),
            Err(IndexError::DimensionMismatch { expected: 3, got: 2 })
        ));
        assert!(matches!(h.insert("a", &[1.0, f32::NAN, 0.0], Metadata::new()), Err(IndexError::NonFinite)));
        assert!(matches!(h.insert("", &[1.0, 0.0, 0.0], Metadata::new()), Err(IndexError::EmptyId)));
        assert!(h.search(&SearchRequest { vector: &[1.0], k: 1, ef: None, filter: None }).is_err());
    }

    #[test]
    fn empty_index_returns_no_hits() {
        let h = Hnsw::new(2, Metric::Cosine, HnswParams::default()).unwrap();
        let out = h.search(&SearchRequest { vector: &[1.0, 0.0], k: 3, ef: None, filter: None }).unwrap();
        assert!(out.hits.is_empty());
        assert_eq!(out.stats.strategy, Strategy::Empty);
    }

    #[test]
    fn finds_exact_match_first_for_every_metric() {
        let vs = random_vectors(300, 16, 1);
        for metric in [Metric::Cosine, Metric::L2] {
            let h = build(&vs, metric, HnswParams::default());
            h.check_invariants().unwrap();
            for i in [0, 17, 299] {
                let out = h.search(&SearchRequest { vector: &vs[i], k: 1, ef: Some(64), filter: None }).unwrap();
                assert_eq!(out.hits[0].id, format!("v{i}"), "{metric}");
            }
        }
        // For dot product the nearest vector is the one with the largest inner product,
        // which the exact search defines.
        let h = build(&vs, Metric::Dot, HnswParams::default());
        let exact = h.exact_search(&vs[5], 1, None).unwrap();
        let approx = h.search(&SearchRequest { vector: &vs[5], k: 1, ef: Some(128), filter: None }).unwrap();
        assert_eq!(approx.hits[0].id, exact[0].id);
    }

    #[test]
    fn scores_are_cosine_similarities() {
        let mut h = Hnsw::new(2, Metric::Cosine, HnswParams::default()).unwrap();
        h.insert("x", &[1.0, 0.0], Metadata::new()).unwrap();
        h.insert("y", &[0.0, 2.0], Metadata::new()).unwrap();
        let out = h.search(&SearchRequest { vector: &[3.0, 0.0], k: 2, ef: None, filter: None }).unwrap();
        assert_eq!(out.hits[0].id, "x");
        assert!((out.hits[0].score - 1.0).abs() < 1e-6);
        assert!(out.hits[1].score.abs() < 1e-6);
    }

    /// The recall threshold stated in the README: recall@10 >= 0.95 against exact search
    /// on 2,000 random Gaussian vectors of dimension 32 with M=16, ef_construction=200,
    /// ef_search=100. Random Gaussian data is the hard case for graph indexes.
    #[test]
    fn recall_at_10_is_at_least_095_on_random_data() {
        let vs = random_vectors(2000, 32, 11);
        let queries = random_vectors(100, 32, 12);
        let h = build(&vs, Metric::Cosine, HnswParams { m: 16, ef_construction: 200, ef_search: 100, seed: 1 });
        h.check_invariants().unwrap();
        let r = recall(&h, &queries, 10, 100, None);
        assert!(r >= 0.95, "recall@10 {r}");
        let r_l2 = recall(&build(&vs, Metric::L2, HnswParams::default()), &queries, 10, 100, None);
        assert!(r_l2 >= 0.95, "l2 recall@10 {r_l2}");
    }

    #[test]
    fn recall_grows_with_ef() {
        let vs = random_vectors(1500, 24, 21);
        let queries = random_vectors(60, 24, 22);
        let h = build(&vs, Metric::Cosine, HnswParams { m: 8, ef_construction: 64, ef_search: 10, seed: 2 });
        let low = recall(&h, &queries, 10, 10, None);
        let high = recall(&h, &queries, 10, 200, None);
        assert!(high >= low, "{low} -> {high}");
        assert!(high >= 0.95, "{high}");
    }

    #[test]
    fn deletes_are_tombstones_and_never_returned() {
        let vs = random_vectors(500, 8, 3);
        let mut h = build(&vs, Metric::L2, HnswParams::default());
        for i in 0..250 {
            assert!(h.delete(&format!("v{i}")));
        }
        assert!(!h.delete("v0"));
        assert_eq!(h.len(), 250);
        assert_eq!(h.deleted_count(), 250);
        assert!((h.tombstone_ratio() - 0.5).abs() < 1e-9);
        h.check_invariants().unwrap();
        for q in vs.iter().take(50) {
            let out = h.search(&SearchRequest { vector: q, k: 10, ef: Some(50), filter: None }).unwrap();
            assert_eq!(out.hits.len(), 10);
            for hit in out.hits {
                let i: usize = hit.id[1..].parse().unwrap();
                assert!(i >= 250, "deleted {} returned", hit.id);
            }
        }
        // Searching for a deleted vector returns its live neighbours, not itself.
        assert!(h.get("v3").is_none());
        assert!(h.get("v300").is_some());
    }

    #[test]
    fn upsert_replaces_the_vector() {
        let mut h = Hnsw::new(2, Metric::L2, HnswParams::default()).unwrap();
        h.insert("a", &[0.0, 0.0], Metadata::new()).unwrap();
        h.insert("b", &[10.0, 10.0], Metadata::new()).unwrap();
        h.insert("a", &[10.0, 10.5], json!({"v": 2}).as_object().cloned().unwrap()).unwrap();
        assert_eq!(h.len(), 2);
        assert_eq!(h.node_count(), 3);
        assert_eq!(h.get("a").unwrap().0, &[10.0, 10.5]);
        assert_eq!(h.metadata("a").unwrap()["v"], 2);
        let out = h.search(&SearchRequest { vector: &[0.0, 0.0], k: 2, ef: None, filter: None }).unwrap();
        assert_eq!(out.hits.len(), 2);
        h.check_invariants().unwrap();
    }

    fn ids(h: &Hnsw, q: &[f32], k: usize) -> Vec<String> {
        let out = h.search(&SearchRequest { vector: q, k, ef: None, filter: None }).unwrap();
        out.hits.into_iter().map(|h| h.id).collect()
    }

    #[test]
    fn replacing_the_only_vector_keeps_it_searchable() {
        let mut h = Hnsw::new(3, Metric::L2, HnswParams::default()).unwrap();
        for i in 0..5 {
            h.insert("a", &[i as f32, 0.0, 0.0], Metadata::new()).unwrap();
            h.check_invariants().unwrap();
            assert_eq!(ids(&h, &[0.0, 0.0, 0.0], 5), ["a"], "after insert {i}");
        }
        assert_eq!((h.len(), h.node_count()), (1, 1));
        let before = h.mutations();
        h.delete("a");
        h.insert("b", &[1.0, 1.0, 1.0], Metadata::new()).unwrap();
        assert_eq!(h.mutations(), before + 2, "a background rebuild must see the change");
        assert_eq!(ids(&h, &[0.0, 0.0, 0.0], 5), ["b"]);
    }

    #[test]
    fn replacing_every_vector_keeps_the_graph_connected() {
        let old = random_vectors(300, 8, 31);
        let new = random_vectors(300, 8, 32);
        // All at once (as one request does), and one after the other.
        for at_once in [true, false] {
            let mut h = build(&old, Metric::Cosine, HnswParams::default());
            if at_once {
                for i in 0..300 {
                    h.delete(&format!("v{i}"));
                }
            }
            for (i, v) in new.iter().enumerate() {
                h.insert(&format!("v{i}"), v, Metadata::new()).unwrap();
            }
            h.check_invariants().unwrap();
            let out = h.search(&SearchRequest { vector: &new[7], k: 10, ef: None, filter: None }).unwrap();
            assert_eq!(out.stats.strategy, Strategy::Hnsw, "at_once={at_once}");
            assert!(recall(&h, &new[..50], 10, 100, None) >= 0.95, "at_once={at_once}");
        }
    }

    #[test]
    fn a_live_node_among_tombstones_does_not_hide_new_ones() {
        // One live vector stays, everything it is linked to is deleted.
        let vs = random_vectors(400, 8, 33);
        let mut h = build(&vs, Metric::L2, HnswParams { m: 4, ef_construction: 16, ef_search: 16, seed: 9 });
        for i in 1..400 {
            h.delete(&format!("v{i}"));
        }
        for (i, v) in random_vectors(40, 8, 34).iter().enumerate() {
            h.insert(&format!("n{i}"), v, Metadata::new()).unwrap();
            assert_eq!(ids(&h, v, 1), [format!("n{i}")]);
            assert_eq!(ids(&h, v, 100).len(), i + 2, "every live vector is found");
        }
        h.check_invariants().unwrap();
    }

    /// Live nodes that no path of links on the bottom layer leads to from the entry point.
    fn unreachable(h: &Hnsw) -> usize {
        let mut seen = vec![false; h.node_count()];
        let mut stack: Vec<u32> = h.entry.into_iter().collect();
        while let Some(n) = stack.pop() {
            if !std::mem::replace(&mut seen[n as usize], true) {
                stack.extend(&h.links[n as usize][0]);
            }
        }
        (0..h.node_count()).filter(|&n| !h.deleted[n] && !seen[n]).count()
    }

    #[test]
    fn replacing_documents_in_place_keeps_them_reachable() {
        // New metadata, same vector: the old versions pile up at the same point.
        let vs = random_vectors(300, 8, 36);
        let mut h = build(&vs, Metric::Cosine, HnswParams { m: 8, ef_construction: 64, ef_search: 32, seed: 3 });
        for round in 0..60 {
            for (i, v) in vs.iter().enumerate().take(5) {
                h.insert(&format!("v{i}"), v, Metadata::new()).unwrap();
                let out = h.search(&SearchRequest { vector: v, k: 1, ef: None, filter: None }).unwrap();
                assert_eq!(out.hits[0].id, format!("v{i}"), "round {round}");
            }
        }
        h.check_invariants().unwrap();
        assert_eq!(unreachable(&h), 0);
    }

    #[test]
    fn random_replacements_and_deletes_leave_every_vector_reachable() {
        let mut r = SplitMix64::new(77);
        let mut h = Hnsw::new(8, Metric::L2, HnswParams { m: 8, ef_construction: 64, ef_search: 64, seed: 5 }).unwrap();
        let vs = random_vectors(4000, 8, 37);
        for (step, v) in vs.iter().enumerate() {
            let id = format!("v{}", r.next_u64() % 300);
            if r.below(4) == 0 {
                h.delete(&id);
            } else {
                h.insert(&id, v, Metadata::new()).unwrap();
            }
            if step % 500 == 499 {
                h.check_invariants().unwrap();
                assert_eq!(unreachable(&h), 0, "step {step}: {} live of {}", h.len(), h.node_count());
            }
        }
        assert!(recall(&h, &vs[..50], 10, 64, None) >= 0.95);
    }

    #[test]
    fn an_unreachable_node_is_still_found_by_the_scan() {
        let vs = random_vectors(20, 4, 35);
        let mut h = build(&vs, Metric::L2, HnswParams::default());
        // What the graph looked like after a full replacement before this was fixed.
        h.links.iter_mut().flatten().for_each(Vec::clear);
        let out = h.search(&SearchRequest { vector: &vs[3], k: 5, ef: None, filter: None }).unwrap();
        assert_eq!(out.hits, h.exact_search(&vs[3], 5, None).unwrap());
        assert_eq!(out.stats.strategy, Strategy::BruteForce);
    }

    #[test]
    fn huge_values_give_finite_scores() {
        let mut c = Hnsw::new(3, Metric::Cosine, HnswParams::default()).unwrap();
        c.insert("big", &[1e20, 0.0, 0.0], Metadata::new()).unwrap();
        let out = c.search(&SearchRequest { vector: &[1.0, 0.0, 0.0], k: 1, ef: None, filter: None }).unwrap();
        assert!((out.hits[0].score - 1.0).abs() < 1e-6, "{:?}", out.hits);
        // Rows stored before such vectors were refused must not turn into JSON nulls.
        for metric in [Metric::L2, Metric::Dot] {
            assert!(!metric.accepts(&[1e30, 0.0, 0.0]) && metric.accepts(&[1e15, 0.0, 0.0]));
            let mut h = Hnsw::new(3, metric, HnswParams::default()).unwrap();
            h.insert("big", &[1e30, -1e30, 0.0], Metadata::new()).unwrap();
            let q = [1e30, 1e30, 0.0];
            let out = h.search(&SearchRequest { vector: &q, k: 1, ef: None, filter: None }).unwrap();
            assert!(out.hits[0].score.is_finite() && out.hits[0].distance.is_finite(), "{metric} {:?}", out.hits);
        }
    }

    #[test]
    fn rebuild_drops_tombstones_and_keeps_recall() {
        let vs = random_vectors(800, 16, 4);
        let queries = random_vectors(40, 16, 5);
        let mut h = build(&vs, Metric::Cosine, HnswParams::default());
        for i in (0..800).step_by(3) {
            h.delete(&format!("v{i}"));
        }
        let live_before: Vec<String> = h.live_ids().map(str::to_string).collect();
        let fresh = h.rebuild();
        fresh.check_invariants().unwrap();
        assert_eq!(fresh.deleted_count(), 0);
        assert_eq!(fresh.len(), h.len());
        let live_after: Vec<String> = fresh.live_ids().map(str::to_string).collect();
        assert_eq!(live_before, live_after);
        assert!(recall(&fresh, &queries, 10, 100, None) >= 0.95);
    }

    #[test]
    fn cost_model_scans_small_collections_even_for_broad_filters() {
        let vs = random_vectors(3000, 16, 6);
        let h = build(&vs, Metric::Cosine, HnswParams::default());
        let even = Filter::eq("even", true);
        let out = h.search(&SearchRequest { vector: &vs[0], k: 10, ef: Some(64), filter: Some(&even) }).unwrap();
        // ef 128 * M 16 = 2048 graph distances > 1500 matches + 300 checks.
        assert_eq!(out.stats.strategy, Strategy::BruteForce);
        assert_eq!(out.hits.len(), 10);
    }

    #[test]
    fn filtered_search_returns_only_matches_with_good_recall() {
        let vs = random_vectors(3000, 16, 6);
        let queries = random_vectors(40, 16, 7);
        // At 3000 vectors the cost model prefers a scan even for broad filters, so
        // make filter checks expensive here to exercise the graph path.
        let policy = FilterPolicy { filter_check_cost: 10.0, ..FilterPolicy::default() };
        let h = build(&vs, Metric::Cosine, HnswParams::default()).with_policy(policy);
        // 50 percent selective: graph search with a widened beam.
        let even = Filter::eq("even", true);
        let out = h.search(&SearchRequest { vector: &queries[0], k: 10, ef: Some(64), filter: Some(&even) }).unwrap();
        assert_eq!(out.stats.strategy, Strategy::Hnsw);
        assert!(out.stats.ef > 64, "ef was not widened: {}", out.stats.ef);
        for hit in &out.hits {
            assert!(h.metadata(&hit.id).unwrap()["even"] == true);
        }
        assert!(recall(&h, &queries, 10, 64, Some(&even)) >= 0.95);
        // 10 percent selective (300 matches < 512): exact scan.
        let g = Filter::eq("group", 3);
        let out = h.search(&SearchRequest { vector: &queries[1], k: 10, ef: None, filter: Some(&g) }).unwrap();
        assert_eq!(out.stats.strategy, Strategy::BruteForce);
        assert_eq!(out.hits.len(), 10);
        assert!((recall(&h, &queries, 10, 64, Some(&g)) - 1.0).abs() < 1e-9);
        // A filter nothing matches returns nothing.
        let none = Filter::eq("group", 99);
        let out = h.search(&SearchRequest { vector: &queries[2], k: 10, ef: None, filter: Some(&none) }).unwrap();
        assert!(out.hits.is_empty());
    }

    #[test]
    fn insert_order_and_seed_make_builds_reproducible() {
        let vs = random_vectors(200, 8, 8);
        let a = build(&vs, Metric::L2, HnswParams::default());
        let b = build(&vs, Metric::L2, HnswParams::default());
        assert_eq!(a.links, b.links);
        assert_eq!(a.levels, b.levels);
    }

    #[test]
    fn layers_follow_the_geometric_distribution() {
        let vs = random_vectors(4000, 4, 9);
        let h = build(&vs, Metric::L2, HnswParams { m: 16, ..Default::default() });
        let above0 = h.levels.iter().filter(|&&l| l > 0).count() as f64 / 4000.0;
        // P(level > 0) = 1/M = 0.0625
        assert!((above0 - 0.0625).abs() < 0.02, "{above0}");
        assert!(h.max_level() >= 1);
    }

    #[test]
    fn memory_estimate_is_dominated_by_vectors() {
        let vs = random_vectors(1000, 64, 10);
        let h = build(&vs, Metric::Cosine, HnswParams::default());
        let bytes = h.memory_bytes();
        assert!(bytes > 1000 * 64 * 4);
        assert!(bytes < 1000 * 64 * 4 * 3, "{bytes}");
    }
}

// Author: Animesh Kumar Dubey

//! `vse bench`: builds an HNSW index over synthetic clustered vectors, computes the
//! exact neighbours by brute force, and sweeps `ef_search` to report recall@k, latency
//! percentiles and throughput. Also measures filtered search at fixed selectivities.

use std::time::Instant;

use serde::Serialize;
use serde_json::json;

use crate::index::rng::SplitMix64;
use crate::index::{Filter, FilterPolicy, Hnsw, HnswParams, Metadata, Metric, SearchRequest};

/// Benchmark parameters.
#[derive(Debug, Clone, Serialize)]
pub struct BenchConfig {
    /// Vectors indexed.
    pub n: usize,
    /// Dimension.
    pub dim: usize,
    /// Query vectors.
    pub queries: usize,
    /// Neighbours per query.
    pub k: usize,
    /// Graph parameters (ef_search is swept).
    pub m: usize,
    /// Build beam width.
    pub ef_construction: usize,
    /// `ef_search` values to sweep.
    pub ef: Vec<usize>,
    /// Threads for the throughput measurement.
    pub threads: usize,
    /// Metric.
    pub metric: Metric,
    /// Gaussian clusters the data is drawn from.
    pub clusters: usize,
    /// Standard deviation of points around their cluster centre (centres are uniform
    /// in [-1, 1] per coordinate); larger values make the data harder to index.
    pub spread: f64,
    /// Seed.
    pub seed: u64,
}

impl BenchConfig {
    /// Small sweep for CI smoke runs (a few seconds).
    pub fn quick() -> Self {
        Self { n: 5_000, dim: 64, queries: 200, ef: vec![16, 32, 64, 128], ..Self::default() }
    }
}

impl Default for BenchConfig {
    fn default() -> Self {
        Self {
            n: 50_000,
            dim: 128,
            queries: 1_000,
            k: 10,
            m: 16,
            ef_construction: 200,
            ef: vec![10, 16, 32, 64, 128, 256],
            threads: std::thread::available_parallelism().map(|n| n.get()).unwrap_or(1),
            metric: Metric::Cosine,
            clusters: 64,
            spread: 1.0,
            seed: 7,
        }
    }
}

/// One row of the sweep.
#[derive(Debug, Clone, Serialize)]
pub struct SweepRow {
    /// Beam width.
    pub ef: usize,
    /// Mean recall@k against the exact result.
    pub recall: f64,
    /// Median latency, microseconds (one thread).
    pub p50_us: f64,
    /// 99th percentile latency, microseconds (one thread).
    pub p99_us: f64,
    /// Queries per second on one thread.
    pub qps_1_thread: f64,
    /// Queries per second on `threads` threads.
    pub qps_all_threads: f64,
    /// Mean distance evaluations per query.
    pub distance_computations: f64,
}

/// Filtered search at one selectivity.
#[derive(Debug, Clone, Serialize)]
pub struct FilterRow {
    /// Share of vectors that match the filter.
    pub selectivity: f64,
    /// Strategy the index picked.
    pub strategy: String,
    /// Mean recall@k against the exact filtered result.
    pub recall: f64,
    /// Median latency, microseconds.
    pub p50_us: f64,
    /// Median latency of an exact filtered scan, microseconds, for comparison.
    pub exact_p50_us: f64,
    /// Median latency with the graph search forced (no scan fallback), microseconds.
    pub graph_p50_us: f64,
    /// Recall@k with the graph search forced.
    pub graph_recall: f64,
}

/// Full report.
#[derive(Debug, Clone, Serialize)]
pub struct BenchReport {
    /// Parameters.
    pub config: BenchConfig,
    /// Seconds to insert every vector (one thread).
    pub build_seconds: f64,
    /// Inserts per second.
    pub inserts_per_second: f64,
    /// Approximate index memory.
    pub memory_bytes: usize,
    /// Memory per vector.
    pub bytes_per_vector: f64,
    /// Raw vector size per vector (dim * 4).
    pub raw_vector_bytes: usize,
    /// Exact (brute force) search: median latency, microseconds.
    pub exact_p50_us: f64,
    /// Exact search QPS on one thread.
    pub exact_qps_1_thread: f64,
    /// The ef sweep.
    pub sweep: Vec<SweepRow>,
    /// Filtered search.
    pub filtered: Vec<FilterRow>,
    /// Threads available.
    pub available_parallelism: usize,
    /// pgvector exact search over the same data, when `--pgvector` was given.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pgvector: Option<PgvectorReport>,
}

/// Clustered Gaussian data: cluster centres uniform in [-1, 1], points around them with
/// standard deviation `spread`.
pub fn synthetic(n: usize, dim: usize, clusters: usize, spread: f64, rng: &mut SplitMix64) -> Vec<Vec<f32>> {
    let centres: Vec<Vec<f32>> =
        (0..clusters.max(1)).map(|_| (0..dim).map(|_| (rng.next_f64() * 2.0 - 1.0) as f32).collect()).collect();
    (0..n)
        .map(|_| {
            let c = &centres[rng.below(centres.len())];
            c.iter().map(|x| x + (spread * rng.gaussian()) as f32).collect()
        })
        .collect()
}

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let rank = (p / 100.0 * (sorted.len() - 1) as f64).round() as usize;
    sorted[rank.min(sorted.len() - 1)]
}

fn recall(found: &[String], truth: &[String]) -> f64 {
    if truth.is_empty() {
        return 1.0;
    }
    found.iter().filter(|f| truth.contains(f)).count() as f64 / truth.len() as f64
}

/// Runs the benchmark.
pub fn run(cfg: &BenchConfig) -> Result<BenchReport, String> {
    let mut rng = SplitMix64::new(cfg.seed);
    let data = synthetic(cfg.n + cfg.queries, cfg.dim, cfg.clusters, cfg.spread, &mut rng);
    let (base, queries) = data.split_at(cfg.n);
    let params = HnswParams { m: cfg.m, ef_construction: cfg.ef_construction, ef_search: 64, seed: cfg.seed };
    let mut index = Hnsw::new(cfg.dim, cfg.metric, params).map_err(|e| e.to_string())?;
    let started = Instant::now();
    for (i, v) in base.iter().enumerate() {
        let mut meta = Metadata::new();
        meta.insert("bucket".into(), json!(i % 100));
        index.insert(&i.to_string(), v, meta).map_err(|e| e.to_string())?;
    }
    let build_seconds = started.elapsed().as_secs_f64();

    let mut exact_lat = Vec::with_capacity(queries.len());
    let mut truth = Vec::with_capacity(queries.len());
    for q in queries {
        let t = Instant::now();
        let hits = index.exact_search(q, cfg.k, None).map_err(|e| e.to_string())?;
        exact_lat.push(t.elapsed().as_secs_f64() * 1e6);
        truth.push(hits.into_iter().map(|h| h.id).collect::<Vec<_>>());
    }
    let exact_total: f64 = exact_lat.iter().sum();
    exact_lat.sort_by(f64::total_cmp);

    let mut sweep = Vec::new();
    for &ef in &cfg.ef {
        let mut lat = Vec::with_capacity(queries.len());
        let mut rec = 0.0;
        let mut dist = 0usize;
        for (q, t) in queries.iter().zip(&truth) {
            let s = Instant::now();
            let out = index
                .search(&SearchRequest { vector: q, k: cfg.k, ef: Some(ef), filter: None })
                .map_err(|e| e.to_string())?;
            lat.push(s.elapsed().as_secs_f64() * 1e6);
            dist += out.stats.distance_computations;
            rec += recall(&out.hits.into_iter().map(|h| h.id).collect::<Vec<_>>(), t);
        }
        let total: f64 = lat.iter().sum();
        lat.sort_by(f64::total_cmp);
        let threads = cfg.threads.max(1);
        let index_ref = &index;
        let t = Instant::now();
        std::thread::scope(|scope| {
            for chunk in queries.chunks(queries.len().div_ceil(threads).max(1)) {
                scope.spawn(move || {
                    for q in chunk {
                        let _ = index_ref.search(&SearchRequest { vector: q, k: cfg.k, ef: Some(ef), filter: None });
                    }
                });
            }
        });
        let parallel = t.elapsed().as_secs_f64();
        sweep.push(SweepRow {
            ef,
            recall: rec / queries.len() as f64,
            p50_us: percentile(&lat, 50.0),
            p99_us: percentile(&lat, 99.0),
            qps_1_thread: queries.len() as f64 / (total / 1e6),
            qps_all_threads: queries.len() as f64 / parallel,
            distance_computations: dist as f64 / queries.len() as f64,
        });
    }

    let mut filtered = Vec::new();
    // The same index with the scan fallback switched off, to show what the policy avoids.
    let graph_only = index.clone().with_policy(FilterPolicy {
        brute_force_below: 0,
        filter_check_cost: f64::INFINITY,
        ..FilterPolicy::default()
    });
    for (buckets, selectivity) in [(50usize, 0.5), (10, 0.1), (1, 0.01)] {
        // A range check costs the same at every selectivity (an `in` list would not).
        let filter = Filter::Range { key: "bucket".into(), gte: None, gt: None, lte: None, lt: Some(buckets as f64) };
        let mut lat = Vec::new();
        let mut exact_lat = Vec::new();
        let mut graph_lat = Vec::new();
        let mut rec = 0.0;
        let mut graph_rec = 0.0;
        let mut strategy = String::new();
        for q in queries.iter().take(200) {
            let s = Instant::now();
            let t_exact = index.exact_search(q, cfg.k, Some(&filter)).map_err(|e| e.to_string())?;
            exact_lat.push(s.elapsed().as_secs_f64() * 1e6);
            let s = Instant::now();
            let out = index
                .search(&SearchRequest { vector: q, k: cfg.k, ef: None, filter: Some(&filter) })
                .map_err(|e| e.to_string())?;
            lat.push(s.elapsed().as_secs_f64() * 1e6);
            strategy = out.stats.strategy.as_str().to_string();
            let truth: Vec<String> = t_exact.into_iter().map(|h| h.id).collect();
            rec += recall(&out.hits.into_iter().map(|h| h.id).collect::<Vec<_>>(), &truth);
            let s = Instant::now();
            let forced = graph_only
                .search(&SearchRequest { vector: q, k: cfg.k, ef: None, filter: Some(&filter) })
                .map_err(|e| e.to_string())?;
            graph_lat.push(s.elapsed().as_secs_f64() * 1e6);
            graph_rec += recall(&forced.hits.into_iter().map(|h| h.id).collect::<Vec<_>>(), &truth);
        }
        let n = queries.len().clamp(1, 200);
        lat.sort_by(f64::total_cmp);
        exact_lat.sort_by(f64::total_cmp);
        graph_lat.sort_by(f64::total_cmp);
        filtered.push(FilterRow {
            selectivity,
            strategy,
            recall: rec / n as f64,
            p50_us: percentile(&lat, 50.0),
            exact_p50_us: percentile(&exact_lat, 50.0),
            graph_p50_us: percentile(&graph_lat, 50.0),
            graph_recall: graph_rec / n as f64,
        });
    }

    let memory_bytes = index.memory_bytes();
    Ok(BenchReport {
        config: cfg.clone(),
        build_seconds,
        inserts_per_second: cfg.n as f64 / build_seconds,
        memory_bytes,
        bytes_per_vector: memory_bytes as f64 / cfg.n.max(1) as f64,
        raw_vector_bytes: cfg.dim * 4,
        exact_p50_us: percentile(&exact_lat, 50.0),
        exact_qps_1_thread: queries.len() as f64 / (exact_total / 1e6),
        sweep,
        filtered,
        available_parallelism: std::thread::available_parallelism().map(|n| n.get()).unwrap_or(1),
        pgvector: None,
    })
}

/// pgvector exact search over the same synthetic data, for comparison with the
/// in-memory index.
#[derive(Debug, Clone, Serialize)]
pub struct PgvectorReport {
    /// Vectors loaded.
    pub n: usize,
    /// Seconds to load them (batched inserts).
    pub load_seconds: f64,
    /// Queries run.
    pub queries: usize,
    /// Median latency of `ORDER BY embedding <op> $1 LIMIT k` (sequential scan), microseconds.
    pub p50_us: f64,
    /// 99th percentile latency, microseconds.
    pub p99_us: f64,
    /// Share of pgvector's top-k that the in-memory exact search also returns.
    pub agreement_with_exact: f64,
}

/// Loads the benchmark's vectors into a temporary collection of `store`, runs exact
/// pgvector queries, compares them with the in-memory exact result, and deletes the
/// collection again.
pub async fn pgvector_compare(
    cfg: &BenchConfig,
    store: &dyn crate::store::Store,
    queries: usize,
) -> Result<PgvectorReport, String> {
    use crate::store::{ChunkWrite, CollectionSpec, DocumentWrite, WriteBatch};
    let mut rng = SplitMix64::new(cfg.seed);
    let data = synthetic(cfg.n + cfg.queries, cfg.dim, cfg.clusters, cfg.spread, &mut rng);
    let (base, qs) = data.split_at(cfg.n);
    let name = format!("bench-{}", &uuid::Uuid::new_v4().simple().to_string()[..8]);
    let params = HnswParams { m: cfg.m, ef_construction: cfg.ef_construction, ef_search: 64, seed: cfg.seed };
    let spec = CollectionSpec { name: name.clone(), dimension: cfg.dim, metric: cfg.metric, params, embedder: None };
    let id = store.create_collection(&spec).await.map_err(|e| e.to_string())?.id;
    let result = async {
        let started = Instant::now();
        for (b, chunk) in base.chunks(1000).enumerate() {
            let upserts = chunk
                .iter()
                .enumerate()
                .map(|(i, v)| DocumentWrite {
                    doc_id: (b * 1000 + i).to_string(),
                    title: None,
                    body: None,
                    metadata: Metadata::new(),
                    content_sha256: String::new(),
                    chunks: vec![ChunkWrite { chunk_index: 0, heading: None, text: None, embedding: v.clone() }],
                })
                .collect();
            store.write(&name, id, &WriteBatch { upserts, deletes: vec![] }).await.map_err(|e| e.to_string())?;
        }
        let load_seconds = started.elapsed().as_secs_f64();
        let mut flat = crate::index::FlatIndex::new(cfg.dim, cfg.metric);
        for (i, v) in base.iter().enumerate() {
            flat.add(&i.to_string(), v, Metadata::new()).map_err(|e| e.to_string())?;
        }
        let mut lat = Vec::new();
        let mut agree = 0.0;
        let n_q = queries.min(qs.len()).max(1);
        for q in qs.iter().take(n_q) {
            let t = Instant::now();
            let hits = store
                .exact_search(&name, q, cfg.k)
                .await
                .map_err(|e| e.to_string())?
                .ok_or("store has no exact search")?;
            lat.push(t.elapsed().as_secs_f64() * 1e6);
            let truth: Vec<String> =
                flat.search(q, cfg.k, None).map_err(|e| e.to_string())?.into_iter().map(|h| h.id).collect();
            agree += recall(&hits.into_iter().map(|h| h.doc_id).collect::<Vec<_>>(), &truth);
        }
        lat.sort_by(f64::total_cmp);
        Ok(PgvectorReport {
            n: cfg.n,
            load_seconds,
            queries: n_q,
            p50_us: percentile(&lat, 50.0),
            p99_us: percentile(&lat, 99.0),
            agreement_with_exact: agree / n_q as f64,
        })
    }
    .await;
    let _ = store.delete_collection(&name).await;
    result
}

/// Renders the report as a Markdown table.
pub fn table(r: &BenchReport) -> String {
    let c = &r.config;
    let mut s = format!(
        "n={} dim={} metric={} M={} ef_construction={} queries={} k={} threads={} clusters={} spread={}\n\
         build: {:.2} s ({:.0} inserts/s), memory {:.1} MiB ({:.0} bytes/vector, raw vector {} bytes)\n\
         exact brute force: p50 {:.0} us, {:.0} QPS on 1 thread\n\n\
         | ef_search | recall@{} | p50 (us) | p99 (us) | QPS 1 thread | QPS {} threads | distances/query |\n\
         |---:|---:|---:|---:|---:|---:|---:|\n",
        c.n,
        c.dim,
        c.metric,
        c.m,
        c.ef_construction,
        c.queries,
        c.k,
        c.threads,
        c.clusters,
        c.spread,
        r.build_seconds,
        r.inserts_per_second,
        r.memory_bytes as f64 / (1024.0 * 1024.0),
        r.bytes_per_vector,
        r.raw_vector_bytes,
        r.exact_p50_us,
        r.exact_qps_1_thread,
        c.k,
        c.threads,
    );
    for row in &r.sweep {
        s.push_str(&format!(
            "| {} | {:.3} | {:.0} | {:.0} | {:.0} | {:.0} | {:.0} |\n",
            row.ef,
            row.recall,
            row.p50_us,
            row.p99_us,
            row.qps_1_thread,
            row.qps_all_threads,
            row.distance_computations
        ));
    }
    s.push_str(
        "\n| filter selectivity | strategy chosen | recall@k | p50 (us) | exact filtered scan p50 (us) | graph forced: recall@k | graph forced: p50 (us) |\n\
         |---:|---|---:|---:|---:|---:|---:|\n",
    );
    for f in &r.filtered {
        s.push_str(&format!(
            "| {:.2} | {} | {:.3} | {:.0} | {:.0} | {:.3} | {:.0} |\n",
            f.selectivity, f.strategy, f.recall, f.p50_us, f.exact_p50_us, f.graph_recall, f.graph_p50_us
        ));
    }
    if let Some(pg) = &r.pgvector {
        s.push_str(&format!(
            "\npgvector exact (sequential scan, n={}): load {:.1} s, p50 {:.0} us, p99 {:.0} us over {} queries, \
             agreement with in-memory exact {:.3}\n",
            pg.n, pg.load_seconds, pg.p50_us, pg.p99_us, pg.queries, pg.agreement_with_exact
        ));
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tiny_bench_runs_and_recall_grows() {
        let cfg = BenchConfig { n: 800, dim: 16, queries: 50, ef: vec![10, 100], threads: 2, ..BenchConfig::default() };
        let r = run(&cfg).unwrap();
        assert_eq!(r.sweep.len(), 2);
        assert!(r.sweep[1].recall >= r.sweep[0].recall);
        assert!(r.sweep[1].recall > 0.9, "{:?}", r.sweep);
        assert_eq!(r.filtered.len(), 3);
        assert_eq!(r.filtered[2].strategy, "brute_force");
        assert!((r.filtered[2].recall - 1.0).abs() < 1e-9);
        let t = table(&r);
        assert!(t.contains("| ef_search |"));
        assert!(serde_json::to_string(&r).unwrap().contains("\"sweep\""));
    }

    #[test]
    fn percentiles() {
        let v: Vec<f64> = (1..=100).map(f64::from).collect();
        assert_eq!(percentile(&v, 50.0), 51.0);
        assert_eq!(percentile(&v, 99.0), 99.0);
        assert_eq!(percentile(&[], 50.0), 0.0);
    }
}

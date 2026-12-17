// Author: Animesh Kumar Dubey

//! Criterion benchmarks for HNSW insert and search (`cargo bench`).

use std::hint::black_box;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use vse::bench::synthetic;
use vse::index::rng::SplitMix64;
use vse::index::{Hnsw, HnswParams, Metadata, Metric, SearchRequest};

const DIM: usize = 64;

fn build(data: &[Vec<f32>]) -> Hnsw {
    let mut index = Hnsw::new(DIM, Metric::Cosine, HnswParams::default()).expect("valid parameters");
    for (i, v) in data.iter().enumerate() {
        index.insert(&i.to_string(), v, Metadata::new()).expect("valid vector");
    }
    index
}

fn insert(c: &mut Criterion) {
    let mut rng = SplitMix64::new(1);
    let data = synthetic(2_000, DIM, 32, 1.0, &mut rng);
    let mut g = c.benchmark_group("insert");
    g.sample_size(10);
    g.throughput(Throughput::Elements(data.len() as u64));
    g.bench_function("2000_vectors_dim64_m16_efc200", |b| b.iter(|| black_box(build(&data))));
    g.finish();
}

fn search(c: &mut Criterion) {
    let mut rng = SplitMix64::new(2);
    let data = synthetic(20_000, DIM, 32, 1.0, &mut rng);
    let queries = synthetic(100, DIM, 32, 1.0, &mut rng);
    let index = build(&data);
    let mut g = c.benchmark_group("search_k10");
    for ef in [16usize, 64, 256] {
        g.bench_with_input(BenchmarkId::new("ef", ef), &ef, |b, &ef| {
            let mut i = 0;
            b.iter(|| {
                let q = &queries[i % queries.len()];
                i += 1;
                black_box(
                    index.search(&SearchRequest { vector: q, k: 10, ef: Some(ef), filter: None }).expect("search"),
                )
            })
        });
    }
    g.bench_function("exact", |b| {
        let mut i = 0;
        b.iter(|| {
            let q = &queries[i % queries.len()];
            i += 1;
            black_box(index.exact_search(q, 10, None).expect("search"))
        })
    });
    g.finish();
}

criterion_group!(benches, insert, search);
criterion_main!(benches);

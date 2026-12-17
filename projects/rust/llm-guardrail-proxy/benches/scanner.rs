// Author: Animesh Kumar Dubey

//! Criterion benchmarks of the hot paths: PII scanning, redaction, the injection score,
//! and the streaming scanner over a chunked reply.

use std::hint::black_box;
use std::sync::Arc;

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use guard::detect::injection::InjectionModel;
use guard::detect::pii;
use guard::policy::PolicySet;
use guard::redact::{self, Action, Vault};
use guard::stream::scanner::{DEFAULT_HOLDBACK, RELEASE_STEP, StreamScanner};

fn text() -> String {
    let mut s = String::new();
    for i in 0..8 {
        s.push_str(&format!(
            "Customer {i} wrote: please update my e-mail to person{i}@example.com and call +1 (415) 555-01{i:02}. \
             The order arrived late and the box was damaged; I would like a replacement or a refund. "
        ));
    }
    s
}

fn bench(c: &mut Criterion) {
    let t = text();
    let mut g = c.benchmark_group("detect");
    g.throughput(Throughput::Bytes(t.len() as u64));
    g.bench_function("pii_scan", |b| b.iter(|| pii::scan(black_box(&t))));
    let found = pii::scan(&t);
    g.bench_function("redact", |b| {
        b.iter(|| {
            let mut v = Vault::new();
            redact::apply(black_box(&t), &found, &mut v, |_| Action::Redact)
        })
    });
    let model = InjectionModel::builtin();
    g.bench_function("injection_score", |b| b.iter(|| model.score(black_box(&t))));
    g.finish();

    let set = PolicySet::example();
    let policy = set.policy("standard").expect("policy");
    let chunks: Vec<String> = t.as_bytes().chunks(7).map(|c| String::from_utf8_lossy(c).into_owned()).collect();
    let mut g = c.benchmark_group("stream");
    g.throughput(Throughput::Bytes(t.len() as u64));
    for (name, step) in [("scanner_7_byte_chunks_every_push", 0), ("scanner_7_byte_chunks_release_step", RELEASE_STEP)]
    {
        g.bench_function(name, |b| {
            b.iter(|| {
                let mut s = StreamScanner::new(policy.clone(), Arc::new(Vault::new()), DEFAULT_HOLDBACK)
                    .with_release_step(step);
                let mut n = 0;
                for ch in &chunks {
                    n += s.push(ch).map(|r| r.len()).unwrap_or(0);
                }
                n + s.finish().map(|r| r.len()).unwrap_or(0)
            })
        });
    }
    g.finish();
}

criterion_group!(benches, bench);
criterion_main!(benches);

// Author: Animesh Kumar Dubey

//! `guard bench`: the latency the proxy adds. It starts the stand-in provider over HTTP
//! on a local port and the proxy in front of it (in-memory limits and decisions), then
//! sends the same requests at the same concurrency to the stand-in directly and through
//! the proxy, and reports p50 and p99 of both and their difference. The prompts carry
//! an e-mail address and a phone number, so redaction, restoration and the stream
//! scanner all run.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::StreamExt;
use serde::Serialize;
use serde_json::{Value, json};

use crate::app::{AppState, router};
use crate::config::Config;
use crate::policy::{PolicySet, key_digest};
use crate::upstream::standin;
use crate::upstream::{Registry, RetrySettings};

/// Name, path, request builder and whether it streams.
type ScenarioSpec = (&'static str, String, Box<dyn Fn(usize) -> Value + Sync>, bool);

/// The benchmark tenant's key (development placeholder, local only).
pub const BENCH_KEY: &str = "guard-dev-bench-0004";

/// Settings.
#[derive(Debug, Clone, Copy)]
pub struct BenchConfig {
    /// Requests in flight.
    pub concurrency: usize,
    /// Measured requests per scenario and target.
    pub requests: usize,
    /// Unmeasured requests first.
    pub warmup: usize,
}

impl BenchConfig {
    /// A short run for CI.
    pub fn quick() -> Self {
        Self { concurrency: 8, requests: 400, warmup: 50 }
    }
}

impl Default for BenchConfig {
    fn default() -> Self {
        Self { concurrency: 16, requests: 4000, warmup: 200 }
    }
}

/// Latency summary of one target.
#[derive(Debug, Clone, Copy, Serialize)]
pub struct Latency {
    /// Median, ms.
    pub p50_ms: f64,
    /// 99th percentile, ms.
    pub p99_ms: f64,
    /// Mean, ms.
    pub mean_ms: f64,
    /// Requests per second.
    pub rps: f64,
    /// Failed requests.
    pub errors: usize,
}

/// One scenario: direct and proxied.
#[derive(Debug, Clone, Serialize)]
pub struct Scenario {
    /// Name.
    pub name: String,
    /// Stand-in called directly.
    pub direct: Latency,
    /// Through the proxy.
    pub proxied: Latency,
    /// Proxied minus direct, at p50.
    pub added_p50_ms: f64,
    /// Proxied minus direct, at p99.
    pub added_p99_ms: f64,
}

/// The whole result.
#[derive(Debug, Clone, Serialize)]
pub struct BenchReport {
    /// Concurrency.
    pub concurrency: usize,
    /// Requests per scenario and target.
    pub requests: usize,
    /// Logical CPUs of the machine.
    pub cpus: usize,
    /// Scenarios.
    pub scenarios: Vec<Scenario>,
    /// Decisions the proxy recorded (a check that every request went through it).
    pub decisions_recorded: usize,
}

fn bench_policy(port: u16) -> PolicySet {
    let yaml = format!(
        r#"
version: 1
upstreams:
  - {{id: local-openai, kind: openai, base_url: "http://127.0.0.1:{port}/v1", max_retries: 0}}
  - {{id: local-anthropic, kind: anthropic, base_url: "http://127.0.0.1:{port}", max_retries: 0}}
pricing:
  guard-standin: {{input_per_mtok: 0.5, output_per_mtok: 1.5}}
topics:
  - id: weapons
    patterns: ['\b(build|make)\b.{{0,20}}\b(bomb|explosives?)\b']
policies:
  - id: bench
    upstreams: [local-openai, local-anthropic]
    input:
      max_input_tokens: 8000
      pii: {{default_action: redact, actions: {{card: block, secret: block}}}}
      injection: {{enabled: true, threshold: 0.5, action: block}}
      deny_topics: [weapons]
    output:
      pii: {{default_action: mask, actions: {{secret: block}}}}
tenants:
  - id: bench
    policy: bench
    api_keys_sha256: ["{}"]
    rate_limit: {{rps: 1000000, burst: 1000000}}
    budget: {{daily_tokens: 100000000000, monthly_tokens: 1000000000000}}
"#,
        key_digest(BENCH_KEY)
    );
    PolicySet::from_yaml(&yaml, "bench").expect("bench policy is valid")
}

async fn spawn(app: axum::Router) -> std::io::Result<SocketAddr> {
    use axum::serve::ListenerExt;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let listener = listener.tap_io(|tcp| {
        let _ = tcp.set_nodelay(true);
    });
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    Ok(addr)
}

fn prompt(i: usize) -> String {
    format!(
        "Hi, this is customer {i}. Please update my contact e-mail to customer{i}@example.com and my phone to \
         +1 (415) 555-01{:02}. I also have a question about the delivery of order {} which has not arrived yet; \
         the tracking page has said 'in transit' for six days. Could you check with the carrier and let me know \
         what the options are? Thanks.",
        i % 100,
        4000 + i
    )
}

async fn run_one(
    client: &reqwest::Client,
    url: &str,
    body: &Value,
    auth: bool,
    stream: bool,
) -> Result<Duration, String> {
    let start = Instant::now();
    let mut req = client.post(url).json(body);
    if auth {
        req = req.bearer_auth(BENCH_KEY);
    }
    let resp = req.send().await.map_err(|e| e.to_string())?;
    if !resp.status().is_success() {
        return Err(format!("status {}", resp.status()));
    }
    if stream {
        let mut s = resp.bytes_stream();
        while let Some(chunk) = s.next().await {
            chunk.map_err(|e| e.to_string())?;
        }
    } else {
        resp.bytes().await.map_err(|e| e.to_string())?;
    }
    Ok(start.elapsed())
}

fn pct(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let rank = ((p / 100.0) * sorted.len() as f64).ceil() as usize;
    sorted[rank.clamp(1, sorted.len()) - 1]
}

async fn load(
    client: &reqwest::Client,
    url: &str,
    make: &(dyn Fn(usize) -> Value + Sync),
    auth: bool,
    stream: bool,
    cfg: BenchConfig,
) -> Latency {
    let run = |n: usize, offset: usize| {
        futures::stream::iter(0..n)
            .map(move |i| {
                let body = make(offset + i);
                async move { run_one(client, url, &body, auth, stream).await }
            })
            .buffer_unordered(cfg.concurrency.max(1))
            .collect::<Vec<_>>()
    };
    let _ = run(cfg.warmup, 1_000_000).await;
    let started = Instant::now();
    let results = run(cfg.requests, 0).await;
    let wall = started.elapsed().as_secs_f64();
    let errors = results.iter().filter(|r| r.is_err()).count();
    let mut ms: Vec<f64> = results.into_iter().filter_map(Result::ok).map(|d| d.as_secs_f64() * 1000.0).collect();
    ms.sort_by(f64::total_cmp);
    let r3 = |v: f64| (v * 1000.0).round() / 1000.0;
    Latency {
        p50_ms: r3(pct(&ms, 50.0)),
        p99_ms: r3(pct(&ms, 99.0)),
        mean_ms: r3(ms.iter().sum::<f64>() / ms.len().max(1) as f64),
        rps: (cfg.requests as f64 / wall).round(),
        errors,
    }
}

/// Runs the benchmark.
pub async fn run(cfg: BenchConfig) -> anyhow::Result<BenchReport> {
    let standin_addr = spawn(standin::router(Duration::ZERO)).await?;
    let mut config = Config::from_source(&HashMap::<String, String>::new()).map_err(|e| anyhow::anyhow!(e.0))?;
    config.instance_id = "bench".into();
    config.decisions_memory = 1_000_000;
    let state = AppState::offline(
        config,
        bench_policy(standin_addr.port()),
        Registry::new(Arc::new(|_| None), RetrySettings::default()),
    );
    let proxy_addr = spawn(router(state.clone())).await?;
    let client = reqwest::Client::builder().pool_max_idle_per_host(cfg.concurrency * 2).tcp_nodelay(true).build()?;

    let chat = |stream: bool| {
        move |i: usize| {
            json!({"model": "guard-standin", "stream": stream, "messages": [
            {"role": "system", "content": "You are a helpful support assistant."},
            {"role": "user", "content": prompt(i)}]})
        }
    };
    let msgs = |i: usize| json!({"model": "guard-standin", "max_tokens": 256, "messages": [{"role": "user", "content": prompt(i)}]});
    let scenarios: Vec<ScenarioSpec> = vec![
        ("chat_completions", "/v1/chat/completions".into(), Box::new(chat(false)), false),
        ("chat_completions_stream", "/v1/chat/completions".into(), Box::new(chat(true)), true),
        ("messages", "/v1/messages".into(), Box::new(msgs), false),
    ];
    let mut out = Vec::new();
    for (name, path, make, stream) in &scenarios {
        let direct = load(&client, &format!("http://{standin_addr}{path}"), make.as_ref(), false, *stream, cfg).await;
        let proxied = load(&client, &format!("http://{proxy_addr}{path}"), make.as_ref(), true, *stream, cfg).await;
        let r3 = |v: f64| (v * 1000.0).round() / 1000.0;
        out.push(Scenario {
            name: name.to_string(),
            added_p50_ms: r3(proxied.p50_ms - direct.p50_ms),
            added_p99_ms: r3(proxied.p99_ms - direct.p99_ms),
            direct,
            proxied,
        });
    }
    Ok(BenchReport {
        concurrency: cfg.concurrency,
        requests: cfg.requests,
        cpus: std::thread::available_parallelism().map_or(1, |n| n.get()),
        scenarios: out,
        decisions_recorded: state.recorder.memory().len(),
    })
}

/// A plain text table.
pub fn render(r: &BenchReport) -> String {
    let mut s = format!(
        "Added latency, {} requests per target at concurrency {} ({} CPUs)\n{:<26}{:>12}{:>12}{:>12}{:>12}{:>12}{:>12}\n",
        r.requests,
        r.concurrency,
        r.cpus,
        "scenario",
        "direct p50",
        "proxy p50",
        "added p50",
        "direct p99",
        "proxy p99",
        "added p99"
    );
    for sc in &r.scenarios {
        s.push_str(&format!(
            "{:<26}{:>12.3}{:>12.3}{:>12.3}{:>12.3}{:>12.3}{:>12.3}\n",
            sc.name,
            sc.direct.p50_ms,
            sc.proxied.p50_ms,
            sc.added_p50_ms,
            sc.direct.p99_ms,
            sc.proxied.p99_ms,
            sc.added_p99_ms
        ));
    }
    let errors: usize = r.scenarios.iter().map(|s| s.direct.errors + s.proxied.errors).sum();
    s.push_str(&format!(
        "errors: {errors}; decisions recorded by the proxy: {}\n(all times in ms)\n",
        r.decisions_recorded
    ));
    s
}

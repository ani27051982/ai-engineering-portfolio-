// Author: Animesh Kumar Dubey

//! `vse`: the vector search engine service and its tools.

use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, bail};
use clap::{Parser, Subcommand, ValueEnum};
use rdkafka::producer::FutureRecord;
use rdkafka::util::Timeout;
use serde_json::json;

use vse::app;
use vse::bench::{self, BenchConfig};
use vse::config::{Config, ProcessEnv, VarSource};
use vse::corpus;
use vse::engine::{AskRequest, AskResponse, CreateCollection, Engine, SearchQuery, TextDocument};
use vse::eval;
use vse::events::ingest::record_key;
use vse::events::{IngestOp, VectorUpsertMessage};
use vse::index::Metric;

#[derive(Parser)]
#[command(name = "vse", version, about = "Vector search engine with an HNSW index and grounded answers")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run the HTTP service (configuration from the environment).
    Serve,
    /// Apply database migrations (needs DATABASE_URL).
    Migrate,
    /// Recall and throughput sweep over ef_search on synthetic data.
    Bench(BenchArgs),
    /// Load the bundled corpus (or a directory of Markdown files) into a collection.
    Ingest(IngestArgs),
    /// Ask a question; in memory mode the bundled corpus is loaded first.
    Ask(AskArgs),
    /// Search a collection by text.
    Search(SearchArgs),
    /// Evaluate retrieval (HNSW vs exact) and answers on the labelled questions.
    Eval(EvalArgs),
}

#[derive(clap::Args)]
struct BenchArgs {
    /// Small, fast configuration for CI.
    #[arg(long)]
    quick: bool,
    /// Vectors to index.
    #[arg(long)]
    n: Option<usize>,
    /// Dimension.
    #[arg(long)]
    dim: Option<usize>,
    /// Queries.
    #[arg(long)]
    queries: Option<usize>,
    /// Neighbours per query.
    #[arg(long, default_value_t = 10)]
    k: usize,
    /// HNSW M.
    #[arg(long, default_value_t = 16)]
    m: usize,
    /// HNSW ef_construction.
    #[arg(long, default_value_t = 200)]
    ef_construction: usize,
    /// ef_search values, comma separated.
    #[arg(long, value_delimiter = ',')]
    ef: Option<Vec<usize>>,
    /// Threads for the throughput column.
    #[arg(long)]
    threads: Option<usize>,
    /// Metric: cosine, dot or l2.
    #[arg(long, default_value = "cosine")]
    metric: Metric,
    /// Spread of points around their cluster centre (larger is harder).
    #[arg(long)]
    spread: Option<f64>,
    /// Number of clusters in the synthetic data.
    #[arg(long)]
    clusters: Option<usize>,
    /// Also write the report as JSON to this file.
    #[arg(long)]
    json: Option<PathBuf>,
    /// Also time exact pgvector queries on the same data (needs DATABASE_URL).
    #[arg(long)]
    pgvector: bool,
}

#[derive(Clone, Copy, ValueEnum)]
enum Via {
    /// Write through the store configured by DATABASE_URL (memory when unset).
    Direct,
    /// POST to a running service.
    Http,
    /// Produce to the ingestion topic (KAFKA_BROKERS) for the consumer to apply.
    Kafka,
}

#[derive(clap::Args)]
struct IngestArgs {
    /// Collection.
    #[arg(long, default_value = "larkspur")]
    collection: String,
    /// Directory of Markdown files instead of the bundled corpus.
    #[arg(long)]
    dir: Option<PathBuf>,
    /// How to write.
    #[arg(long, value_enum, default_value = "direct")]
    via: Via,
    /// Service URL for `--via http`.
    #[arg(long, env = "VSE_URL", default_value = "http://localhost:8080")]
    url: String,
    /// API key for `--via http`.
    #[arg(long, env = "VSE_API_KEY")]
    api_key: Option<String>,
}

#[derive(clap::Args)]
struct AskArgs {
    /// The question.
    question: String,
    /// Collection.
    #[arg(long, default_value = "larkspur")]
    collection: String,
    /// Passages to retrieve.
    #[arg(long)]
    k: Option<usize>,
    /// Ask a running service instead of an in-process engine.
    #[arg(long, env = "VSE_URL")]
    url: Option<String>,
    /// API key for `--url`.
    #[arg(long, env = "VSE_API_KEY")]
    api_key: Option<String>,
    /// Print the full JSON response.
    #[arg(long)]
    json: bool,
}

#[derive(clap::Args)]
struct SearchArgs {
    /// Query text.
    text: String,
    /// Collection.
    #[arg(long, default_value = "larkspur")]
    collection: String,
    /// Results.
    #[arg(long, default_value_t = 5)]
    k: usize,
    /// Beam width.
    #[arg(long)]
    ef: Option<usize>,
}

#[derive(clap::Args)]
struct EvalArgs {
    /// Collection (loaded with the bundled corpus when missing).
    #[arg(long, default_value = "larkspur")]
    collection: String,
    /// Documents scored per question.
    #[arg(long, default_value_t = 5)]
    k: usize,
    /// Questions file (JSON lines) instead of the bundled questions.
    #[arg(long)]
    questions: Option<PathBuf>,
    /// Also write the report as JSON to this file.
    #[arg(long)]
    json: Option<PathBuf>,
}

/// The process environment with defaults suited to one-off CLI commands: no API keys
/// are needed and logs are text.
struct CliEnv(HashMap<&'static str, &'static str>);

impl VarSource for CliEnv {
    fn var(&self, name: &str) -> Option<String> {
        ProcessEnv.var(name).or_else(|| self.0.get(name).map(|v| v.to_string()))
    }
}

fn cli_config() -> anyhow::Result<Config> {
    let env = CliEnv(HashMap::from([("VSE_ALLOW_ANONYMOUS", "true"), ("LOG_FORMAT", "text")]));
    let cfg = Config::from_source(&env)?;
    app::init_tracing(false, "warn");
    Ok(cfg)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Command::Serve => {
            let cfg = Config::from_env()?;
            app::init_tracing(cfg.log_json, "info");
            app::serve(cfg).await
        }
        Command::Migrate => {
            let cfg = cli_config()?;
            let store = app::pg_store(&cfg)?.context("DATABASE_URL is not set")?;
            let applied = store.migrate().await?;
            println!("{}", json!({"applied": applied}));
            Ok(())
        }
        Command::Bench(a) => run_bench(a).await,
        Command::Ingest(a) => ingest(cli_config()?, a).await,
        Command::Ask(a) => ask(cli_config()?, a).await,
        Command::Search(a) => {
            let cfg = cli_config()?;
            let engine = local_engine(&cfg, &a.collection).await?;
            let r = engine
                .search(&a.collection, SearchQuery { text: Some(a.text), k: Some(a.k), ef: a.ef, ..Default::default() })
                .await?;
            for (i, h) in r.hits.iter().enumerate() {
                let preview: String = h.text.as_deref().unwrap_or("").chars().take(100).collect();
                println!("{:>2}. {:.3}  {}#{}  {}", i + 1, h.score, h.id, h.chunk, preview);
            }
            println!(
                "strategy={} ef={} distances={} index_us={}",
                r.stats.strategy, r.stats.ef, r.stats.distance_computations, r.stats.index_micros
            );
            Ok(())
        }
        Command::Eval(a) => {
            // The evaluation times the index itself, so the result cache stays out of it.
            let cfg = Config { redis_url: None, ..cli_config()? };
            let engine = local_engine(&cfg, &a.collection).await?;
            let questions = match &a.questions {
                Some(p) => corpus::parse_questions(&std::fs::read_to_string(p)?)?,
                None => corpus::questions(),
            };
            let report = eval::run(&engine, &a.collection, &questions, a.k).await?;
            print!("{}", eval::table(&report));
            if let Some(path) = a.json {
                std::fs::write(&path, serde_json::to_string_pretty(&report)?)?;
                println!("\nJSON report written to {}", path.display());
            }
            Ok(())
        }
    }
}

async fn run_bench(a: BenchArgs) -> anyhow::Result<()> {
    let base = if a.quick { BenchConfig::quick() } else { BenchConfig::default() };
    let cfg = BenchConfig {
        n: a.n.unwrap_or(base.n),
        dim: a.dim.unwrap_or(base.dim),
        queries: a.queries.unwrap_or(base.queries),
        k: a.k,
        m: a.m,
        ef_construction: a.ef_construction,
        ef: a.ef.unwrap_or(base.ef),
        threads: a.threads.unwrap_or(base.threads),
        metric: a.metric,
        spread: a.spread.unwrap_or(base.spread),
        clusters: a.clusters.unwrap_or(base.clusters),
        ..base
    };
    if cfg.n == 0 || cfg.queries == 0 || cfg.ef.is_empty() {
        bail!("n, queries and ef must not be empty");
    }
    eprintln!("building an index of {} vectors (dim {}) ...", cfg.n, cfg.dim);
    let run_cfg = cfg.clone();
    let mut report = tokio::task::spawn_blocking(move || bench::run(&run_cfg)).await?.map_err(anyhow::Error::msg)?;
    if a.pgvector {
        let env = cli_config()?;
        let store = app::pg_store(&env)?.context("--pgvector needs DATABASE_URL")?;
        store.migrate().await?;
        eprintln!("loading {} vectors into pgvector ...", cfg.n);
        let pg = bench::pgvector_compare(&cfg, &store, 200).await.map_err(anyhow::Error::msg)?;
        report.pgvector = Some(pg);
    }
    print!("{}", bench::table(&report));
    let json = serde_json::to_string_pretty(&report)?;
    match a.json {
        Some(path) => {
            std::fs::write(&path, &json)?;
            println!("\nJSON report written to {}", path.display());
        }
        None => println!("\n{json}"),
    }
    Ok(())
}

/// An engine over the configured store; the bundled corpus is loaded when the
/// collection does not exist (always the case in memory mode).
async fn local_engine(cfg: &Config, collection: &str) -> anyhow::Result<std::sync::Arc<Engine>> {
    let built = app::build(cfg, false).await?;
    built.engine.load().await?;
    if built.engine.collection(collection).is_err() {
        let r = app::seed(&built.engine, collection).await?;
        eprintln!(
            "collection {collection:?} not found in the {} store; loaded the bundled corpus ({} documents, {} chunks)",
            built.engine.store().kind(),
            r.upserted.len(),
            r.chunks
        );
    }
    Ok(built.engine)
}

fn documents(dir: &Option<PathBuf>) -> anyhow::Result<Vec<TextDocument>> {
    Ok(match dir {
        Some(d) => corpus::documents_from_dir(d).with_context(|| format!("reading {}", d.display()))?,
        None => corpus::documents(),
    })
}

async fn ensure_collection(engine: &Engine, name: &str) -> anyhow::Result<()> {
    if engine.collection(name).is_err() {
        engine.create_collection(CreateCollection { name: name.to_string(), ..Default::default() }).await?;
    }
    Ok(())
}

async fn ingest(cfg: Config, a: IngestArgs) -> anyhow::Result<()> {
    let docs = documents(&a.dir)?;
    match a.via {
        Via::Direct => {
            let built = app::build(&cfg, true).await?;
            if let Some(k) = &cfg.kafka {
                // Only the change events need them; the write itself goes to the store.
                if let Err(e) = app::create_topics(k).await {
                    eprintln!("warning: {e}; other replicas will notice this write with their next check");
                }
            }
            built.engine.load().await?;
            ensure_collection(&built.engine, &a.collection).await?;
            let r = built.engine.upsert_documents(&a.collection, docs).await?;
            let saved = built.engine.snapshot_changed().await;
            println!(
                "{}",
                json!({"store": built.engine.store().kind(), "collection": a.collection, "version": r.version,
                       "upserted": r.upserted.len(), "unchanged": r.unchanged.len(), "chunks": r.chunks,
                       "snapshots": saved})
            );
            if built.engine.store().kind() == "memory" {
                eprintln!("note: memory store; the data is gone when this process exits (set DATABASE_URL to keep it)");
            }
            if let Some(k) = &built.kafka {
                k.flush(Duration::from_secs(5));
            }
        }
        Via::Http => {
            let client = reqwest::Client::new();
            let auth = |rb: reqwest::RequestBuilder| match &a.api_key {
                Some(k) => rb.bearer_auth(k),
                None => rb,
            };
            let base = a.url.trim_end_matches('/');
            let resp =
                auth(client.post(format!("{base}/v1/collections"))).json(&json!({"name": a.collection})).send().await?;
            if !(resp.status().is_success() || resp.status() == reqwest::StatusCode::CONFLICT) {
                bail!("creating the collection: HTTP {}: {}", resp.status(), resp.text().await?);
            }
            let (mut upserted, mut chunks) = (0usize, 0usize);
            for batch in docs.chunks(10) {
                let resp = auth(client.post(format!("{base}/v1/collections/{}/documents", a.collection)))
                    .json(&json!({"documents": batch}))
                    .send()
                    .await?;
                if !resp.status().is_success() {
                    bail!("HTTP {}: {}", resp.status(), resp.text().await?);
                }
                let r: serde_json::Value = resp.json().await?;
                upserted += r["upserted"].as_array().map_or(0, |a| a.len());
                chunks += r["chunks"].as_u64().unwrap_or(0) as usize;
            }
            println!("{}", json!({"collection": a.collection, "upserted": upserted, "chunks": chunks}));
        }
        Via::Kafka => {
            let k = cfg.kafka.as_ref().context("KAFKA_BROKERS is not set")?;
            app::create_topics(k).await?;
            if cfg.database_url.is_some() {
                let built = app::build(&cfg, true).await?;
                built.engine.load().await?;
                ensure_collection(&built.engine, &a.collection).await?;
            } else {
                eprintln!("note: the collection must already exist in the service's store");
            }
            let producer = vse::events::kafka::producer(k)?;
            let topic = k.upsert_topic();
            for d in &docs {
                let msg = VectorUpsertMessage {
                    event_id: Some(uuid::Uuid::new_v4().to_string()),
                    op: IngestOp::Upsert,
                    collection: a.collection.clone(),
                    id: d.id.clone(),
                    title: d.title.clone(),
                    text: Some(d.text.clone()),
                    vector: None,
                    metadata: Some(d.metadata.clone()),
                    produced_at: Some(chrono::Utc::now().to_rfc3339()),
                };
                let payload = serde_json::to_vec(&msg)?;
                let key = record_key(&a.collection, &d.id);
                producer
                    .send(FutureRecord::to(&topic).key(&key).payload(&payload), Timeout::After(Duration::from_secs(30)))
                    .await
                    .map_err(|(e, _)| anyhow::anyhow!("producing {key}: {e}"))?;
            }
            println!("{}", json!({"topic": topic, "produced": docs.len()}));
        }
    }
    Ok(())
}

fn print_answer(r: &AskResponse) {
    println!("{}", r.answer);
    if r.refused {
        println!("\n(refused: {})", r.reason.as_deref().unwrap_or("no reason given"));
    }
    if !r.citations.is_empty() {
        println!();
        for c in &r.citations {
            println!("[{}] {} ({}#{}): {}", c.n, c.title.as_deref().unwrap_or(&c.id), c.id, c.chunk, c.snippet);
        }
    }
    println!("\nsupport={:.3} min_support={:.2} generator={}", r.support, r.min_support, r.generator);
}

async fn ask(cfg: Config, a: AskArgs) -> anyhow::Result<()> {
    let req = AskRequest { question: a.question.clone(), k: a.k, ..Default::default() };
    let resp: AskResponse = match &a.url {
        Some(url) => {
            let mut rb = reqwest::Client::new()
                .post(format!("{}/v1/collections/{}/ask", url.trim_end_matches('/'), a.collection))
                .json(&req);
            if let Some(k) = &a.api_key {
                rb = rb.bearer_auth(k);
            }
            let r = rb.send().await?;
            if !r.status().is_success() {
                bail!("HTTP {}: {}", r.status(), r.text().await?);
            }
            r.json().await?
        }
        None => {
            let engine = local_engine(&cfg, &a.collection).await?;
            engine.ask(&a.collection, req).await?
        }
    };
    if a.json {
        println!("{}", serde_json::to_string_pretty(&resp)?);
    } else {
        print_answer(&resp);
    }
    Ok(())
}

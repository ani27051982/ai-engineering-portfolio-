// Author: Animesh Kumar Dubey

//! Wiring: builds the engine from [`Config`] and runs the HTTP service with its
//! background tasks (snapshots, reconciliation, Kafka consumers) and graceful shutdown.

use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Context;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{error, info, warn};

use crate::api::{self, AppState, Auth, HttpLimits, RateLimiter};
use crate::cache::RedisCache;
use crate::config::{Config, EmbeddingsProvider, KafkaSettings, LlmProvider};
use crate::corpus;
use crate::embed::{Embedder, HashingEmbedder, OpenAiEmbedder};
use crate::engine::{CreateCollection, Engine, EngineError, WriteResponse};
use crate::events::kafka::{self, IngestOptions, KafkaEvents};
use crate::events::{EventSink, NoopEvents};
use crate::llm::{AnthropicMessages, ExtractiveAnswerer, Generator, OpenAiChat};
use crate::metrics::Metrics;
use crate::models::ModelHttp;
use crate::store::postgres::PgOptions;
use crate::store::{MemoryStore, PgStore, Store};

/// Sets up `tracing`: JSON lines or human readable text, filtered by `RUST_LOG`
/// (default `default_filter`).
pub fn init_tracing(json: bool, default_filter: &str) {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(default_filter));
    let builder = tracing_subscriber::fmt().with_env_filter(filter).with_writer(std::io::stderr);
    let _ =
        if json { builder.json().flatten_event(true).with_current_span(false).try_init() } else { builder.try_init() };
}

/// Opens the Postgres store described by the config.
pub fn pg_store(cfg: &Config) -> anyhow::Result<Option<PgStore>> {
    let Some(url) = &cfg.database_url else { return Ok(None) };
    let store = PgStore::connect(&PgOptions {
        url: url.clone(),
        schema: cfg.db_schema.clone(),
        pool_max: cfg.db_pool_max,
        ca_file: cfg.database_ca_file.clone(),
    })?;
    Ok(Some(store))
}

/// Builds the embedder.
pub fn embedder(cfg: &Config) -> anyhow::Result<Arc<dyn Embedder>> {
    let m = &cfg.models;
    Ok(match m.embeddings {
        EmbeddingsProvider::Hashing => Arc::new(HashingEmbedder::new(m.hashing_dim)),
        EmbeddingsProvider::OpenAi => Arc::new(OpenAiEmbedder::new(
            ModelHttp::new(&m.openai_base_url, m.timeout)?,
            m.openai_api_key.clone().context("OPENAI_API_KEY")?,
            m.openai_embed_model.clone(),
            m.openai_embed_dim,
        )),
    })
}

/// Builds the answer generator.
pub fn generator(cfg: &Config) -> anyhow::Result<Arc<dyn Generator>> {
    let m = &cfg.models;
    Ok(match m.llm {
        LlmProvider::Extractive => Arc::new(ExtractiveAnswerer),
        LlmProvider::OpenAi => Arc::new(OpenAiChat::new(
            ModelHttp::new(&m.openai_base_url, m.timeout)?,
            m.openai_api_key.clone().context("OPENAI_API_KEY")?,
            m.openai_model.clone(),
        )),
        LlmProvider::Anthropic => Arc::new(AnthropicMessages::new(
            ModelHttp::new(&m.anthropic_base_url, m.timeout)?,
            m.anthropic_api_key.clone().context("ANTHROPIC_API_KEY")?,
            m.anthropic_model.clone(),
        )),
    })
}

/// Everything `serve` and the CLI need.
pub struct Built {
    /// The engine (collections not loaded yet).
    pub engine: Arc<Engine>,
    /// The Redis client, when configured.
    pub redis: Option<RedisCache>,
    /// The Kafka sink, when configured.
    pub kafka: Option<Arc<KafkaEvents>>,
}

/// Wait between attempts to reach Redis or to create the Kafka topics after a failed start.
const RETRY_EVERY: Duration = Duration::from_secs(5);

/// Creates the missing Kafka topics when `KAFKA_CREATE_TOPICS` asks for it.
pub async fn create_topics(k: &KafkaSettings) -> anyhow::Result<()> {
    if k.create_topics {
        kafka::ensure_topics(k, &kafka::service_topics(k), Duration::from_secs(30))
            .await
            .map_err(|e| anyhow::anyhow!("creating Kafka topics: {e}"))?;
    }
    Ok(())
}

/// Connects the store and builds the engine. Redis and Kafka are not needed to start: both
/// clients connect in the background when the server is away.
pub async fn build(cfg: &Config, with_events: bool) -> anyhow::Result<Built> {
    let store: Arc<dyn Store> = match pg_store(cfg)? {
        Some(pg) => {
            if cfg.migrate_on_start {
                let applied = pg.migrate().await?;
                info!(applied = ?applied, "migrations checked");
            }
            Arc::new(pg)
        }
        None => Arc::new(MemoryStore::new()),
    };
    let redis = match &cfg.redis_url {
        Some(url) => Some(
            RedisCache::connect_or_retry(url, &cfg.redis_key_prefix, cfg.redis_ca_pem.as_deref(), RETRY_EVERY)
                .await
                .context("REDIS_URL")?,
        ),
        None => None,
    };
    let mut kafka_sink = None;
    if let (Some(k), true) = (&cfg.kafka, with_events) {
        kafka_sink = Some(Arc::new(KafkaEvents::new(k)?));
    }
    let events: Arc<dyn EventSink> = match &kafka_sink {
        Some(s) => s.clone(),
        None => Arc::new(NoopEvents),
    };
    let engine = Arc::new(Engine::new(
        store,
        embedder(cfg)?,
        generator(cfg)?,
        events,
        redis.clone(),
        Metrics::new(),
        cfg.engine.clone(),
    ));
    Ok(Built { engine, redis, kafka: kafka_sink })
}

/// Creates `collection` (if missing) and loads the bundled corpus into it.
pub async fn seed(engine: &Engine, collection: &str) -> Result<WriteResponse, EngineError> {
    if engine.collection(collection).is_err() {
        match engine.create_collection(CreateCollection { name: collection.into(), ..Default::default() }).await {
            Ok(_) | Err(EngineError::Conflict(_)) => {}
            Err(e) => return Err(e),
        }
    }
    engine.upsert_documents(collection, corpus::documents()).await
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let term = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut s) => {
                s.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {},
        _ = term => {},
    }
    info!("shutdown signal received");
}

fn spawn_loop<F, Fut>(name: &'static str, every: Duration, mut stop: watch::Receiver<bool>, mut f: F) -> JoinHandle<()>
where
    F: FnMut() -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send,
{
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(every);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        tick.tick().await;
        loop {
            tokio::select! {
                _ = stop.changed() => break,
                _ = tick.tick() => f().await,
            }
        }
        info!(task = name, "background task stopped");
    })
}

/// Runs a consumer until shutdown; one that ends with an error is started again after a
/// wait of 1 s, 2 s and so on up to 30 s. A run of a minute resets the wait.
async fn supervise<F, Fut>(name: &'static str, metrics: Metrics, mut stop: watch::Receiver<bool>, mut run: F)
where
    F: FnMut(watch::Receiver<bool>) -> Fut,
    Fut: Future<Output = Result<(), String>>,
{
    let mut wait = Duration::from_secs(1);
    while !*stop.borrow() {
        let started = Instant::now();
        let Err(err) = run(stop.clone()).await else { break };
        if started.elapsed() > Duration::from_secs(60) {
            wait = Duration::from_secs(1);
        }
        metrics.consumer_restarts.with_label_values(&[name]).inc();
        error!(consumer = name, error = %err, wait_secs = wait.as_secs(), "consumer ended with an error; starting it again");
        tokio::select! {
            _ = stop.changed() => break,
            () = tokio::time::sleep(wait) => wait = (wait * 2).min(Duration::from_secs(30)),
        }
    }
}

/// Runs the HTTP service until SIGTERM or Ctrl-C.
pub async fn serve(cfg: Config) -> anyhow::Result<()> {
    info!(config = %cfg.summary(), "starting");
    let built = build(&cfg, true).await?;
    let engine = built.engine.clone();
    engine.load().await?;
    if let Some(name) = &cfg.seed_collection {
        let empty = engine.collection(name).map(|c| c.info().documents == 0).unwrap_or(true);
        if empty {
            let r = seed(&engine, name).await?;
            info!(collection = %name, documents = r.upserted.len(), "seeded the bundled corpus");
        }
    }

    let (stop_tx, stop_rx) = watch::channel(false);
    let mut tasks: Vec<JoinHandle<()>> = Vec::new();
    {
        let e = engine.clone();
        tasks.push(spawn_loop("snapshots", cfg.snapshot_interval, stop_rx.clone(), move || {
            let e = e.clone();
            async move {
                let saved = e.snapshot_changed().await;
                if !saved.is_empty() {
                    info!(collections = ?saved, "snapshots saved");
                }
            }
        }));
    }
    if cfg.database_url.is_some() {
        let e = engine.clone();
        tasks.push(spawn_loop("reconcile", cfg.reconcile_interval, stop_rx.clone(), move || {
            let e = e.clone();
            async move {
                if let Err(err) = e.reconcile().await {
                    warn!(error = %err, "reconcile failed");
                }
            }
        }));
    }
    if let Some(k) = &cfg.kafka {
        // The consumers start after the first attempt to create the topics, successful or not.
        let (tried_tx, tried_rx) = watch::channel(false);
        let (k2, mut stop) = (k.clone(), stop_rx.clone());
        tasks.push(tokio::spawn(async move {
            loop {
                let result = tokio::select! {
                    _ = stop.changed() => break,
                    r = create_topics(&k2) => r,
                };
                let _ = tried_tx.send(true);
                let Err(err) = result else { break };
                warn!(error = %err, "no topics yet; trying again");
                tokio::select! {
                    _ = stop.changed() => break,
                    () = tokio::time::sleep(RETRY_EVERY) => {}
                }
            }
        }));
        if k.ingest_enabled {
            let (e, k2, rx, mut tried) = (engine.clone(), k.clone(), stop_rx.clone(), tried_rx.clone());
            tasks.push(tokio::spawn(async move {
                let _ = tried.wait_for(|t| *t).await;
                supervise("ingest", e.metrics().clone(), rx, |rx| {
                    let (e, k) = (e.clone(), k2.clone());
                    async move { kafka::run_ingest(e, k.clone(), IngestOptions::from_settings(&k), rx).await.map(|_| ()) }
                })
                .await;
            }));
        }
        if k.sync_enabled && cfg.database_url.is_some() {
            let (e, k2, rx, mut tried) = (engine.clone(), k.clone(), stop_rx.clone(), tried_rx);
            let group = format!("vse-sync-{}", cfg.engine.instance_id);
            tasks.push(tokio::spawn(async move {
                let _ = tried.wait_for(|t| *t).await;
                supervise("sync", e.metrics().clone(), rx, |rx| {
                    kafka::run_sync(e.clone(), k2.clone(), group.clone(), rx)
                })
                .await;
            }));
        }
    }

    let state = AppState {
        engine: engine.clone(),
        auth: Arc::new(Auth::new(&cfg.api_keys, cfg.allow_anonymous)),
        limiter: Arc::new(RateLimiter::new(built.redis.clone(), cfg.rate_limit.rps, cfg.rate_limit.burst)),
    };
    let app =
        api::router(state, HttpLimits { max_body_bytes: cfg.max_body_bytes, request_timeout: cfg.request_timeout });
    let listener =
        tokio::net::TcpListener::bind(cfg.http_addr).await.with_context(|| format!("binding {}", cfg.http_addr))?;
    info!(addr = %cfg.http_addr, "listening");
    axum::serve(listener, app).with_graceful_shutdown(shutdown_signal()).await?;

    info!("draining background tasks");
    let _ = stop_tx.send(true);
    for t in tasks {
        if tokio::time::timeout(Duration::from_secs(15), t).await.is_err() {
            warn!("a background task did not stop in time");
        }
    }
    let saved = engine.snapshot_changed().await;
    info!(collections = ?saved, "final snapshots saved");
    if let Some(k) = &built.kafka {
        k.flush(Duration::from_secs(5));
    }
    info!("stopped");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering};

    #[tokio::test(start_paused = true)]
    async fn a_failed_consumer_is_started_again_until_shutdown() {
        let (tx, rx) = watch::channel(false);
        let metrics = Metrics::new();
        let runs = AtomicU32::new(0);
        supervise("ingest", metrics.clone(), rx, |_| {
            let n = runs.fetch_add(1, Ordering::SeqCst);
            if n == 3 {
                let _ = tx.send(true);
            }
            async { Err("the broker went away".to_string()) }
        })
        .await;
        assert_eq!(runs.load(Ordering::SeqCst), 4);
        assert_eq!(metrics.consumer_restarts.with_label_values(&["ingest"]).get(), 4);
    }
}

// Author: Animesh Kumar Dubey

//! Application state, the router, startup and shutdown.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::Context;
use axum::Json;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{HeaderValue, Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use parking_lot::Mutex;
use serde_json::json;
use tokio::sync::watch;
use tower_http::cors::{AllowOrigin, CorsLayer};
use tower_http::timeout::TimeoutLayer;
use tower_http::trace::TraceLayer;
use tracing::{info, warn};

use crate::config::Config;
use crate::decisions::kafka::{DecisionProducer, ensure_topics, service_topics};
use crate::decisions::recorder::Sink;
use crate::decisions::{MemoryLog, Recorder};
use crate::detect::injection::InjectionModel;
use crate::limits::{Limits, connect_redis};
use crate::metrics::Metrics;
use crate::policy::PolicySet;
use crate::policy::store::PolicyStore;
use crate::store::{PgOptions, PgStore};
use crate::upstream::{Registry, RetrySettings};
use crate::{admin, proxy};

/// Everything a request needs.
pub struct AppState {
    /// Settings.
    pub config: Arc<Config>,
    /// Policies (hot reloaded).
    pub policies: Arc<PolicyStore>,
    /// Upstreams with their breakers.
    pub registry: Arc<Registry>,
    synced: Mutex<String>,
    /// Rate limits and budgets.
    pub limits: Arc<Limits>,
    /// Decision recorder.
    pub recorder: Recorder,
    /// Postgres, when configured (decision queries).
    pub store: Option<PgStore>,
    /// Metrics.
    pub metrics: Arc<Metrics>,
    /// The injection model.
    pub injection: &'static InjectionModel,
    /// False while shutting down.
    pub accepting: AtomicBool,
}

impl std::fmt::Debug for AppState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AppState").field("instance", &self.config.instance_id).finish()
    }
}

impl AppState {
    /// State without external services: the given policies, the in-process limits,
    /// decisions in memory. Used by tests, `guard bench` and offline runs.
    pub fn offline(config: Config, set: PolicySet, registry: Registry) -> Arc<Self> {
        let metrics = Arc::new(Metrics::new());
        let memory = Arc::new(MemoryLog::new(config.decisions_memory));
        let state = Arc::new(Self {
            config: Arc::new(config),
            policies: Arc::new(PolicyStore::fixed(set)),
            registry: Arc::new(registry),
            synced: Mutex::new(String::new()),
            limits: Arc::new(Limits::local()),
            recorder: Recorder::memory_only(memory, metrics.clone()),
            store: None,
            metrics,
            injection: InjectionModel::builtin(),
            accepting: AtomicBool::new(true),
        });
        state.ensure_synced(&state.policies.current());
        state
    }

    /// Brings the upstream registry in line with a policy set (after a reload).
    pub fn ensure_synced(&self, set: &PolicySet) {
        let mut synced = self.synced.lock();
        if *synced != set.version {
            self.registry.sync(set);
            self.metrics.policy_loaded.set(set.loaded_at.timestamp());
            if !synced.is_empty() {
                self.metrics.policy_reloads.with_label_values(&["applied"]).inc();
            }
            *synced = set.version.clone();
        }
    }

    /// Updates the breaker gauges.
    pub fn update_breaker_gauges(&self) {
        for s in self.registry.status() {
            let v = match s.breaker {
                "closed" => 0,
                "half_open" | "half-open" => 1,
                _ => 2,
            };
            self.metrics.breaker_state.with_label_values(&[&s.id]).set(v);
        }
    }
}

async fn healthz() -> impl IntoResponse {
    Json(json!({"status": "ok"}))
}

async fn readyz(State(state): State<Arc<AppState>>) -> Response {
    let mut checks = serde_json::Map::new();
    let mut ok = state.accepting.load(Ordering::Relaxed);
    checks.insert("accepting".into(), json!(ok));
    checks.insert("policies".into(), json!(state.policies.current().version));
    if let Some(store) = &state.store {
        let up = store.ping().await;
        ok &= up;
        checks.insert("postgres".into(), json!(up));
    }
    if let Some(up) = state.limits.redis_ok().await {
        // Redis down degrades to per-replica limits; it does not take the proxy out.
        checks.insert("redis".into(), json!(up));
    }
    checks.insert("decisions_sink".into(), json!(state.recorder.sink_kind()));
    let status = if ok { StatusCode::OK } else { StatusCode::SERVICE_UNAVAILABLE };
    (status, Json(json!({"ready": ok, "checks": checks}))).into_response()
}

async fn metrics(State(state): State<Arc<AppState>>) -> Response {
    state.update_breaker_gauges();
    ([(header::CONTENT_TYPE, "text/plain; version=0.0.4")], state.metrics.render()).into_response()
}

/// The HTTP router.
pub fn router(state: Arc<AppState>) -> axum::Router {
    let admin = admin::routes().layer(axum::middleware::from_fn_with_state(state.clone(), admin::require_admin));
    let mut app = axum::Router::new()
        .route("/v1/chat/completions", post(proxy::chat_completions))
        .route("/v1/messages", post(proxy::messages))
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/metrics", get(metrics))
        .merge(admin)
        .layer(DefaultBodyLimit::max(state.config.max_body_bytes))
        .layer(TimeoutLayer::with_status_code(StatusCode::GATEWAY_TIMEOUT, state.config.request_timeout))
        .layer(TraceLayer::new_for_http());
    if let Some(origin) = &state.config.cors_origin {
        let allow = if origin == "*" {
            AllowOrigin::any()
        } else {
            AllowOrigin::list(origin.split(',').filter_map(|o| HeaderValue::from_str(o.trim()).ok()))
        };
        app = app.layer(
            CorsLayer::new()
                .allow_origin(allow)
                .allow_methods([Method::GET, Method::POST])
                .allow_headers([header::AUTHORIZATION, header::CONTENT_TYPE]),
        );
    }
    app.with_state(state)
}

/// Opens Postgres when configured (and migrates when asked).
pub async fn open_store(config: &Config) -> anyhow::Result<Option<PgStore>> {
    let Some(url) = &config.database_url else { return Ok(None) };
    let store = PgStore::connect(&PgOptions {
        url: url.clone(),
        schema: config.db_schema.clone(),
        pool_max: config.db_pool_max,
        ca_file: config.database_ca_file.clone(),
    })?;
    if config.migrate_on_start {
        let applied = store.migrate().await.context("migrations")?;
        info!(?applied, "migrations applied");
    }
    Ok(Some(store))
}

/// Builds the full state from the configuration.
pub async fn build(config: Config) -> anyhow::Result<(Arc<AppState>, Option<tokio::task::JoinHandle<()>>)> {
    let metrics = Arc::new(Metrics::new());
    let policies = Arc::new(PolicyStore::load(config.policy_file.as_deref()).map_err(|e| anyhow::anyhow!(e.0))?);
    let registry =
        Arc::new(Registry::from_process_env(RetrySettings { base: config.retry_base, cap: config.retry_cap }));
    let store = open_store(&config).await?;
    let limits = match &config.redis_url {
        Some(url) => match connect_redis(url, config.redis_ca_pem.as_deref()).await {
            Ok(conn) => Limits::with_redis(Some(conn), &config.redis_key_prefix),
            Err(e) => {
                warn!(error = %e, "redis unreachable at startup; limits are per replica until restart");
                Limits::local()
            }
        },
        None => Limits::local(),
    };
    let sink = match (&config.kafka, &store) {
        (Some(k), _) => {
            if k.create_topics {
                if let Err(e) = ensure_topics(k, &service_topics(k), Duration::from_secs(30)).await {
                    warn!(error = %e, "could not ensure Kafka topics");
                }
            }
            Sink::Kafka(Arc::new(DecisionProducer::new(k)?))
        }
        (None, Some(s)) => Sink::Postgres(s.clone()),
        (None, None) => Sink::None,
    };
    let memory = Arc::new(MemoryLog::new(config.decisions_memory));
    let (recorder, task) = Recorder::start(memory, sink, metrics.clone(), 10_000);
    let state = Arc::new(AppState {
        config: Arc::new(config),
        policies,
        registry,
        synced: Mutex::new(String::new()),
        limits: Arc::new(limits),
        recorder,
        store,
        metrics,
        injection: InjectionModel::builtin(),
        accepting: AtomicBool::new(true),
    });
    state.ensure_synced(&state.policies.current());
    Ok((state, task))
}

/// Resolves on SIGINT or SIGTERM.
pub async fn shutdown_signal() {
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
}

/// Runs the proxy until SIGINT or SIGTERM.
pub async fn serve(config: Config) -> anyhow::Result<()> {
    info!(config = %config.summary(), "starting");
    let addr = config.http_addr;
    let poll = config.policy_poll;
    let (state, recorder_task) = build(config).await?;
    let (stop_tx, stop_rx) = watch::channel(false);
    let watcher = tokio::spawn(state.policies.clone().watch(poll, stop_rx.clone()));
    let listener = tokio::net::TcpListener::bind(addr).await.with_context(|| format!("binding {addr}"))?;
    info!(%addr, "listening");
    // Small SSE frames must not wait for Nagle's algorithm.
    let listener = axum::serve::ListenerExt::tap_io(listener, |tcp| {
        let _ = tcp.set_nodelay(true);
    });
    let shutdown_state = state.clone();
    axum::serve(listener, router(state.clone()))
        .with_graceful_shutdown(async move {
            shutdown_signal().await;
            shutdown_state.accepting.store(false, Ordering::Relaxed);
            info!("shutting down: draining requests");
        })
        .await?;
    let _ = stop_tx.send(true);
    let _ = watcher.await;
    // Dropping the last recorder closes the queue; the task drains it and flushes Kafka.
    drop(state);
    if let Some(t) = recorder_task {
        let _ = tokio::time::timeout(Duration::from_secs(10), t).await;
    }
    info!("stopped");
    Ok(())
}

// Author: Animesh Kumar Dubey

//! HTTP API (axum 0.8).
//!
//! | Method | Path | Purpose |
//! |---|---|---|
//! | GET | `/healthz` | liveness |
//! | GET | `/readyz` | store (and Redis, when configured) reachable |
//! | GET | `/metrics` | Prometheus text format |
//! | GET, POST | `/v1/collections` | list, create |
//! | GET, DELETE | `/v1/collections/{name}` | describe, delete |
//! | POST | `/v1/collections/{name}/documents` | upsert text documents |
//! | POST | `/v1/collections/{name}/vectors` | upsert vectors |
//! | POST | `/v1/collections/{name}/delete` | delete documents or vectors by id |
//! | DELETE | `/v1/collections/{name}/documents/{id}` | delete one |
//! | POST | `/v1/collections/{name}/search` | search by vector or text |
//! | POST | `/v1/collections/{name}/ask` | grounded answer with citations |
//! | POST | `/v1/collections/{name}/ask/stream` | the same over server-sent events |
//! | POST | `/v1/collections/{name}/snapshot`, `/compact` | maintenance |
//!
//! Every `/v1` route needs an API key (`Authorization: Bearer <key>` or `X-API-Key`)
//! unless anonymous access is enabled, and is rate limited per key.

use std::collections::HashSet;
use std::convert::Infallible;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::extract::rejection::JsonRejection;
use axum::extract::{DefaultBodyLimit, FromRequest, MatchedPath, Path, Request, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use tokio_stream::wrappers::ReceiverStream;
use tower_http::limit::RequestBodyLimitLayer;
use tower_http::request_id::{MakeRequestUuid, PropagateRequestIdLayer, SetRequestIdLayer};
use tower_http::timeout::TimeoutLayer;
use tower_http::trace::TraceLayer;
use tracing::warn;

use crate::cache::{Decision, LocalLimiter, RedisCache, key_id};
use crate::engine::{AskRequest, CreateCollection, Engine, EngineError, SearchQuery, TextDocument, VectorRecord};
use crate::store::StoreError;

/// An API error rendered as `{"error": {"code": ..., "message": ...}}`.
#[derive(Debug)]
pub struct ApiError {
    status: StatusCode,
    code: &'static str,
    message: String,
    retry_after: Option<Duration>,
}

impl ApiError {
    fn new(status: StatusCode, code: &'static str, message: impl Into<String>) -> Self {
        Self { status, code, message: message.into(), retry_after: None }
    }
}

impl From<EngineError> for ApiError {
    fn from(e: EngineError) -> Self {
        let (status, code) = match &e {
            EngineError::NotFound(_) => (StatusCode::NOT_FOUND, "not_found"),
            EngineError::Conflict(_) => (StatusCode::CONFLICT, "conflict"),
            EngineError::Invalid(_) | EngineError::Index(_) => (StatusCode::UNPROCESSABLE_ENTITY, "invalid"),
            EngineError::Busy(_) => (StatusCode::SERVICE_UNAVAILABLE, "busy"),
            EngineError::Model(m) if m.is_retryable() => (StatusCode::SERVICE_UNAVAILABLE, "model_unavailable"),
            EngineError::Model(_) => (StatusCode::BAD_GATEWAY, "model_error"),
            EngineError::Store(StoreError::Rejected(_)) => (StatusCode::UNPROCESSABLE_ENTITY, "invalid"),
            EngineError::Store(s) if s.is_transient() => (StatusCode::SERVICE_UNAVAILABLE, "store_unavailable"),
            EngineError::Store(_) => (StatusCode::INTERNAL_SERVER_ERROR, "store_error"),
        };
        if status.is_server_error() {
            warn!(error = %e, "request failed");
        }
        Self::new(status, code, e.to_string())
    }
}

impl From<JsonRejection> for ApiError {
    fn from(r: JsonRejection) -> Self {
        let status = match r.status() {
            StatusCode::PAYLOAD_TOO_LARGE => StatusCode::PAYLOAD_TOO_LARGE,
            StatusCode::UNSUPPORTED_MEDIA_TYPE => StatusCode::UNSUPPORTED_MEDIA_TYPE,
            _ => StatusCode::BAD_REQUEST,
        };
        Self::new(status, "bad_request", r.body_text())
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let body = Json(json!({"error": {"code": self.code, "message": self.message}}));
        let mut resp = (self.status, body).into_response();
        if let Some(d) = self.retry_after {
            let secs = d.as_secs_f64().ceil().max(1.0) as u64;
            if let Ok(v) = HeaderValue::from_str(&secs.to_string()) {
                resp.headers_mut().insert(header::RETRY_AFTER, v);
            }
        }
        resp
    }
}

/// JSON body extractor whose rejections use the API's error format.
pub struct ApiJson<T>(pub T);

impl<T, S> FromRequest<S> for ApiJson<T>
where
    T: DeserializeOwned,
    S: Send + Sync,
{
    type Rejection = ApiError;

    async fn from_request(req: Request, state: &S) -> Result<Self, Self::Rejection> {
        let Json(v) = Json::<T>::from_request(req, state).await?;
        Ok(Self(v))
    }
}

/// Per key rate limiting: shared through Redis when configured, in process otherwise.
/// When Redis fails the in-process bucket decides, so an outage neither blocks every
/// request nor removes the limit.
#[derive(Debug)]
pub struct RateLimiter {
    redis: Option<RedisCache>,
    local: LocalLimiter,
    rate: f64,
    burst: u32,
}

impl RateLimiter {
    /// Creates a limiter.
    pub fn new(redis: Option<RedisCache>, rate: f64, burst: u32) -> Self {
        Self { redis, local: LocalLimiter::new(rate, burst), rate, burst }
    }

    async fn check(&self, key: &str, engine: &Engine) -> Decision {
        if let Some(r) = &self.redis {
            match r.rate_limit(key, self.rate, self.burst).await {
                Ok(d) => return d,
                Err(e) => {
                    engine.metrics().rate_limit.with_label_values(&["error"]).inc();
                    warn!(error = %e, "Redis rate limit failed; using the local bucket");
                }
            }
        }
        self.local.check(key)
    }
}

/// API key check. Keys are kept as SHA-256 digests and compared by digest.
#[derive(Debug, Clone)]
pub struct Auth {
    digests: HashSet<[u8; 32]>,
    allow_anonymous: bool,
}

impl Auth {
    /// Accepts `keys`; with `allow_anonymous`, requests without a key are accepted too
    /// (and share one rate limit bucket). When there are no keys at all, a key that is
    /// sent anyway cannot be wrong and is ignored.
    pub fn new(keys: &[String], allow_anonymous: bool) -> Self {
        Self { digests: keys.iter().map(|k| Sha256::digest(k.as_bytes()).into()).collect(), allow_anonymous }
    }

    fn presented(headers: &HeaderMap) -> Option<String> {
        if let Some(v) = headers.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok()) {
            if let Some(token) = v.strip_prefix("Bearer ").or_else(|| v.strip_prefix("bearer ")) {
                return Some(token.trim().to_string());
            }
        }
        headers.get("x-api-key").and_then(|v| v.to_str().ok()).map(|s| s.trim().to_string())
    }

    /// The rate limit identity of an accepted request, or why it is refused.
    pub fn check(&self, headers: &HeaderMap) -> Result<String, ApiError> {
        match Self::presented(headers) {
            Some(_) if self.allow_anonymous && self.digests.is_empty() => Ok("anonymous".to_string()),
            Some(key) => {
                let digest: [u8; 32] = Sha256::digest(key.as_bytes()).into();
                if self.digests.contains(&digest) {
                    Ok(key_id(&key))
                } else {
                    Err(ApiError::new(StatusCode::UNAUTHORIZED, "unauthorized", "unknown API key"))
                }
            }
            None if self.allow_anonymous => Ok("anonymous".to_string()),
            None => Err(ApiError::new(StatusCode::UNAUTHORIZED, "unauthorized", "missing API key")),
        }
    }
}

/// Shared state of the handlers.
#[derive(Clone)]
pub struct AppState {
    /// The engine.
    pub engine: Arc<Engine>,
    /// API keys.
    pub auth: Arc<Auth>,
    /// Rate limiter.
    pub limiter: Arc<RateLimiter>,
}

/// HTTP limits.
#[derive(Debug, Clone, Copy)]
pub struct HttpLimits {
    /// Largest request body.
    pub max_body_bytes: usize,
    /// Request timeout (not applied to the SSE stream once it started).
    pub request_timeout: Duration,
}

impl Default for HttpLimits {
    fn default() -> Self {
        Self { max_body_bytes: 16 * 1024 * 1024, request_timeout: Duration::from_secs(120) }
    }
}

/// Builds the router with every layer.
pub fn router(state: AppState, limits: HttpLimits) -> Router {
    let v1 = Router::new()
        .route("/collections", get(list_collections).post(create_collection))
        .route("/collections/{name}", get(get_collection).delete(delete_collection))
        .route("/collections/{name}/documents", post(upsert_documents))
        .route("/collections/{name}/documents/{id}", delete(delete_one))
        .route("/collections/{name}/vectors", post(upsert_vectors))
        .route("/collections/{name}/delete", post(delete_many))
        .route("/collections/{name}/search", post(search))
        .route("/collections/{name}/ask", post(ask))
        .route("/collections/{name}/ask/stream", post(ask_stream))
        .route("/collections/{name}/snapshot", post(snapshot))
        .route("/collections/{name}/compact", post(compact))
        // axum's own limit of 2 MB for JSON bodies would undercut `max_body_bytes`
        .layer(DefaultBodyLimit::disable())
        .route_layer(middleware::from_fn_with_state(state.clone(), auth_and_limit));
    let request_id = HeaderName::from_static("x-request-id");
    Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/metrics", get(metrics))
        .nest("/v1", v1)
        .fallback(|| async { ApiError::new(StatusCode::NOT_FOUND, "not_found", "no such route") })
        .layer(middleware::from_fn_with_state(state.clone(), record_metrics))
        .layer(TimeoutLayer::with_status_code(StatusCode::REQUEST_TIMEOUT, limits.request_timeout))
        .layer(RequestBodyLimitLayer::new(limits.max_body_bytes))
        .layer(TraceLayer::new_for_http())
        .layer(PropagateRequestIdLayer::new(request_id.clone()))
        .layer(SetRequestIdLayer::new(request_id, MakeRequestUuid))
        .with_state(state)
}

async fn auth_and_limit(State(st): State<AppState>, req: Request, next: Next) -> Response {
    let id = match st.auth.check(req.headers()) {
        Ok(id) => id,
        Err(e) => return e.into_response(),
    };
    let d = st.limiter.check(&id, &st.engine).await;
    let metrics = st.engine.metrics();
    if !d.allowed {
        metrics.rate_limit.with_label_values(&["limited"]).inc();
        let mut e = ApiError::new(StatusCode::TOO_MANY_REQUESTS, "rate_limited", "rate limit exceeded");
        e.retry_after = Some(Duration::from_millis(d.retry_after_ms));
        let mut resp = e.into_response();
        resp.headers_mut().insert("x-ratelimit-remaining", HeaderValue::from(0u64));
        return resp;
    }
    metrics.rate_limit.with_label_values(&["allowed"]).inc();
    let mut resp = next.run(req).await;
    resp.headers_mut().insert("x-ratelimit-remaining", HeaderValue::from(d.remaining));
    resp
}

async fn record_metrics(State(st): State<AppState>, req: Request, next: Next) -> Response {
    let route =
        req.extensions().get::<MatchedPath>().map(|p| p.as_str().to_string()).unwrap_or_else(|| "unmatched".into());
    // A client can send any word as the method; each would become a time series for ever.
    let method = match req.method() {
        m @ (&Method::GET
        | &Method::HEAD
        | &Method::POST
        | &Method::PUT
        | &Method::PATCH
        | &Method::DELETE
        | &Method::OPTIONS) => m.to_string(),
        _ => "OTHER".to_string(),
    };
    let started = Instant::now();
    let resp = next.run(req).await;
    let m = st.engine.metrics();
    m.http_requests.with_label_values(&[route.as_str(), method.as_str(), resp.status().as_str()]).inc();
    m.http_latency.with_label_values(&[&route]).observe(started.elapsed().as_secs_f64());
    resp
}

async fn healthz() -> Json<serde_json::Value> {
    Json(json!({"status": "ok"}))
}

async fn readyz(State(st): State<AppState>) -> Response {
    let store = st.engine.ready().await;
    let redis = match st.engine.cache() {
        Some(c) => Some(c.ping().await),
        None => None,
    };
    // Redis is a cache and the rate limit falls back to a local bucket, so a Redis outage
    // is reported here but does not take the pod out of the load balancer.
    let ok = store.is_ok();
    let body = json!({
        "status": if ok { "ready" } else { "not_ready" },
        "store": {"kind": st.engine.store().kind(), "ok": store.is_ok(), "error": store.err().map(|e| e.to_string())},
        "redis": redis.map(|r| json!({"ok": r.is_ok(), "error": r.err().map(|e| e.to_string())})),
        "events": st.engine.events_kind(),
        "collections": st.engine.list().len(),
    });
    let status = if ok { StatusCode::OK } else { StatusCode::SERVICE_UNAVAILABLE };
    (status, Json(body)).into_response()
}

async fn metrics(State(st): State<AppState>) -> Response {
    ([(header::CONTENT_TYPE, "text/plain; version=0.0.4")], st.engine.metrics().render()).into_response()
}

async fn list_collections(State(st): State<AppState>) -> Json<serde_json::Value> {
    Json(json!({"collections": st.engine.list()}))
}

async fn create_collection(
    State(st): State<AppState>,
    ApiJson(req): ApiJson<CreateCollection>,
) -> Result<Response, ApiError> {
    let info = st.engine.create_collection(req).await?;
    Ok((StatusCode::CREATED, Json(info)).into_response())
}

async fn get_collection(State(st): State<AppState>, Path(name): Path<String>) -> Result<Response, ApiError> {
    Ok(Json(st.engine.open_collection(&name).await?.info()).into_response())
}

async fn delete_collection(State(st): State<AppState>, Path(name): Path<String>) -> Result<StatusCode, ApiError> {
    st.engine.delete_collection(&name).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// Body of `POST /documents`.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DocumentsBody {
    /// Documents.
    pub documents: Vec<TextDocument>,
}

/// Body of `POST /vectors`.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct VectorsBody {
    /// Vectors.
    pub vectors: Vec<VectorRecord>,
}

/// Body of `POST /delete`.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DeleteBody {
    /// Ids.
    pub ids: Vec<String>,
}

async fn upsert_documents(
    State(st): State<AppState>,
    Path(name): Path<String>,
    ApiJson(body): ApiJson<DocumentsBody>,
) -> Result<Response, ApiError> {
    Ok(Json(st.engine.upsert_documents(&name, body.documents).await?).into_response())
}

async fn upsert_vectors(
    State(st): State<AppState>,
    Path(name): Path<String>,
    ApiJson(body): ApiJson<VectorsBody>,
) -> Result<Response, ApiError> {
    Ok(Json(st.engine.upsert_vectors(&name, body.vectors).await?).into_response())
}

async fn delete_many(
    State(st): State<AppState>,
    Path(name): Path<String>,
    ApiJson(body): ApiJson<DeleteBody>,
) -> Result<Response, ApiError> {
    Ok(Json(st.engine.delete_documents(&name, body.ids).await?).into_response())
}

async fn delete_one(
    State(st): State<AppState>,
    Path((name, id)): Path<(String, String)>,
) -> Result<Response, ApiError> {
    let r = st.engine.delete_documents(&name, vec![id.clone()]).await?;
    if r.deleted.is_empty() {
        return Err(ApiError::new(StatusCode::NOT_FOUND, "not_found", format!("document {id:?} not found")));
    }
    Ok(Json(r).into_response())
}

async fn search(
    State(st): State<AppState>,
    Path(name): Path<String>,
    ApiJson(q): ApiJson<SearchQuery>,
) -> Result<Response, ApiError> {
    Ok(Json(st.engine.search(&name, q).await?).into_response())
}

async fn ask(
    State(st): State<AppState>,
    Path(name): Path<String>,
    ApiJson(q): ApiJson<AskRequest>,
) -> Result<Response, ApiError> {
    Ok(Json(st.engine.ask(&name, q).await?).into_response())
}

fn sse_event(name: &str, data: &impl Serialize) -> Event {
    Event::default()
        .event(name)
        .json_data(data)
        .unwrap_or_else(|_| Event::default().event("error").data("serialization failed"))
}

/// Server-sent events: `retrieval` (sources and support) as soon as retrieval is done,
/// then one `sentence` event per validated answer sentence, then `done` with the full
/// response. The answer is generated and checked before the first sentence is sent,
/// so a sentence that fails the citation check is never streamed.
async fn ask_stream(
    State(st): State<AppState>,
    Path(name): Path<String>,
    ApiJson(q): ApiJson<AskRequest>,
) -> Result<Response, ApiError> {
    // `Ok` holds a finished answer from the cache, `Err` what is left to generate from.
    let start = match st.engine.cached_answer(&name, &q).await? {
        Some(answer) => Ok(answer),
        None => Err(st.engine.prepare_answer(&name, &q).await?),
    };
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Event, Infallible>>(32);
    let engine = st.engine.clone();
    tokio::spawn(async move {
        let (sources, support, min_support, version) = match &start {
            Ok(a) => (&a.sources, a.support, a.min_support, a.version),
            Err(p) => (&p.sources, p.support, p.min_support, p.version),
        };
        let retrieval = json!({"sources": sources, "support": support, "min_support": min_support, "version": version});
        if tx.send(Ok(sse_event("retrieval", &retrieval))).await.is_err() {
            return;
        }
        let resp = match start {
            Ok(answer) => answer,
            Err(prepared) => {
                let generation = prepared.generation.clone();
                let answer = engine.finish_answer(prepared).await;
                engine.cache_answer(&name, &generation, &q, &answer).await;
                answer
            }
        };
        if !resp.refused {
            for s in resp.sentences.iter().filter(|s| s.valid) {
                let marks: String = s.citations.iter().map(|n| format!("[{n}]")).collect();
                let data = json!({"text": format!("{} {}", s.text, marks), "citations": s.citations});
                if tx.send(Ok(sse_event("sentence", &data))).await.is_err() {
                    return;
                }
            }
        }
        let _ = tx.send(Ok(sse_event("done", &resp))).await;
    });
    Ok(Sse::new(ReceiverStream::new(rx)).keep_alive(KeepAlive::default()).into_response())
}

async fn snapshot(State(st): State<AppState>, Path(name): Path<String>) -> Result<Response, ApiError> {
    let (bytes, version) = st.engine.snapshot(&name).await?;
    Ok(Json(json!({"collection": name, "version": version, "bytes": bytes})).into_response())
}

async fn compact(State(st): State<AppState>, Path(name): Path<String>) -> Result<Response, ApiError> {
    let removed = st.engine.compact(&name).await?;
    Ok(Json(json!({"collection": name, "removed_tombstones": removed})).into_response())
}

#[cfg(test)]
mod tests;

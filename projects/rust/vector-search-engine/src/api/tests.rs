// Author: Animesh Kumar Dubey

//! Router tests with in-process requests (no sockets).

use super::*;
use crate::embed::HashingEmbedder;
use crate::engine::EngineSettings;
use crate::events::NoopEvents;
use crate::llm::ExtractiveAnswerer;
use crate::metrics::Metrics;
use crate::store::MemoryStore;
use axum::body::{Body, to_bytes};
use axum::http::Request as HttpRequest;
use serde_json::Value;
use tower::ServiceExt;

const KEY: &str = "test-key-0123456789abcdef";

fn app_with(rate: f64, burst: u32, anonymous: bool) -> Router {
    let auth = Auth::new(&[KEY.to_string()], anonymous);
    let limits = HttpLimits { max_body_bytes: 64 * 1024, request_timeout: Duration::from_secs(10) };
    app_from(auth, RateLimiter::new(None, rate, burst), limits)
}

fn app_from(auth: Auth, limiter: RateLimiter, limits: HttpLimits) -> Router {
    let engine = Arc::new(Engine::new(
        Arc::new(MemoryStore::new()),
        Arc::new(HashingEmbedder::new(64)),
        Arc::new(ExtractiveAnswerer),
        Arc::new(NoopEvents),
        None,
        Metrics::new(),
        EngineSettings::default(),
    ));
    router(AppState { engine, auth: Arc::new(auth), limiter: Arc::new(limiter) }, limits)
}

fn app() -> Router {
    app_with(1000.0, 1000, false)
}

async fn call(app: &Router, method: &str, uri: &str, body: Option<Value>) -> (StatusCode, HeaderMap, Value) {
    let mut req = HttpRequest::builder().method(method).uri(uri).header("authorization", format!("Bearer {KEY}"));
    let body = match body {
        Some(v) => {
            req = req.header("content-type", "application/json");
            Body::from(v.to_string())
        }
        None => Body::empty(),
    };
    let resp = app.clone().oneshot(req.body(body).unwrap()).await.unwrap();
    let (parts, body) = resp.into_parts();
    let bytes = to_bytes(body, 1 << 20).await.unwrap();
    let json = serde_json::from_slice(&bytes).unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into()));
    (parts.status, parts.headers, json)
}

async fn seeded() -> Router {
    let app = app();
    let (s, _, _) = call(&app, "POST", "/v1/collections", Some(json!({"name": "kb"}))).await;
    assert_eq!(s, StatusCode::CREATED);
    let docs = json!({"documents": [
        {"id": "backups", "text": "# Backups\n\nSnapshots are kept for 35 days and copied to a second region."},
        {"id": "keys", "text": "# API keys\n\nAPI keys are rotated every 90 days.", "metadata": {"team": "security"}}
    ]});
    let (s, _, body) = call(&app, "POST", "/v1/collections/kb/documents", Some(docs)).await;
    assert_eq!(s, StatusCode::OK, "{body}");
    app
}

#[tokio::test]
async fn health_and_metrics_need_no_key() {
    let app = app();
    for uri in ["/healthz", "/readyz"] {
        let resp = app.clone().oneshot(HttpRequest::get(uri).body(Body::empty()).unwrap()).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "{uri}");
        assert!(resp.headers().contains_key("x-request-id"));
    }
    let resp = app.clone().oneshot(HttpRequest::get("/metrics").body(Body::empty()).unwrap()).await.unwrap();
    let text = String::from_utf8(to_bytes(resp.into_body(), 1 << 20).await.unwrap().to_vec()).unwrap();
    assert!(text.contains("vse_http_requests_total"), "{text}");
}

#[tokio::test]
async fn keys_are_required_and_checked() {
    let app = app();
    let resp = app.clone().oneshot(HttpRequest::get("/v1/collections").body(Body::empty()).unwrap()).await.unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    let req =
        HttpRequest::get("/v1/collections").header("x-api-key", "wrong-key-wrong-key").body(Body::empty()).unwrap();
    assert_eq!(app.clone().oneshot(req).await.unwrap().status(), StatusCode::UNAUTHORIZED);
    let req = HttpRequest::get("/v1/collections").header("x-api-key", KEY).body(Body::empty()).unwrap();
    assert_eq!(app.clone().oneshot(req).await.unwrap().status(), StatusCode::OK);
    let anon = app_with(10.0, 10, true);
    let resp = anon.oneshot(HttpRequest::get("/v1/collections").body(Body::empty()).unwrap()).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
}

#[tokio::test]
async fn a_key_sent_to_a_server_without_keys_is_ignored() {
    let send = |auth: Auth| async {
        let req = HttpRequest::get("/v1/collections").header("x-api-key", "any-old-key").body(Body::empty()).unwrap();
        let app = app_from(auth, RateLimiter::new(None, 10.0, 10), HttpLimits::default());
        app.oneshot(req).await.unwrap().status()
    };
    assert_eq!(send(Auth::new(&[], true)).await, StatusCode::OK);
    // Where keys exist a wrong one is a mistake worth reporting; no keys at all lets nobody in.
    assert_eq!(send(Auth::new(&[KEY.to_string()], true)).await, StatusCode::UNAUTHORIZED);
    assert_eq!(send(Auth::new(&[], false)).await, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn the_configured_body_limit_applies_not_the_frameworks() {
    let auth = Auth::new(&[KEY.to_string()], false);
    let app = app_from(auth, RateLimiter::new(None, 100.0, 100), HttpLimits::default());
    call(&app, "POST", "/v1/collections", Some(json!({"name": "v", "dimension": 384}))).await;
    let vectors: Vec<Value> =
        (0..700).map(|i| json!({"id": format!("p{i}"), "vector": vec![f64::from(i) + 0.123_456_7; 384]})).collect();
    let body = json!({"vectors": vectors});
    let bytes = body.to_string().len();
    assert!(bytes > 2 * 1024 * 1024 && bytes < 16 * 1024 * 1024, "{bytes}");
    let (s, _, r) = call(&app, "POST", "/v1/collections/v/vectors", Some(body)).await;
    assert_eq!(s, StatusCode::OK, "{r}");
}

#[tokio::test]
async fn unknown_methods_share_one_metrics_label() {
    let app = app();
    let (_, _, _) = call(&app, "FOOBAR1", "/v1/collections", None).await;
    let (_, _, text) = call(&app, "GET", "/metrics", None).await;
    let text = text.as_str().unwrap();
    assert!(!text.contains("FOOBAR1") && text.contains(r#"method="OTHER""#), "{text}");
}

#[tokio::test]
async fn rate_limit_returns_429_with_retry_after() {
    let app = app_with(0.5, 2, false);
    for _ in 0..2 {
        let (s, h, _) = call(&app, "GET", "/v1/collections", None).await;
        assert_eq!(s, StatusCode::OK);
        assert!(h.contains_key("x-ratelimit-remaining"));
    }
    let (s, h, body) = call(&app, "GET", "/v1/collections", None).await;
    assert_eq!(s, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(body["error"]["code"], "rate_limited");
    assert_eq!(h.get("retry-after").unwrap(), "2");
}

#[tokio::test]
async fn collections_lifecycle() {
    let app = seeded().await;
    let (s, _, body) = call(&app, "GET", "/v1/collections", None).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(body["collections"][0]["documents"], 2);
    let (s, _, body) = call(&app, "GET", "/v1/collections/kb", None).await;
    assert_eq!((s, body["version"].as_u64()), (StatusCode::OK, Some(1)));
    let (s, _, _) = call(&app, "POST", "/v1/collections", Some(json!({"name": "kb"}))).await;
    assert_eq!(s, StatusCode::CONFLICT);
    let (s, _, _) = call(&app, "DELETE", "/v1/collections/kb", None).await;
    assert_eq!(s, StatusCode::NO_CONTENT);
    let (s, _, body) = call(&app, "GET", "/v1/collections/kb", None).await;
    assert_eq!((s, body["error"]["code"].as_str()), (StatusCode::NOT_FOUND, Some("not_found")));
}

#[tokio::test]
async fn bad_bodies_get_json_errors() {
    let app = seeded().await;
    let (s, _, body) = call(&app, "POST", "/v1/collections", Some(json!({"name": "x", "dimensions": 3}))).await;
    assert_eq!(s, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"]["code"], "bad_request");
    let (s, _, body) = call(&app, "POST", "/v1/collections/kb/search", Some(json!({"text": "x", "k": 0}))).await;
    assert_eq!((s, body["error"]["code"].as_str()), (StatusCode::UNPROCESSABLE_ENTITY, Some("invalid")));
    let nul = json!({"documents": [{"id": "a", "text": "a\u{0}b"}]});
    let (s, _, body) = call(&app, "POST", "/v1/collections/kb/documents", Some(nul)).await;
    assert_eq!((s, body["error"]["code"].as_str()), (StatusCode::UNPROCESSABLE_ENTITY, Some("invalid")));
    let big = "x".repeat(70 * 1024);
    let (s, _, _) =
        call(&app, "POST", "/v1/collections/kb/documents", Some(json!({"documents": [{"id": "a", "text": big}]})))
            .await;
    assert_eq!(s, StatusCode::PAYLOAD_TOO_LARGE);
    let (s, _, _) = call(&app, "GET", "/v1/nope", None).await;
    assert_eq!(s, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn search_with_filter() {
    let app = seeded().await;
    let q = json!({"text": "rotated keys", "k": 2});
    let (s, _, body) = call(&app, "POST", "/v1/collections/kb/search", Some(q)).await;
    assert_eq!(s, StatusCode::OK, "{body}");
    assert_eq!(body["hits"][0]["id"], "keys");
    assert_eq!(body["cached"], false);
    let q = json!({"text": "rotated keys", "k": 2, "filter": {"eq": {"key": "team", "value": "storage"}}});
    let (_, _, body) = call(&app, "POST", "/v1/collections/kb/search", Some(q)).await;
    assert_eq!(body["hits"].as_array().unwrap().len(), 0);
}

#[tokio::test]
async fn vectors_and_deletes() {
    let app = app();
    call(&app, "POST", "/v1/collections", Some(json!({"name": "v", "dimension": 2, "metric": "dot"}))).await;
    let body = json!({"vectors": [{"id": "a", "vector": [1.0, 0.0]}, {"id": "b", "vector": [0.0, 1.0]}]});
    let (s, _, r) = call(&app, "POST", "/v1/collections/v/vectors", Some(body)).await;
    assert_eq!((s, r["version"].as_u64()), (StatusCode::OK, Some(1)));
    let (_, _, r) = call(&app, "POST", "/v1/collections/v/search", Some(json!({"vector": [0.9, 0.1], "k": 1}))).await;
    assert_eq!(r["hits"][0]["id"], "a");
    let (s, _, _) = call(&app, "DELETE", "/v1/collections/v/documents/a", None).await;
    assert_eq!(s, StatusCode::OK);
    let (s, _, _) = call(&app, "DELETE", "/v1/collections/v/documents/a", None).await;
    assert_eq!(s, StatusCode::NOT_FOUND);
    let (_, _, r) = call(&app, "POST", "/v1/collections/v/delete", Some(json!({"ids": ["b"]}))).await;
    assert_eq!(r["deleted"], json!(["b"]));
    let (s, _, r) = call(&app, "POST", "/v1/collections/v/compact", None).await;
    assert_eq!((s, r["removed_tombstones"].as_u64()), (StatusCode::OK, Some(2)));
    let (s, _, r) = call(&app, "POST", "/v1/collections/v/snapshot", None).await;
    assert_eq!((s, r["version"].as_u64()), (StatusCode::OK, Some(3)));
}

#[tokio::test]
async fn ask_answers_and_refuses() {
    let app = seeded().await;
    let (s, _, r) =
        call(&app, "POST", "/v1/collections/kb/ask", Some(json!({"question": "How long are snapshots kept?"}))).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(r["refused"], false, "{r}");
    assert_eq!(r["citations"][0]["id"], "backups");
    let (_, _, r) =
        call(&app, "POST", "/v1/collections/kb/ask", Some(json!({"question": "Who won the football world cup?"})))
            .await;
    assert_eq!(r["refused"], true);
}

#[tokio::test]
async fn ask_streams_server_sent_events() {
    let app = seeded().await;
    let req = HttpRequest::post("/v1/collections/kb/ask/stream")
        .header("authorization", format!("Bearer {KEY}"))
        .header("content-type", "application/json")
        .body(Body::from(json!({"question": "How often are API keys rotated?"}).to_string()))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert!(resp.headers()[header::CONTENT_TYPE].to_str().unwrap().starts_with("text/event-stream"));
    let text = String::from_utf8(to_bytes(resp.into_body(), 1 << 20).await.unwrap().to_vec()).unwrap();
    let events: Vec<&str> = text.lines().filter_map(|l| l.strip_prefix("event: ")).collect();
    assert_eq!(events.first(), Some(&"retrieval"));
    assert_eq!(events.last(), Some(&"done"));
    assert!(events.contains(&"sentence"), "{text}");
    assert!(text.contains("90 days"));

    let req = HttpRequest::post("/v1/collections/missing/ask/stream")
        .header("authorization", format!("Bearer {KEY}"))
        .header("content-type", "application/json")
        .body(Body::from(json!({"question": "x"}).to_string()))
        .unwrap();
    assert_eq!(app.oneshot(req).await.unwrap().status(), StatusCode::NOT_FOUND);
}

// Author: Animesh Kumar Dubey

//! Redis integration tests (DB 9, unique key prefixes). Run with `cargo test --features integration`.
#![cfg(feature = "integration")]

mod common;

use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use common::{engine, redis_url, unique};
use tower::ServiceExt;
use vse::api::{AppState, Auth, HttpLimits, RateLimiter, router};
use vse::cache::{RedisCache, key_id};
use vse::engine::{AskRequest, CreateCollection, SearchQuery};
use vse::events::NoopEvents;
use vse::store::MemoryStore;

async fn cache() -> RedisCache {
    RedisCache::connect(&redis_url(), &format!("vse:test:{}:", unique())).await.unwrap()
}

async fn cleanup(c: &RedisCache) {
    let keys = c.scan(&format!("{}*", c.prefix())).await.unwrap();
    if !keys.is_empty() {
        c.del(&keys).await.unwrap();
    }
}

#[tokio::test]
async fn get_set_expire_and_delete() {
    let c = cache().await;
    c.ping().await.unwrap();
    let key = c.cache_key("search", "kb", 3, "abc");
    assert!(key.starts_with(c.prefix()) && key.contains(":kb:v3:"));
    assert_eq!(c.get(&key).await.unwrap(), None);
    c.set_ex(&key, "value", Duration::from_secs(1)).await.unwrap();
    assert_eq!(c.get(&key).await.unwrap().as_deref(), Some("value"));
    tokio::time::sleep(Duration::from_millis(1300)).await;
    assert_eq!(c.get(&key).await.unwrap(), None);
    c.set_ex(&key, "again", Duration::from_secs(60)).await.unwrap();
    assert_eq!(c.scan(&format!("{}*", c.prefix())).await.unwrap(), vec![key.clone()]);
    cleanup(&c).await;
    assert_eq!(c.get(&key).await.unwrap(), None);
}

#[tokio::test]
async fn token_bucket_limits_and_refills() {
    let c = cache().await;
    let id = key_id("some-api-key");
    for i in 0..3 {
        let d = c.rate_limit(&id, 2.0, 3).await.unwrap();
        assert!(d.allowed, "request {i}");
        assert_eq!(d.remaining, 2 - i);
    }
    let d = c.rate_limit(&id, 2.0, 3).await.unwrap();
    assert!(!d.allowed);
    assert!(d.retry_after_ms > 0 && d.retry_after_ms <= 500, "{d:?}");
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert!(c.rate_limit(&id, 2.0, 3).await.unwrap().allowed);
    // The bucket key carries a TTL so idle keys disappear.
    let keys = c.scan(&format!("{}rl:*", c.prefix())).await.unwrap();
    assert_eq!(keys.len(), 1);
    cleanup(&c).await;
}

#[tokio::test]
async fn search_and_ask_results_are_cached_per_version() {
    let c = cache().await;
    let e = engine(Arc::new(MemoryStore::new()), Arc::new(NoopEvents), Some(c.clone()), "a");
    e.create_collection(CreateCollection { name: "kb".into(), ..Default::default() }).await.unwrap();
    e.upsert_documents("kb", vse::corpus::documents()).await.unwrap();
    let q = SearchQuery { text: Some("snapshot retention".into()), k: Some(3), ..Default::default() };
    assert!(!e.search("kb", q.clone()).await.unwrap().cached);
    let second = e.search("kb", q.clone()).await.unwrap();
    assert!(second.cached);
    assert_eq!(second.hits[0].id, "volume-snapshots");
    // A write bumps the version, which changes every cache key of the collection.
    e.delete_documents("kb", vec!["overview".into()]).await.unwrap();
    assert!(!e.search("kb", q).await.unwrap().cached);

    let ask = AskRequest { question: "How long are automatic snapshots kept?".into(), ..Default::default() };
    let first = e.ask("kb", ask.clone()).await.unwrap();
    assert!(!first.cached && !first.refused);
    let again = e.ask("kb", ask).await.unwrap();
    assert!(again.cached);
    assert_eq!(again.answer, first.answer);
    assert_eq!(e.metrics().cache.with_label_values(&["search", "hit"]).get(), 1);
    cleanup(&c).await;
}

#[tokio::test]
async fn rate_limit_is_shared_between_replicas() {
    let c = cache().await;
    let key = "integration-key-0123456789";
    let make = || {
        let state = AppState {
            engine: engine(Arc::new(MemoryStore::new()), Arc::new(NoopEvents), Some(c.clone()), "x"),
            auth: Arc::new(Auth::new(&[key.to_string()], false)),
            limiter: Arc::new(RateLimiter::new(Some(c.clone()), 0.5, 3)),
        };
        router(state, HttpLimits::default())
    };
    let (a, b) = (make(), make());
    let mut statuses = Vec::new();
    for app in [&a, &b, &a, &b] {
        let req = Request::get("/v1/collections").header("x-api-key", key).body(Body::empty()).unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        statuses.push(resp.status());
        if resp.status() == StatusCode::TOO_MANY_REQUESTS {
            assert!(resp.headers().contains_key("retry-after"));
        }
    }
    assert_eq!(statuses, [StatusCode::OK, StatusCode::OK, StatusCode::OK, StatusCode::TOO_MANY_REQUESTS]);
    cleanup(&c).await;
}

#[tokio::test]
async fn unreachable_redis_fails_fast_and_the_local_bucket_still_limits() {
    // Nothing listens on port 1: connecting fails quickly instead of hanging startup.
    let started = std::time::Instant::now();
    assert!(RedisCache::connect("redis://127.0.0.1:1/0", "vse:x:").await.is_err());
    assert!(started.elapsed() < Duration::from_secs(11));
    let limiter = RateLimiter::new(None, 1.0, 1);
    let e = engine(Arc::new(MemoryStore::new()), Arc::new(NoopEvents), None, "x");
    let state = AppState { engine: e, auth: Arc::new(Auth::new(&[], true)), limiter: Arc::new(limiter) };
    let app = router(state, HttpLimits::default());
    let ok = app.clone().oneshot(Request::get("/v1/collections").body(Body::empty()).unwrap()).await.unwrap();
    assert_eq!(ok.status(), StatusCode::OK);
    let limited = app.oneshot(Request::get("/v1/collections").body(Body::empty()).unwrap()).await.unwrap();
    assert_eq!(limited.status(), StatusCode::TOO_MANY_REQUESTS);
}

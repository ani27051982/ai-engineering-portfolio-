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
use vse::engine::{AskRequest, CreateCollection, SearchQuery, VectorRecord};
use vse::events::NoopEvents;
use vse::index::Metadata;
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
    let key = c.cache_key("search", "kb", 3, "1-a", "abc");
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
async fn a_collection_created_again_does_not_get_the_old_ones_results() {
    let c = cache().await;
    let e = engine(Arc::new(MemoryStore::new()), Arc::new(NoopEvents), Some(c.clone()), "a");
    for id in ["old-secret", "new-doc"] {
        let spec = CreateCollection { name: "v".into(), dimension: Some(2), ..Default::default() };
        e.create_collection(spec).await.unwrap();
        let r =
            VectorRecord { id: id.into(), vector: vec![1.0, 0.0], metadata: Metadata::new(), text: None, title: None };
        e.upsert_vectors("v", vec![r]).await.unwrap();
        let q = SearchQuery { vector: Some(vec![1.0, 0.0]), ..Default::default() };
        let r = e.search("v", q).await.unwrap();
        assert_eq!((r.hits[0].id.as_str(), r.cached), (id, false));
        e.delete_collection("v").await.unwrap();
    }
    cleanup(&c).await;
}

#[tokio::test]
async fn a_streamed_answer_uses_the_cache_too() {
    let c = cache().await;
    let e = engine(Arc::new(MemoryStore::new()), Arc::new(NoopEvents), Some(c.clone()), "a");
    e.create_collection(CreateCollection { name: "kb".into(), ..Default::default() }).await.unwrap();
    e.upsert_documents("kb", vse::corpus::documents()).await.unwrap();
    let limiter = Arc::new(RateLimiter::new(None, 100.0, 100));
    let app = router(AppState { engine: e, auth: Arc::new(Auth::new(&[], true)), limiter }, HttpLimits::default());
    let mut streams = Vec::new();
    for _ in 0..2 {
        let req = Request::post("/v1/collections/kb/ask/stream")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"question": "How long are automatic snapshots kept?"}"#))
            .unwrap();
        let body = app.clone().oneshot(req).await.unwrap().into_body();
        streams.push(String::from_utf8(axum::body::to_bytes(body, 1 << 20).await.unwrap().to_vec()).unwrap());
    }
    assert!(streams[0].contains(r#""cached":false"#) && streams[1].contains(r#""cached":true"#), "{streams:?}");
    assert_eq!(streams[0].replace(r#""cached":false"#, r#""cached":true"#), streams[1], "nothing else differs");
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
    // A port where nothing listens yet.
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let real = redis_url();
    let (host, db) = real.strip_prefix("redis://").unwrap().split_once('/').unwrap();
    let url = format!("redis://127.0.0.1:{port}/{db}");
    let started = std::time::Instant::now();
    assert!(RedisCache::connect(&url, "vse:x:").await.is_err());
    let prefix = format!("vse:test:{}:", unique());
    let c = RedisCache::connect_or_retry(&url, &prefix, None, Duration::from_millis(50)).await.unwrap();
    assert!(started.elapsed() < Duration::from_secs(21), "{:?}", started.elapsed());

    let e = engine(Arc::new(MemoryStore::new()), Arc::new(NoopEvents), Some(c.clone()), "x");
    e.create_collection(CreateCollection { name: "kb".into(), ..Default::default() }).await.unwrap();
    let limiter = Arc::new(RateLimiter::new(Some(c.clone()), 0.01, 2));
    let app = router(AppState { engine: e, auth: Arc::new(Auth::new(&[], true)), limiter }, HttpLimits::default());
    let get = async |path: &str| {
        let resp = app.clone().oneshot(Request::get(path).body(Body::empty()).unwrap()).await.unwrap();
        let status = resp.status();
        (status, String::from_utf8(axum::body::to_bytes(resp.into_body(), 1 << 20).await.unwrap().to_vec()).unwrap())
    };
    for expected in [StatusCode::OK, StatusCode::OK, StatusCode::TOO_MANY_REQUESTS] {
        assert_eq!(get("/v1/collections").await.0, expected);
    }
    let (status, ready) = get("/readyz").await;
    let ready: serde_json::Value = serde_json::from_str(&ready).unwrap();
    assert_eq!((status, &ready["redis"]["ok"]), (StatusCode::OK, &serde_json::json!(false)), "{ready}");

    // Redis comes up: it is used without a restart.
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", port)).await.unwrap();
    let host = host.to_string();
    tokio::spawn(async move {
        while let Ok((mut from, _)) = listener.accept().await {
            let host = host.clone();
            tokio::spawn(async move {
                let mut to = tokio::net::TcpStream::connect(host).await.unwrap();
                let _ = tokio::io::copy_bidirectional(&mut from, &mut to).await;
            });
        }
    });
    for _ in 0..300 {
        if c.ping().await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    c.ping().await.expect("connected in the background");
    let ready: serde_json::Value = serde_json::from_str(&get("/readyz").await.1).unwrap();
    assert_eq!(ready["redis"]["ok"], true, "{ready}");
    cleanup(&c).await;
}

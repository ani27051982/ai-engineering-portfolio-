// Author: Animesh Kumar Dubey

//! Whole stack: HTTP API over Postgres, Redis and Kafka together.
//! Run with `cargo test --features integration`.
#![cfg(feature = "integration")]

mod common;

use std::sync::Arc;
use std::time::Duration;

use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use common::{TestDb, delete_topics, engine, kafka_settings, redis_url, unique};
use rdkafka::producer::FutureRecord;
use rdkafka::util::Timeout;
use serde_json::{Value, json};
use tokio::sync::watch;
use tower::ServiceExt;
use vse::api::{AppState, Auth, HttpLimits, RateLimiter, router};
use vse::cache::RedisCache;
use vse::engine::CreateCollection;
use vse::events::NoopEvents;
use vse::events::kafka::{IngestOptions, KafkaEvents, ensure_topics, producer, run_ingest, service_topics};

const KEY: &str = "stack-test-key-0123456789";

async fn call(app: &axum::Router, method: &str, uri: &str, body: Value) -> (StatusCode, Value) {
    let req = Request::builder()
        .method(method)
        .uri(uri)
        .header("authorization", format!("Bearer {KEY}"))
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = to_bytes(resp.into_body(), 1 << 22).await.unwrap();
    (status, serde_json::from_slice(&bytes).unwrap_or(Value::Null))
}

#[tokio::test]
async fn http_api_over_postgres_redis_and_kafka() {
    let db = TestDb::new().await;
    let s = kafka_settings();
    ensure_topics(&s, &service_topics(&s), Duration::from_secs(30)).await.unwrap();
    let cache = RedisCache::connect(&redis_url(), &format!("vse:test:{}:", unique())).await.unwrap();
    let e = engine(db.store.clone(), Arc::new(KafkaEvents::new(&s).unwrap()), Some(cache.clone()), "stack");
    let app = router(
        AppState {
            engine: e.clone(),
            auth: Arc::new(Auth::new(&[KEY.to_string()], false)),
            limiter: Arc::new(RateLimiter::new(Some(cache.clone()), 100.0, 100)),
        },
        HttpLimits::default(),
    );
    let (st, _) = call(&app, "POST", "/v1/collections", json!({"name": "kb"})).await;
    assert_eq!(st, StatusCode::CREATED);
    let docs: Vec<Value> = vse::corpus::documents().iter().map(|d| json!(d)).collect();
    let (st, body) = call(&app, "POST", "/v1/collections/kb/documents", json!({"documents": docs})).await;
    assert_eq!(st, StatusCode::OK, "{body}");
    let (_, r1) =
        call(&app, "POST", "/v1/collections/kb/ask", json!({"question": "How long are audit logs kept?"})).await;
    assert_eq!((r1["refused"].as_bool(), r1["cached"].as_bool()), (Some(false), Some(false)), "{r1}");
    assert!(r1["answer"].as_str().unwrap().contains("400 days"));
    let (_, r2) =
        call(&app, "POST", "/v1/collections/kb/ask", json!({"question": "How long are audit logs kept?"})).await;
    assert_eq!(r2["cached"], true);

    let resp = app.clone().oneshot(Request::get("/readyz").body(Body::empty()).unwrap()).await.unwrap();
    let ready: Value = serde_json::from_slice(&to_bytes(resp.into_body(), 1 << 20).await.unwrap()).unwrap();
    assert_eq!((ready["status"].as_str(), ready["store"]["kind"].as_str()), (Some("ready"), Some("postgres")));
    assert_eq!(ready["events"], "kafka");

    let n: i64 =
        db.store.pool().get().await.unwrap().query_one("SELECT count(*) FROM documents", &[]).await.unwrap().get(0);
    assert_eq!(n as usize, vse::corpus::DOCUMENTS.len());

    let keys = cache.scan(&format!("{}*", cache.prefix())).await.unwrap();
    assert!(keys.iter().any(|k| k.contains(":ask:kb:v1:")), "{keys:?}");
    cache.del(&keys).await.unwrap();
    delete_topics(&s).await;
    db.drop().await;
}

#[tokio::test]
async fn kafka_ingestion_lands_in_postgres_and_survives_restart() {
    let db = TestDb::new().await;
    let s = kafka_settings();
    ensure_topics(&s, &service_topics(&s), Duration::from_secs(30)).await.unwrap();
    let e = engine(db.store.clone(), Arc::new(NoopEvents), None, "ingest");
    e.create_collection(CreateCollection { name: "kb".into(), ..Default::default() }).await.unwrap();
    let p = producer(&s).unwrap();
    let topic = s.upsert_topic();
    for d in vse::corpus::documents().into_iter().take(6) {
        let payload = json!({"op": "upsert", "collection": "kb", "id": d.id, "text": d.text}).to_string();
        let key = format!("kb/{}", d.id);
        p.send(FutureRecord::to(&topic).key(&key).payload(&payload), Timeout::After(Duration::from_secs(10)))
            .await
            .map_err(|(e, _)| e)
            .unwrap();
    }
    let (tx, rx) = watch::channel(false);
    let handle = tokio::spawn(run_ingest(e.clone(), s.clone(), IngestOptions::from_settings(&s), rx));
    for _ in 0..300 {
        if e.collection("kb").unwrap().info().documents == 6 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    tx.send(true).unwrap();
    assert_eq!(handle.await.unwrap().unwrap().applied, 6);

    // A new process rebuilds the same index from Postgres.
    let fresh = engine(db.reopen(), Arc::new(NoopEvents), None, "fresh");
    fresh.load().await.unwrap();
    assert_eq!(fresh.collection("kb").unwrap().info().documents, 6);
    assert_eq!(fresh.collection("kb").unwrap().version(), e.collection("kb").unwrap().version());
    delete_topics(&s).await;
    db.drop().await;
}

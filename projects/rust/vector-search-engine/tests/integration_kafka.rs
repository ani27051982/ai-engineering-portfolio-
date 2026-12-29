// Author: Animesh Kumar Dubey

//! Kafka integration tests with unique topics and groups per test. Topics are created
//! through the admin API and the tests wait for partition leaders before producing.
//! Run with `cargo test --features integration`.
#![cfg(feature = "integration")]

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::{TestDb, delete_topics, engine, kafka_settings, unique};
use rdkafka::Message;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::{Header, Headers, OwnedHeaders};
use rdkafka::producer::FutureRecord;
use rdkafka::util::Timeout;
use serde_json::{Value, json};
use tokio::sync::watch;
use vse::config::KafkaSettings;
use vse::engine::{CreateCollection, SearchQuery};
use vse::events::ingest::RetryPolicy;
use vse::events::kafka::{
    IngestOptions, KafkaEvents, TopicSpec, client_config, ensure_topics, producer, run_ingest, run_sync, service_topics,
};
use vse::events::{NoopEvents, validate_changed};
use vse::store::MemoryStore;

async fn topics(settings: &KafkaSettings) {
    ensure_topics(settings, &service_topics(settings), Duration::from_secs(30)).await.unwrap();
}

/// Reads `n` records from the start of `topic`.
async fn read_all(settings: &KafkaSettings, topic: &str, n: usize) -> Vec<rdkafka::message::OwnedMessage> {
    let consumer: StreamConsumer = client_config(settings)
        .set("group.id", format!("vse-reader-{}", unique()))
        .set("auto.offset.reset", "earliest")
        .set("enable.auto.commit", "false")
        .create()
        .unwrap();
    consumer.subscribe(&[topic]).unwrap();
    let mut out = Vec::new();
    while out.len() < n {
        let m =
            tokio::time::timeout(Duration::from_secs(30), consumer.recv()).await.expect("timed out reading").unwrap();
        out.push(m.detach());
    }
    out
}

async fn produce(settings: &KafkaSettings, key: Option<&str>, payload: &str) {
    let p = producer(settings).unwrap();
    let topic = settings.upsert_topic();
    let mut rec: FutureRecord<'_, str, str> = FutureRecord::to(&topic)
        .payload(payload)
        .headers(OwnedHeaders::new().insert(Header { key: "trace-id", value: Some("t-1") }));
    if let Some(k) = key {
        rec = rec.key(k);
    }
    p.send(rec, Timeout::After(Duration::from_secs(10))).await.map_err(|(e, _)| e).unwrap();
}

fn header(m: &rdkafka::message::OwnedMessage, name: &str) -> Option<String> {
    m.headers()?.iter().find(|h| h.key == name).and_then(|h| h.value).map(|v| String::from_utf8_lossy(v).into_owned())
}

/// Waits until the consumer group is `Stable` with at least one member.
async fn wait_for_stable_group(settings: &KafkaSettings, group: &str) {
    let cfg = client_config(settings);
    let group = group.to_string();
    tokio::task::spawn_blocking(move || {
        let admin: rdkafka::consumer::BaseConsumer = cfg.create().unwrap();
        for _ in 0..300 {
            if let Ok(list) = admin.fetch_group_list(Some(&group), Duration::from_secs(5)) {
                if list.groups().iter().any(|g| g.state() == "Stable" && !g.members().is_empty()) {
                    return;
                }
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        panic!("group {group} did not become stable");
    })
    .await
    .unwrap();
    // Let the new member resolve its starting offsets.
    tokio::time::sleep(Duration::from_secs(1)).await;
}

/// Waits until `cond` holds, polling every 100 ms.
async fn eventually(mut cond: impl FnMut() -> bool) {
    for _ in 0..300 {
        if cond() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("condition not met within 30 s");
}

#[tokio::test]
async fn topics_are_created_once_with_leaders() {
    let s = kafka_settings();
    topics(&s).await;
    topics(&s).await; // idempotent
    // A topic somebody created with fewer partitions than this process would is fine.
    let more = TopicSpec { name: s.upsert_topic(), partitions: 12, replication: 1 };
    ensure_topics(&s, &[more], Duration::from_secs(5)).await.unwrap();
    let consumer: rdkafka::consumer::BaseConsumer = client_config(&s).create().unwrap();
    let md = consumer.fetch_metadata(Some(&s.upsert_topic()), Duration::from_secs(5)).unwrap();
    assert_eq!(md.topics()[0].partitions().len(), 3);
    let md = consumer.fetch_metadata(Some(&s.dlt_topic()), Duration::from_secs(5)).unwrap();
    assert_eq!(md.topics()[0].partitions().len(), 1);
    delete_topics(&s).await;
}

#[tokio::test]
async fn collection_changed_events_are_published_and_valid() {
    let s = kafka_settings();
    topics(&s).await;
    let sink = Arc::new(KafkaEvents::new(&s).unwrap());
    let e = engine(Arc::new(MemoryStore::new()), sink, None, "pod-a");
    e.create_collection(CreateCollection { name: "kb".into(), ..Default::default() }).await.unwrap();
    e.upsert_documents("kb", vse::corpus::documents().into_iter().take(2).collect()).await.unwrap();
    let msgs = read_all(&s, &s.changed_topic(), 2).await;
    let mut kinds = Vec::new();
    for m in &msgs {
        assert_eq!(m.key(), Some(&b"kb"[..]));
        assert_eq!(header(m, "event-type").as_deref(), Some("collection.changed"));
        let v: Value = serde_json::from_slice(m.payload().unwrap()).unwrap();
        validate_changed(&v).unwrap();
        assert_eq!(v["origin"], "pod-a");
        kinds.push((v["change"].as_str().unwrap().to_string(), v["version"].as_u64().unwrap()));
    }
    kinds.sort();
    assert_eq!(kinds, [("created".to_string(), 0), ("documents_upserted".to_string(), 1)]);
    delete_topics(&s).await;
}

#[tokio::test]
async fn ingestion_applies_good_records_and_dead_letters_bad_ones() {
    let s = kafka_settings();
    topics(&s).await;
    let e = engine(Arc::new(MemoryStore::new()), Arc::new(NoopEvents), None, "a");
    e.create_collection(CreateCollection { name: "kb".into(), ..Default::default() }).await.unwrap();
    e.create_collection(CreateCollection { name: "vec".into(), dimension: Some(3), ..Default::default() })
        .await
        .unwrap();

    let good_text = json!({"op": "upsert", "collection": "kb", "id": "doc-1",
                           "text": "# Pricing\n\nThe Lumen plan costs nothing for the first month."});
    produce(&s, Some("kb/doc-1"), &good_text.to_string()).await;
    produce(
        &s,
        Some("vec/v1"),
        &json!({"op": "upsert", "collection": "vec", "id": "v1", "vector": [1.0, 0.0, 0.0]}).to_string(),
    )
    .await;
    produce(&s, Some("kb/bad"), "{not json").await;
    produce(&s, Some("kb/other"), &json!({"op": "delete", "collection": "kb", "id": "doc-1"}).to_string()).await;
    produce(
        &s,
        Some("missing/x"),
        &json!({"op": "upsert", "collection": "missing", "id": "x", "text": "Hello."}).to_string(),
    )
    .await;
    produce(
        &s,
        Some("vec/v2"),
        &json!({"op": "upsert", "collection": "vec", "id": "v2", "vector": [1.0, 2.0]}).to_string(),
    )
    .await;

    let (tx, rx) = watch::channel(false);
    let mut opts = IngestOptions::from_settings(&s);
    opts.retry =
        RetryPolicy { max_attempts: 2, base_delay: Duration::from_millis(10), max_delay: Duration::from_millis(10) };
    let handle = tokio::spawn(run_ingest(e.clone(), s.clone(), opts.clone(), rx));

    let dlt = read_all(&s, &s.dlt_topic(), 4).await;
    eventually(|| e.collection("vec").map(|c| c.info().vectors == 1).unwrap_or(false)).await;
    eventually(|| e.collection("kb").map(|c| c.info().documents == 1).unwrap_or(false)).await;
    let mut reasons: Vec<(String, String)> = dlt
        .iter()
        .map(|m| (String::from_utf8_lossy(m.key().unwrap()).into_owned(), header(m, "dlt-reason").unwrap()))
        .collect();
    reasons.sort();
    assert_eq!(
        reasons,
        [
            ("kb/bad".to_string(), "poison".to_string()),
            ("kb/other".to_string(), "poison".to_string()),
            ("missing/x".to_string(), "rejected".to_string()),
            ("vec/v2".to_string(), "rejected".to_string()),
        ]
    );
    for m in &dlt {
        assert_eq!(header(m, "dlt-original-topic").as_deref(), Some(s.upsert_topic().as_str()));
        assert_eq!(header(m, "dlt-consumer-group").as_deref(), Some(opts.group.as_str()));
        assert_eq!(header(m, "trace-id").as_deref(), Some("t-1"), "original headers are kept");
        assert!(header(m, "dlt-error-message").is_some());
    }
    let hits = e
        .search("kb", SearchQuery { text: Some("Lumen plan price".into()), k: Some(1), ..Default::default() })
        .await
        .unwrap();
    assert_eq!(hits.hits[0].id, "doc-1");

    tx.send(true).unwrap();
    let stats = handle.await.unwrap().unwrap();
    assert_eq!((stats.applied, stats.dead_lettered), (2, 4));

    // Offsets were committed: a restarted consumer in the same group sees only new records.
    produce(
        &s,
        Some("kb/doc-2"),
        &json!({"op": "upsert", "collection": "kb", "id": "doc-2", "text": "# Two\n\nSecond document."}).to_string(),
    )
    .await;
    let (tx, rx) = watch::channel(false);
    let handle = tokio::spawn(run_ingest(e.clone(), s.clone(), opts, rx));
    eventually(|| e.collection("kb").map(|c| c.info().documents == 2).unwrap_or(false)).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    tx.send(true).unwrap();
    let stats = handle.await.unwrap().unwrap();
    assert_eq!((stats.applied, stats.dead_lettered), (1, 0));
    delete_topics(&s).await;
}

#[tokio::test]
async fn an_outage_of_the_store_delays_records_and_loses_none() {
    let s = kafka_settings();
    topics(&s).await;
    let store = Arc::new(MemoryStore::new());
    let e = engine(store.clone(), Arc::new(NoopEvents), None, "a");
    e.create_collection(CreateCollection { name: "vec".into(), dimension: Some(2), ..Default::default() })
        .await
        .unwrap();
    store.fail_next_writes(9);
    // One key, one partition: the last value must win although the first write waits longest.
    for x in 0..3 {
        let rec = json!({"op": "upsert", "collection": "vec", "id": "v", "vector": [x, 1.0]});
        produce(&s, Some("vec/v"), &rec.to_string()).await;
    }
    let (tx, rx) = watch::channel(false);
    let mut opts = IngestOptions::from_settings(&s);
    opts.retry =
        RetryPolicy { max_attempts: 2, base_delay: Duration::from_millis(10), max_delay: Duration::from_millis(50) };
    let handle = tokio::spawn(run_ingest(e.clone(), s.clone(), opts, rx));
    eventually(|| e.collection("vec").unwrap().version() == 3).await;
    let q = SearchQuery { vector: Some(vec![2.0, 1.0]), ..Default::default() };
    let hits = e.search("vec", q).await.unwrap().hits;
    assert_eq!((hits.len(), hits[0].distance < 1e-6), (1, true), "{hits:?}");
    // Offsets are committed in order, after the writes: nothing is left to do.
    tx.send(true).unwrap();
    let stats = handle.await.unwrap().unwrap();
    assert_eq!((stats.applied, stats.dead_lettered), (3, 0));
    assert_eq!(e.metrics().ingest_records.with_label_values(&["waiting"]).get(), 4);
    delete_topics(&s).await;
}

#[tokio::test]
async fn a_bad_record_of_any_size_reaches_the_dead_letter_topic() {
    let s = kafka_settings();
    topics(&s).await;
    let e = engine(Arc::new(MemoryStore::new()), Arc::new(NoopEvents), None, "a");
    e.create_collection(CreateCollection { name: "vec".into(), dimension: Some(2), ..Default::default() })
        .await
        .unwrap();
    // Larger than librdkafka's own limit; and so close to the broker's that the dead letter,
    // which has more headers, is refused. Random letters, because compressible ones shrink.
    let mut rng = vse::index::rng::SplitMix64::new(1);
    let mut letters = |n: usize| (0..n).map(|_| char::from(33 + rng.below(90) as u8)).collect::<String>();
    let sizes = [1_010_000, 1_048_300];
    let p: rdkafka::producer::FutureProducer = client_config(&s).set("message.max.bytes", "2000000").create().unwrap();
    let topic = s.upsert_topic();
    for n in sizes {
        let payload = letters(n);
        let rec: FutureRecord<'_, str, str> = FutureRecord::to(&topic).key("vec/big").payload(&payload);
        p.send(rec, Timeout::After(Duration::from_secs(10))).await.map_err(|(e, _)| e).unwrap();
    }
    let good = json!({"op": "upsert", "collection": "vec", "id": "big", "vector": [1.0, 0.0]});
    produce(&s, Some("vec/big"), &good.to_string()).await;

    let (tx, rx) = watch::channel(false);
    let handle = tokio::spawn(run_ingest(e.clone(), s.clone(), IngestOptions::from_settings(&s), rx));
    eventually(|| e.collection("vec").unwrap().info().vectors == 1).await;
    tx.send(true).unwrap();
    let stats = handle.await.unwrap().unwrap();
    assert_eq!((stats.applied, stats.dead_lettered), (1, 2));
    let dlt = read_all(&s, &s.dlt_topic(), 2).await;
    let sent: Vec<(usize, Option<String>)> =
        dlt.iter().map(|m| (m.payload().unwrap().len(), header(m, "dlt-payload-cut-from-bytes"))).collect();
    assert_eq!(sent, [(sizes[0], None), (100_000, Some(sizes[1].to_string()))]);
    assert!(dlt.iter().all(|m| header(m, "dlt-reason").as_deref() == Some("poison")));
    delete_topics(&s).await;
}

#[tokio::test]
async fn replicas_follow_each_other_through_collection_changed() {
    let s = kafka_settings();
    topics(&s).await;
    let db = TestDb::new().await;
    let a = engine(db.store.clone(), Arc::new(KafkaEvents::new(&s).unwrap()), None, "replica-a");
    let b = engine(db.reopen(), Arc::new(NoopEvents), None, "replica-b");
    b.load().await.unwrap();
    let (tx, rx) = watch::channel(false);
    let group = format!("vse-sync-test-{}", unique());
    let handle = tokio::spawn(run_sync(b.clone(), s.clone(), group.clone(), rx));
    // The sync consumer starts at the end of the log, so wait until its group is stable
    // (partitions assigned) before writing.
    wait_for_stable_group(&s, &group).await;

    a.create_collection(CreateCollection { name: "kb".into(), ..Default::default() }).await.unwrap();
    a.upsert_documents("kb", vse::corpus::documents().into_iter().take(3).collect()).await.unwrap();
    eventually(|| b.collection("kb").map(|c| c.version() == 1).unwrap_or(false)).await;
    a.delete_documents("kb", vec![vse::corpus::DOCUMENTS[0].0.to_string()]).await.unwrap();
    eventually(|| b.collection("kb").map(|c| c.version() == 2 && c.info().documents == 2).unwrap_or(false)).await;
    assert!(b.metrics().sync_applied.with_label_values(&["incremental"]).get() >= 1);

    tx.send(true).unwrap();
    handle.await.unwrap().unwrap();
    delete_topics(&s).await;
    db.drop().await;
}

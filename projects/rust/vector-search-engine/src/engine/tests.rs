// Author: Animesh Kumar Dubey

//! Engine tests against the memory store, the hashing embedder and the extractive
//! answerer.

use super::*;
use crate::embed::HashingEmbedder;
use crate::events::MemoryEvents;
use crate::llm::ExtractiveAnswerer;
use crate::store::{MemoryStore, WriteOutcome};
use async_trait::async_trait;
use serde_json::json;

const DOCS: &[(&str, &str)] = &[
    (
        "backups",
        "# Backups\n\nNimbus takes a snapshot of every volume at 02:00 UTC each night. \
         Snapshots are kept for 35 days and copied to a second region.\n\n## Restores\n\n\
         A restore creates a new volume from a snapshot in about four minutes.",
    ),
    (
        "keys",
        "# API keys\n\nAPI keys are rotated every 90 days. A rotated key keeps working for a \
         grace period of 24 hours so clients can switch without downtime.",
    ),
    (
        "regions",
        "# Regions\n\nNimbus runs in three regions: north, central and south. \
         Each region has three availability zones.",
    ),
];

struct Fixture {
    engine: Engine,
    store: Arc<MemoryStore>,
    events: Arc<MemoryEvents>,
}

fn settings() -> EngineSettings {
    EngineSettings { instance_id: "test-a".into(), min_tombstones: 4, ..EngineSettings::default() }
}

fn fixture_with(store: Arc<MemoryStore>, generator: Arc<dyn Generator>, instance: &str) -> Fixture {
    let events = Arc::new(MemoryEvents::default());
    let s = EngineSettings { instance_id: instance.into(), ..settings() };
    let engine = Engine::new(
        store.clone(),
        Arc::new(HashingEmbedder::new(128)),
        generator,
        events.clone(),
        None,
        Metrics::new(),
        s,
    );
    Fixture { engine, store, events }
}

fn fixture() -> Fixture {
    fixture_with(Arc::new(MemoryStore::new()), Arc::new(ExtractiveAnswerer), "test-a")
}

fn doc(id: &str, text: &str) -> TextDocument {
    TextDocument { id: id.into(), text: text.into(), title: None, metadata: Metadata::new() }
}

async fn with_docs(f: &Fixture) {
    f.engine.create_collection(CreateCollection { name: "kb".into(), ..Default::default() }).await.unwrap();
    let docs = DOCS.iter().map(|(id, t)| doc(id, t)).collect();
    f.engine.upsert_documents("kb", docs).await.unwrap();
}

fn text_query(t: &str, k: usize) -> SearchQuery {
    SearchQuery { text: Some(t.into()), k: Some(k), ..Default::default() }
}

#[tokio::test]
async fn create_validates_and_rejects_duplicates() {
    let f = fixture();
    let info = f.engine.create_collection(CreateCollection { name: "kb".into(), ..Default::default() }).await.unwrap();
    assert_eq!(info.dimension, 128);
    assert_eq!(info.embedder.as_deref(), Some("hashing-stand-in-128"));
    assert!(matches!(
        f.engine.create_collection(CreateCollection { name: "kb".into(), ..Default::default() }).await,
        Err(EngineError::Conflict(_))
    ));
    for bad in ["Bad", "", "a b", "-x"] {
        let r = f.engine.create_collection(CreateCollection { name: bad.into(), ..Default::default() }).await;
        assert!(matches!(r, Err(EngineError::Invalid(_))), "{bad}");
    }
    let r = f.engine.create_collection(CreateCollection { name: "m1".into(), m: Some(1), ..Default::default() }).await;
    assert!(matches!(r, Err(EngineError::Index(_))));
    assert_eq!(f.engine.list().len(), 1);
    assert_eq!(f.events.events.lock()[0].change, ChangeKind::Created);
}

#[tokio::test]
async fn text_documents_are_chunked_embedded_and_searchable() {
    let f = fixture();
    with_docs(&f).await;
    let info = f.engine.collection("kb").unwrap().info();
    assert_eq!(info.documents, 3);
    assert!(info.vectors >= 4, "backups has two sections: {info:?}");
    assert_eq!(info.version, 1);
    let r = f.engine.search("kb", text_query("how often are API keys rotated", 3)).await.unwrap();
    assert_eq!(r.hits[0].id, "keys");
    assert_eq!(r.hits[0].title.as_deref(), Some("API keys"));
    assert_eq!(r.stats.strategy, "hnsw");
    let r = f.engine.search("kb", text_query("restore a volume from a snapshot", 1)).await.unwrap();
    assert_eq!((r.hits[0].id.as_str(), r.hits[0].heading.as_deref()), ("backups", Some("Restores")));
}

#[tokio::test]
async fn unchanged_documents_do_not_bump_the_version() {
    let f = fixture();
    with_docs(&f).await;
    let r = f.engine.upsert_documents("kb", vec![doc("keys", DOCS[1].1)]).await.unwrap();
    assert_eq!(r.unchanged, vec!["keys".to_string()]);
    assert!(r.upserted.is_empty());
    assert_eq!(r.version, 1);
}

#[tokio::test]
async fn replacing_a_document_removes_its_old_chunks() {
    let f = fixture();
    with_docs(&f).await;
    let before = f.engine.collection("kb").unwrap().info().vectors;
    f.engine.upsert_documents("kb", vec![doc("backups", "# Backups\n\nBackups now run hourly.")]).await.unwrap();
    let c = f.engine.collection("kb").unwrap();
    let info = c.info();
    assert_eq!(info.version, 2);
    assert!(info.vectors < before);
    let r = f.engine.search("kb", text_query("restore a volume", 10)).await.unwrap();
    assert!(r.hits.iter().all(|h| h.text.as_deref().is_none_or(|t| !t.contains("four minutes"))));
    assert_eq!(f.store.load_chunks("kb", false).await.unwrap().len(), info.vectors);
}

#[tokio::test]
async fn deletes_remove_documents_everywhere() {
    let f = fixture();
    with_docs(&f).await;
    let r = f.engine.delete_documents("kb", vec!["keys".into(), "missing".into()]).await.unwrap();
    assert_eq!(r.deleted, vec!["keys".to_string()]);
    let hits = f.engine.search("kb", text_query("API keys rotated", 10)).await.unwrap().hits;
    assert!(hits.iter().all(|h| h.id != "keys"));
    let last = f.events.events.lock().last().cloned().unwrap();
    assert_eq!((last.change, last.version), (ChangeKind::DocumentsDeleted, 2));
}

#[tokio::test]
async fn vector_collections_check_dimension_and_filter() {
    let f = fixture();
    f.engine
        .create_collection(CreateCollection {
            name: "v".into(),
            dimension: Some(3),
            metric: Some(Metric::L2),
            ..Default::default()
        })
        .await
        .unwrap();
    let recs: Vec<VectorRecord> = (0..50)
        .map(|i| VectorRecord {
            id: format!("p{i}"),
            vector: vec![i as f32, 0.0, 1.0],
            metadata: json!({"even": i % 2 == 0, "n": i}).as_object().cloned().unwrap(),
            text: None,
            title: None,
        })
        .collect();
    f.engine.upsert_vectors("v", recs).await.unwrap();
    let bad = VectorRecord { id: "x".into(), vector: vec![1.0], metadata: Metadata::new(), text: None, title: None };
    assert!(matches!(f.engine.upsert_vectors("v", vec![bad]).await, Err(EngineError::Index(_))));
    let nan = VectorRecord {
        id: "x".into(),
        vector: vec![f32::NAN, 0.0, 0.0],
        metadata: Metadata::new(),
        text: None,
        title: None,
    };
    assert!(f.engine.upsert_vectors("v", vec![nan]).await.is_err());
    assert!(matches!(f.engine.upsert_documents("v", vec![doc("d", "Some text.")]).await, Err(EngineError::Invalid(_))));
    assert!(f.engine.search("v", text_query("x", 1)).await.is_err());

    let q = SearchQuery { vector: Some(vec![10.2, 0.0, 1.0]), k: Some(3), ..Default::default() };
    let hits = f.engine.search("v", q).await.unwrap().hits;
    assert_eq!(hits.iter().map(|h| h.id.as_str()).collect::<Vec<_>>(), ["p10", "p11", "p9"]);

    let filter: Filter = serde_json::from_value(json!({"and": [{"eq": {"key": "even", "value": false}},
                                                              {"range": {"key": "n", "lt": 6}}]}))
    .unwrap();
    let q = SearchQuery { vector: Some(vec![10.2, 0.0, 1.0]), k: Some(5), filter: Some(filter), ..Default::default() };
    let r = f.engine.search("v", q).await.unwrap();
    assert_eq!(r.hits.iter().map(|h| h.id.as_str()).collect::<Vec<_>>(), ["p5", "p3", "p1"]);
    assert_eq!(r.stats.strategy, "brute_force");
}

#[tokio::test]
async fn bad_requests_are_rejected() {
    let f = fixture();
    with_docs(&f).await;
    assert!(matches!(f.engine.search("nope", text_query("x", 1)).await, Err(EngineError::NotFound(_))));
    assert!(f.engine.search("kb", text_query("x", 0)).await.is_err());
    assert!(f.engine.search("kb", text_query("x", 1000)).await.is_err());
    assert!(f.engine.search("kb", SearchQuery::default()).await.is_err());
    assert!(f.engine.search("kb", SearchQuery { ef: Some(0), ..text_query("x", 1) }).await.is_err());
    assert!(f.engine.upsert_documents("kb", vec![doc("a#1", "Text.")]).await.is_err());
    assert!(f.engine.upsert_documents("kb", vec![doc("a", "One."), doc("a", "Two.")]).await.is_err());
    assert!(f.engine.upsert_documents("kb", vec![doc("a", "   ")]).await.is_err());
    assert!(f.engine.delete_documents("kb", vec![]).await.is_err());
}

#[tokio::test]
async fn answers_cite_retrieved_passages() {
    let f = fixture();
    with_docs(&f).await;
    let r = f
        .engine
        .ask("kb", AskRequest { question: "How long are snapshots kept?".into(), ..Default::default() })
        .await
        .unwrap();
    assert!(!r.refused, "{r:?}");
    assert!(r.answer.contains("35 days"), "{}", r.answer);
    assert!(r.answer.contains("[1]"));
    assert_eq!(r.citations[0].id, "backups");
    assert!(r.support >= r.min_support);
    assert_eq!(r.generator, "extractive-stand-in");
    assert!(r.sentences.iter().all(|s| s.valid));
}

#[tokio::test]
async fn unsupported_questions_are_refused() {
    let f = fixture();
    with_docs(&f).await;
    let r = f
        .engine
        .ask(
            "kb",
            AskRequest { question: "What is the price of the enterprise plan in euros?".into(), ..Default::default() },
        )
        .await
        .unwrap();
    assert!(r.refused);
    assert_eq!(r.answer, REFUSAL);
    assert!(r.reason.unwrap().contains("support"));
    assert!(r.citations.is_empty());
    assert!(f.engine.ask("kb", AskRequest { question: " ".into(), ..Default::default() }).await.is_err());
    let r = f.engine.ask("kb", AskRequest { question: "x".into(), min_support: Some(2.0), ..Default::default() }).await;
    assert!(r.is_err());
}

struct FixedGenerator(Result<String, u16>);

#[async_trait]
impl Generator for FixedGenerator {
    fn name(&self) -> &str {
        "fixed"
    }
    async fn generate(&self, _: &GenerationRequest) -> Result<String, ModelError> {
        self.0.clone().map_err(|status| ModelError::Status { status, message: "boom".into() })
    }
}

#[tokio::test]
async fn invalid_citations_are_dropped_or_refused() {
    let q = AskRequest { question: "How long are snapshots kept?".into(), ..Default::default() };
    let generator = Arc::new(FixedGenerator(Ok(
        "Snapshots are kept for 35 days [1]. They are free [9]. Unsupported claim.".into(),
    )));
    let f = fixture_with(Arc::new(MemoryStore::new()), generator, "a");
    with_docs(&f).await;
    let r = f.engine.ask("kb", q.clone()).await.unwrap();
    assert!(!r.refused);
    assert_eq!(r.answer, "Snapshots are kept for 35 days [1].");
    assert_eq!(r.dropped_sentences, 2);

    let generator = Arc::new(FixedGenerator(Ok("Snapshots are kept forever [7].".into())));
    let f = fixture_with(Arc::new(MemoryStore::new()), generator, "a");
    with_docs(&f).await;
    let r = f.engine.ask("kb", q.clone()).await.unwrap();
    assert!(r.refused);
    assert!(r.reason.unwrap().contains("valid citation"));

    let f = fixture_with(Arc::new(MemoryStore::new()), Arc::new(FixedGenerator(Err(503))), "a");
    with_docs(&f).await;
    let r = f.engine.ask("kb", q).await.unwrap();
    assert!(r.refused);
    assert!(r.reason.unwrap().contains("generator failed"));
}

#[tokio::test]
async fn load_rebuilds_then_uses_the_snapshot() {
    let store = Arc::new(MemoryStore::new());
    let a = fixture_with(store.clone(), Arc::new(ExtractiveAnswerer), "a");
    with_docs(&a).await;
    let expected = a.engine.search("kb", text_query("availability zones", 3)).await.unwrap().hits;

    let b = fixture_with(store.clone(), Arc::new(ExtractiveAnswerer), "b");
    let report = b.engine.load().await.unwrap();
    assert_eq!(report.rebuilt, vec!["kb".to_string()]);
    assert_eq!(store.load_snapshot("kb").await.unwrap().unwrap().version, 1);

    let c = fixture_with(store.clone(), Arc::new(ExtractiveAnswerer), "c");
    let report = c.engine.load().await.unwrap();
    assert_eq!(report.from_snapshot, vec!["kb".to_string()]);
    let got = c.engine.search("kb", text_query("availability zones", 3)).await.unwrap().hits;
    assert_eq!(got.iter().map(|h| &h.id).collect::<Vec<_>>(), expected.iter().map(|h| &h.id).collect::<Vec<_>>());
    let ask = c
        .engine
        .ask("kb", AskRequest { question: "How many regions does Nimbus run in?".into(), ..Default::default() })
        .await
        .unwrap();
    assert!(!ask.refused, "{ask:?}");

    // A write after the snapshot makes it stale: the next load rebuilds.
    a.engine.delete_documents("kb", vec!["regions".into()]).await.unwrap();
    let d = fixture_with(store, Arc::new(ExtractiveAnswerer), "d");
    assert_eq!(d.engine.load().await.unwrap().rebuilt, vec!["kb".to_string()]);
    assert_eq!(d.engine.collection("kb").unwrap().info().documents, 2);
}

#[tokio::test]
async fn periodic_snapshots_only_save_changed_collections() {
    let f = fixture();
    with_docs(&f).await;
    assert_eq!(f.engine.snapshot_changed().await, vec!["kb".to_string()]);
    assert!(f.engine.snapshot_changed().await.is_empty());
    let (bytes, version) = f.engine.snapshot("kb").await.unwrap();
    assert!(bytes > 100);
    assert_eq!(version, 1);
}

#[tokio::test]
async fn remote_changes_apply_incrementally_or_reload() {
    let store = Arc::new(MemoryStore::new());
    let a = fixture_with(store.clone(), Arc::new(ExtractiveAnswerer), "a");
    let b = fixture_with(store.clone(), Arc::new(ExtractiveAnswerer), "b");
    with_docs(&a).await;
    // b learns about the collection from the events a published.
    let published = a.events.events.lock().clone();
    for ev in published {
        b.engine.apply_remote_change(&ev).await.unwrap();
    }
    assert_eq!(b.engine.collection("kb").unwrap().version(), 1);
    let first = a.events.events.lock()[0].clone();
    assert_eq!(b.engine.apply_remote_change(&first).await.unwrap(), "skipped");

    a.engine.upsert_documents("kb", vec![doc("new", "# New\n\nThe new service is called Lumen.")]).await.unwrap();
    let ev = a.events.events.lock().last().cloned().unwrap();
    assert_eq!(b.engine.apply_remote_change(&ev).await.unwrap(), "incremental");
    assert_eq!(b.engine.search("kb", text_query("Lumen service", 1)).await.unwrap().hits[0].id, "new");

    // Two writes, b only sees the second: a gap triggers a reload.
    a.engine.delete_documents("kb", vec!["new".into()]).await.unwrap();
    a.engine.delete_documents("kb", vec!["keys".into()]).await.unwrap();
    let ev = a.events.events.lock().last().cloned().unwrap();
    assert_eq!(b.engine.apply_remote_change(&ev).await.unwrap(), "reload");
    assert_eq!(b.engine.collection("kb").unwrap().version(), 4);
    assert_eq!(b.engine.collection("kb").unwrap().info().documents, 2);

    let own = CollectionChanged { origin: "b".into(), ..ev };
    assert_eq!(b.engine.apply_remote_change(&own).await.unwrap(), "own");
}

#[tokio::test]
async fn reconcile_catches_up_without_events() {
    let store = Arc::new(MemoryStore::new());
    let a = fixture_with(store.clone(), Arc::new(ExtractiveAnswerer), "a");
    let b = fixture_with(store.clone(), Arc::new(ExtractiveAnswerer), "b");
    b.engine.load().await.unwrap();
    with_docs(&a).await;
    assert_eq!(b.engine.reconcile().await.unwrap(), vec!["kb".to_string()]);
    assert!(b.engine.reconcile().await.unwrap().is_empty());
    a.engine.delete_collection("kb").await.unwrap();
    assert_eq!(b.engine.reconcile().await.unwrap(), vec!["kb".to_string()]);
    assert!(b.engine.list().is_empty());
}

#[tokio::test]
async fn heavy_deletes_trigger_compaction() {
    let f = fixture();
    f.engine
        .create_collection(CreateCollection { name: "v".into(), dimension: Some(4), ..Default::default() })
        .await
        .unwrap();
    let recs: Vec<VectorRecord> = (0..40)
        .map(|i| VectorRecord {
            id: format!("p{i}"),
            vector: vec![1.0, i as f32, (i % 7) as f32, 0.5],
            metadata: Metadata::new(),
            text: None,
            title: None,
        })
        .collect();
    f.engine.upsert_vectors("v", recs).await.unwrap();
    f.engine.delete_documents("v", (0..20).map(|i| format!("p{i}")).collect()).await.unwrap();
    let info = f.engine.collection("v").unwrap().info();
    assert_eq!((info.vectors, info.tombstones), (20, 0));
    assert_eq!(f.engine.metrics().compactions.with_label_values(&["v"]).get(), 1);
    f.engine.delete_documents("v", vec!["p20".into()]).await.unwrap();
    assert_eq!(f.engine.compact("v").await.unwrap(), 1);
}

#[tokio::test]
async fn failed_store_writes_leave_the_index_untouched() {
    let f = fixture();
    with_docs(&f).await;
    let before = f.engine.collection("kb").unwrap().info();
    f.store.fail_next_writes(1);
    let err = f.engine.upsert_documents("kb", vec![doc("x", "# X\n\nSomething new.")]).await.unwrap_err();
    assert!(err.is_retryable());
    assert_eq!(f.engine.collection("kb").unwrap().info(), before);
    assert!(f.engine.upsert_documents("kb", vec![doc("x", "# X\n\nSomething new.")]).await.is_ok());
}

#[tokio::test]
async fn kafka_messages_are_applied() {
    let f = fixture();
    with_docs(&f).await;
    let msg: VectorUpsertMessage = serde_json::from_value(json!({
        "op": "upsert", "collection": "kb", "id": "ing", "text": "# Ingested\n\nIngested documents arrive over Kafka."
    }))
    .unwrap();
    let r = f.engine.apply_ingest(&msg).await.unwrap();
    assert_eq!(r.upserted, vec!["ing".to_string()]);
    // Redelivery of the same record is a no-op.
    assert_eq!(f.engine.apply_ingest(&msg).await.unwrap().unchanged, vec!["ing".to_string()]);
    let del: VectorUpsertMessage =
        serde_json::from_value(json!({"op": "delete", "collection": "kb", "id": "ing"})).unwrap();
    assert_eq!(f.engine.apply_ingest(&del).await.unwrap().deleted, vec!["ing".to_string()]);
    let missing: VectorUpsertMessage =
        serde_json::from_value(json!({"op": "delete", "collection": "zz", "id": "a"})).unwrap();
    let e = f.engine.apply_ingest(&missing).await.unwrap_err();
    assert!(!e.is_retryable());
}

#[tokio::test]
async fn exact_and_hnsw_agree_on_small_collections() {
    let f = fixture();
    with_docs(&f).await;
    let v = f.engine.embed_text("snapshot retention").await.unwrap();
    let exact = f.engine.exact_search("kb", &v, 3).unwrap();
    let approx =
        f.engine.search("kb", SearchQuery { vector: Some(v), k: Some(3), ..Default::default() }).await.unwrap();
    assert_eq!(
        exact.iter().map(|e| (e.0.clone(), e.1)).collect::<Vec<_>>(),
        approx.hits.iter().map(|h| (h.id.clone(), h.chunk)).collect::<Vec<_>>()
    );
    assert!(f.engine.store_exact_search("kb", &[0.0; 128], 3).await.unwrap().is_none());
}

fn record(id: &str, vector: &[f32]) -> VectorRecord {
    VectorRecord { id: id.into(), vector: vector.to_vec(), metadata: Metadata::new(), text: None, title: None }
}

async fn create_vectors(e: &Engine, name: &str, dimension: usize) {
    let req = CreateCollection {
        name: name.into(),
        dimension: Some(dimension),
        metric: Some(Metric::L2),
        ..Default::default()
    };
    e.create_collection(req).await.unwrap();
}

/// Replicas with nothing but the store in common.
fn replicas<const N: usize>(store: &Arc<MemoryStore>, names: [&str; N]) -> [Fixture; N] {
    names.map(|n| fixture_with(store.clone(), Arc::new(ExtractiveAnswerer), n))
}

async fn nearest(e: &Engine, name: &str, v: &[f32]) -> Vec<(String, f32)> {
    let q = SearchQuery { vector: Some(v.to_vec()), k: Some(5), ..Default::default() };
    e.search(name, q).await.unwrap().hits.into_iter().map(|h| (h.id, h.distance)).collect()
}

fn last_event(f: &Fixture) -> CollectionChanged {
    f.events.events.lock().last().cloned().unwrap()
}

#[tokio::test]
async fn two_writers_do_not_hide_each_others_documents() {
    let [a, b] = replicas(&Arc::new(MemoryStore::new()), ["a", "b"]);
    create_vectors(&a.engine, "v", 2).await;
    b.engine.load().await.unwrap();
    a.engine.upsert_vectors("v", vec![record("x", &[1.0, 0.0])]).await.unwrap();
    // b writes before the event about x arrives.
    let r = b.engine.upsert_vectors("v", vec![record("y", &[0.0, 1.0])]).await.unwrap();
    assert_eq!((r.version, r.upserted.as_slice()), (2, &["y".to_string()][..]));
    assert_eq!(b.engine.apply_remote_change(&last_event(&a)).await.unwrap(), "skipped");
    assert!(b.engine.reconcile().await.unwrap().is_empty());
    assert_eq!(b.engine.collection("v").unwrap().info().vectors, 2);
    assert_eq!(nearest(&b.engine, "v", &[1.0, 0.0]).await[0], ("x".to_string(), 0.0));
    // A delete that jumps over another replica's write, and the event for it.
    a.engine.delete_documents("v", vec!["x".into()]).await.unwrap();
    b.engine.delete_documents("v", vec!["y".into()]).await.unwrap();
    a.engine.apply_remote_change(&last_event(&b)).await.unwrap();
    for f in [&a, &b] {
        assert_eq!(f.engine.collection("v").unwrap().info().vectors, 0);
        assert_eq!(f.engine.collection("v").unwrap().version(), 4);
    }
}

#[tokio::test]
async fn a_replaced_document_is_not_outdated_in_a_replica_or_its_snapshot() {
    let store = Arc::new(MemoryStore::new());
    let [a, b, c] = replicas(&store, ["a", "b", "c"]);
    create_vectors(&a.engine, "v", 2).await;
    a.engine.upsert_vectors("v", vec![record("x", &[1.0, 0.0]), record("y", &[0.0, 1.0])]).await.unwrap();
    b.engine.load().await.unwrap();
    a.engine.upsert_vectors("v", vec![record("x", &[9.0, 9.0])]).await.unwrap();
    b.engine.upsert_vectors("v", vec![record("y", &[5.0, 5.0])]).await.unwrap();
    assert_eq!(nearest(&b.engine, "v", &[9.0, 9.0]).await[0], ("x".to_string(), 0.0));
    assert_eq!(b.engine.snapshot_changed().await, ["v"]);
    assert_eq!(c.engine.load().await.unwrap().from_snapshot, ["v"]);
    assert_eq!(nearest(&c.engine, "v", &[9.0, 9.0]).await[0], ("x".to_string(), 0.0));
}

#[tokio::test]
async fn a_replica_far_behind_builds_a_new_index() {
    let store = Arc::new(MemoryStore::new());
    let [a, b] = replicas(&store, ["a", "b"]);
    create_vectors(&a.engine, "v", 2).await;
    b.engine.load().await.unwrap();
    let many = |shift: f32| (0..1200).map(|i| record(&format!("p{i}"), &[i as f32, shift])).collect::<Vec<_>>();
    a.engine.upsert_vectors("v", many(0.0)).await.unwrap();
    a.engine.upsert_vectors("v", many(1.0)).await.unwrap();
    b.engine.upsert_vectors("v", vec![record("own", &[-5.0, 0.0])]).await.unwrap();
    let info = b.engine.collection("v").unwrap().info();
    assert_eq!((info.vectors, info.tombstones, info.version), (1201, 0, 3));
    assert_eq!(nearest(&b.engine, "v", &[700.0, 1.0]).await[0], ("p700".to_string(), 0.0));
}

#[tokio::test]
async fn snapshots_that_may_be_wrong_are_rebuilt() {
    let store = Arc::new(MemoryStore::new());
    let [a, b, c, d] = replicas(&store, ["a", "b", "c", "d"]);
    create_vectors(&a.engine, "v", 2).await;
    a.engine.upsert_vectors("v", vec![record("x", &[1.0, 0.0]), record("y", &[0.0, 1.0])]).await.unwrap();
    a.engine.snapshot("v").await.unwrap();
    let id = store.get_collection("v").await.unwrap().unwrap().id;
    let good = store.load_snapshot("v").await.unwrap().unwrap().data;

    // Right version and ids, but x's vector is an old one.
    let mut graph = Hnsw::new(2, Metric::L2, HnswParams::default()).unwrap();
    graph.insert("x#0", &[7.0, 7.0], Metadata::new()).unwrap();
    graph.insert("y#0", &[0.0, 1.0], Metadata::new()).unwrap();
    let old = content_digest([("x", "sha of the old x", 1), ("y", "sha of y", 1)].into_iter());
    store.save_snapshot(id, 1, 2, 2, &snapshot::to_bytes(&graph, &old)).await.unwrap();
    assert_eq!(b.engine.load().await.unwrap().rebuilt, ["v"]);
    assert_eq!(nearest(&b.engine, "v", &[1.0, 0.0]).await[0], ("x".to_string(), 0.0));
    assert_eq!(store.load_snapshot("v").await.unwrap().unwrap().data.len(), good.len(), "a good one replaced it");

    // The previous format, whatever its content.
    let mut v1 = good[..good.len() - 4].to_vec();
    v1[8] = 1;
    v1.extend(crc32fast::hash(&v1).to_le_bytes());
    store.save_snapshot(id, 1, 2, 2, &v1).await.unwrap();
    assert_eq!(c.engine.load().await.unwrap().rebuilt, ["v"]);
    assert_eq!(d.engine.load().await.unwrap().from_snapshot, ["v"]);
}

#[tokio::test]
async fn a_stored_chunk_that_does_not_fit_does_not_keep_the_service_down() {
    let store = Arc::new(MemoryStore::new());
    let [a, b] = replicas(&store, ["a", "b"]);
    create_vectors(&a.engine, "v", 2).await;
    a.engine.upsert_vectors("v", vec![record("x", &[1.0, 0.0])]).await.unwrap();
    // The previous version could store this after a collection was created again.
    let doc = DocumentWrite {
        doc_id: "bad".into(),
        title: None,
        body: None,
        metadata: Metadata::new(),
        content_sha256: "s".into(),
        chunks: vec![ChunkWrite { chunk_index: 0, heading: None, text: None, embedding: vec![1.0; 5] }],
    };
    let id = store.get_collection("v").await.unwrap().unwrap().id;
    store.write("v", id, &WriteBatch { upserts: vec![doc], deletes: vec![] }).await.unwrap();
    b.engine.load().await.unwrap();
    a.engine.reconcile().await.unwrap();
    for f in [&a, &b] {
        assert_eq!(nearest(&f.engine, "v", &[1.0, 0.0]).await, [("x".to_string(), 0.0)]);
    }
}

#[tokio::test]
async fn only_the_store_decides_that_a_document_is_unchanged() {
    let store = Arc::new(MemoryStore::new());
    let [a, b] = replicas(&store, ["a", "b"]);
    with_docs(&a).await;
    create_vectors(&a.engine, "v", 2).await;
    a.engine.upsert_vectors("v", vec![record("x", &[1.0, 0.0])]).await.unwrap();
    b.engine.load().await.unwrap();
    a.engine.delete_documents("v", vec!["x".into()]).await.unwrap();
    a.engine.delete_documents("kb", vec!["keys".into()]).await.unwrap();
    // b still has both in memory.
    let r = b.engine.upsert_vectors("v", vec![record("x", &[1.0, 0.0])]).await.unwrap();
    assert_eq!((r.upserted, r.unchanged), (vec!["x".to_string()], vec![]));
    let r = b.engine.upsert_documents("kb", vec![doc("keys", DOCS[1].1)]).await.unwrap();
    assert_eq!((r.upserted, r.unchanged), (vec!["keys".to_string()], vec![]));
    assert_eq!(store.load_chunks("v", false).await.unwrap().len(), 1);
    // a does not know yet that they are back: nothing to write, but a catches up.
    let r = a.engine.upsert_vectors("v", vec![record("x", &[1.0, 0.0])]).await.unwrap();
    assert_eq!((r.version, r.unchanged), (3, vec!["x".to_string()]));
    assert_eq!(nearest(&a.engine, "v", &[1.0, 0.0]).await.len(), 1);
}

#[tokio::test]
async fn a_collection_created_elsewhere_is_found_at_once() {
    let [a, b] = replicas(&Arc::new(MemoryStore::new()), ["a", "b"]);
    b.engine.load().await.unwrap();
    a.engine.create_collection(CreateCollection { name: "later".into(), ..Default::default() }).await.unwrap();
    let msg: VectorUpsertMessage =
        serde_json::from_value(json!({"op": "upsert", "collection": "later", "id": "d", "text": "Some text here."}))
            .unwrap();
    assert_eq!(b.engine.apply_ingest(&msg).await.unwrap().version, 1);
    assert_eq!(b.engine.search("later", text_query("text", 1)).await.unwrap().hits[0].id, "d");
    for name in ["never", "no\0name"] {
        assert!(matches!(b.engine.search(name, text_query("x", 1)).await, Err(EngineError::NotFound(_))));
        assert!(matches!(b.engine.delete_collection(name).await, Err(EngineError::NotFound(_))));
    }
}

#[tokio::test]
async fn replicas_that_only_follow_compact_too() {
    let store = Arc::new(MemoryStore::new());
    let [a, b] = replicas(&store, ["a", "b"]);
    create_vectors(&a.engine, "v", 2).await;
    b.engine.load().await.unwrap();
    for round in 0..20 {
        let recs = (0..10).map(|i| record(&format!("p{i}"), &[i as f32, round as f32])).collect();
        a.engine.upsert_vectors("v", recs).await.unwrap();
        assert_eq!(b.engine.apply_remote_change(&last_event(&a)).await.unwrap(), "incremental");
    }
    let info = b.engine.collection("v").unwrap().info();
    assert_eq!(info.vectors, 10);
    assert!(info.tombstones <= 10, "{info:?}");
}

#[tokio::test]
async fn a_collection_created_again_replaces_the_old_one() {
    let store = Arc::new(MemoryStore::new());
    let [a, b] = replicas(&store, ["a", "b"]);
    create_vectors(&a.engine, "v", 2).await;
    a.engine.upsert_vectors("v", vec![record("old", &[1.0, 0.0])]).await.unwrap();
    b.engine.load().await.unwrap();
    a.engine.delete_collection("v").await.unwrap();
    let deleted = last_event(&a);
    create_vectors(&a.engine, "v", 2).await;
    a.engine.upsert_vectors("v", vec![record("new", &[1.0, 0.0])]).await.unwrap();
    // The versions are equal, the collections are not.
    assert_eq!(b.engine.reconcile().await.unwrap(), ["v"]);
    assert_eq!(nearest(&b.engine, "v", &[1.0, 0.0]).await[0].0, "new");
    // The late event of the first deletion must not drop the new collection.
    assert_eq!(b.engine.apply_remote_change(&deleted).await.unwrap(), "skipped");
    assert!(b.engine.collection("v").is_ok());
    // An event of the real deletion does.
    a.engine.delete_collection("v").await.unwrap();
    assert_eq!(b.engine.apply_remote_change(&last_event(&a)).await.unwrap(), "reload");
    assert!(b.engine.collection("v").is_err());
}

#[tokio::test]
async fn a_write_checked_against_the_old_collection_does_not_reach_the_new_one() {
    let store = Arc::new(MemoryStore::new());
    let [a, b] = replicas(&store, ["a", "b"]);
    create_vectors(&a.engine, "v", 2).await;
    b.engine.load().await.unwrap();
    a.engine.delete_collection("v").await.unwrap();
    create_vectors(&a.engine, "v", 3).await;
    let e = b.engine.upsert_vectors("v", vec![record("x", &[1.0, 0.0])]).await.unwrap_err();
    assert!(e.is_retryable(), "{e}");
    assert!(store.load_chunks("v", false).await.unwrap().is_empty());
    // Sent again it is checked against the new one.
    let e = b.engine.upsert_vectors("v", vec![record("x", &[1.0, 0.0])]).await.unwrap_err();
    assert!(matches!(e, EngineError::Index(IndexError::DimensionMismatch { expected: 3, got: 2 })), "{e}");
    b.engine.upsert_vectors("v", vec![record("x", &[1.0, 0.0, 0.0])]).await.unwrap();
    // Deleted for good: the replica drops its copy.
    a.engine.delete_collection("v").await.unwrap();
    let e = b.engine.upsert_vectors("v", vec![record("y", &[1.0, 0.0, 0.0])]).await.unwrap_err();
    assert!(matches!(e, EngineError::NotFound(_)), "{e}");
    assert!(b.engine.list().is_empty());
}

/// Holds every write back after it was stored, until the test lets it go.
struct SlowStore {
    inner: Arc<MemoryStore>,
    /// Loads of whole collections, which take 50 ms each.
    loads: AtomicU64,
    stored: tokio::sync::Notify,
    go: tokio::sync::Semaphore,
}

#[async_trait]
impl Store for SlowStore {
    fn kind(&self) -> &'static str {
        "slow"
    }
    async fn ping(&self) -> Result<(), StoreError> {
        self.inner.ping().await
    }
    async fn create_collection(&self, spec: &CollectionSpec) -> Result<CollectionRow, StoreError> {
        self.inner.create_collection(spec).await
    }
    async fn list_collections(&self) -> Result<Vec<CollectionRow>, StoreError> {
        self.inner.list_collections().await
    }
    async fn get_collection(&self, name: &str) -> Result<Option<CollectionRow>, StoreError> {
        self.inner.get_collection(name).await
    }
    async fn delete_collection(&self, name: &str) -> Result<bool, StoreError> {
        self.inner.delete_collection(name).await
    }
    async fn write(&self, name: &str, id: i64, batch: &WriteBatch) -> Result<WriteOutcome, StoreError> {
        let outcome = self.inner.write(name, id, batch).await;
        self.stored.notify_one();
        self.go.acquire().await.unwrap().forget();
        outcome
    }
    async fn document_hashes(&self, c: &str, ids: Option<&[String]>) -> Result<HashMap<String, String>, StoreError> {
        self.inner.document_hashes(c, ids).await
    }
    async fn load_chunks(&self, c: &str, with_embeddings: bool) -> Result<Vec<StoredChunk>, StoreError> {
        self.loads.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(50)).await;
        self.inner.load_chunks(c, with_embeddings).await
    }
    async fn load_documents(&self, c: &str, ids: &[String]) -> Result<Vec<StoredChunk>, StoreError> {
        if ids.len() > 500 {
            return Err(StoreError::Database("no answer in time".into())); // as for 1 GB of vectors
        }
        self.inner.load_documents(c, ids).await
    }
    async fn save_snapshot(&self, id: i64, v: u64, n: usize, l: usize, data: &[u8]) -> Result<(), StoreError> {
        self.inner.save_snapshot(id, v, n, l, data).await
    }
    async fn load_snapshot(&self, c: &str) -> Result<Option<crate::store::SnapshotRow>, StoreError> {
        self.inner.load_snapshot(c).await
    }
    async fn exact_search(
        &self,
        c: &str,
        v: &[f32],
        k: usize,
    ) -> Result<Option<Vec<crate::store::ExactHit>>, StoreError> {
        self.inner.exact_search(c, v, k).await
    }
}

fn slow_engine(inner: Arc<MemoryStore>) -> (Arc<Engine>, Arc<SlowStore>) {
    let store = Arc::new(SlowStore {
        inner,
        loads: AtomicU64::new(0),
        stored: tokio::sync::Notify::new(),
        go: tokio::sync::Semaphore::new(0),
    });
    let engine = Engine::new(
        store.clone(),
        Arc::new(HashingEmbedder::new(128)),
        Arc::new(ExtractiveAnswerer),
        Arc::new(MemoryEvents::default()),
        None,
        Metrics::new(),
        settings(),
    );
    (Arc::new(engine), store)
}

#[tokio::test]
async fn a_catch_up_during_a_write_keeps_both_changes() {
    let memory = Arc::new(MemoryStore::new());
    let [a] = replicas(&memory, ["a"]);
    create_vectors(&a.engine, "v", 2).await;
    let (b, slow) = slow_engine(memory);
    b.load().await.unwrap();
    a.engine.upsert_vectors("v", vec![record("x", &[1.0, 0.0])]).await.unwrap();
    let write = tokio::spawn({
        let b = b.clone();
        async move { b.upsert_vectors("v", vec![record("y", &[0.0, 1.0])]).await }
    });
    slow.stored.notified().await;
    let check = tokio::spawn({
        let b = b.clone();
        async move { b.reconcile().await }
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    slow.go.add_permits(1);
    write.await.unwrap().unwrap();
    check.await.unwrap().unwrap();
    assert_eq!(nearest(&b, "v", &[0.0, 1.0]).await.len(), 2, "both documents are searchable at once");
}

#[tokio::test]
async fn a_request_cut_off_after_its_commit_leaves_no_hole() {
    let memory = Arc::new(MemoryStore::new());
    let (e, slow) = slow_engine(memory);
    create_vectors(&e, "v", 2).await;
    let write = tokio::spawn({
        let e = e.clone();
        async move { e.upsert_vectors("v", vec![record("x", &[1.0, 0.0])]).await }
    });
    slow.stored.notified().await;
    write.abort();
    assert!(write.await.unwrap_err().is_cancelled());
    slow.go.add_permits(10);
    // The client sends it again: stored already, and now in the index too.
    let r = e.upsert_vectors("v", vec![record("x", &[1.0, 0.0])]).await.unwrap();
    assert_eq!((r.version, r.unchanged), (1, vec!["x".to_string()]));
    assert_eq!(nearest(&e, "v", &[1.0, 0.0]).await.len(), 1);
}

#[tokio::test]
async fn replacing_the_only_document_keeps_it_searchable() {
    let f = fixture();
    f.engine.create_collection(CreateCollection { name: "kb".into(), ..Default::default() }).await.unwrap();
    for i in 0..3 {
        f.engine.upsert_documents("kb", vec![doc("d", &format!("Backups run {i} times a day."))]).await.unwrap();
        let hits = f.engine.search("kb", text_query("backups a day", 5)).await.unwrap().hits;
        assert_eq!(hits.len(), 1, "after write {i}");
        assert!(hits[0].text.as_deref().unwrap().contains(&format!("run {i} times")));
    }
}

#[tokio::test]
async fn data_the_database_or_the_metric_cannot_hold_is_refused() {
    let f = fixture();
    with_docs(&f).await;
    let nul = "a\0b";
    let bad = [
        TextDocument { text: nul.into(), ..doc("d", "") },
        TextDocument { title: Some(nul.into()), ..doc("d", "Text.") },
        TextDocument { metadata: json!({"k": [{"x": nul}]}).as_object().cloned().unwrap(), ..doc("d", "Text.") },
        TextDocument { metadata: json!({nul: 1}).as_object().cloned().unwrap(), ..doc("d", "Text.") },
    ];
    for d in bad {
        let e = f.engine.upsert_documents("kb", vec![d]).await.unwrap_err();
        assert!(matches!(&e, EngineError::Invalid(m) if m.contains("NUL")), "{e}");
    }
    create_vectors(&f.engine, "v", 2).await;
    let e = f.engine.upsert_vectors("v", vec![record("x", &[1e30, 0.0])]).await.unwrap_err();
    assert!(matches!(e, EngineError::Index(IndexError::TooLarge)), "{e}");
    let q = SearchQuery { vector: Some(vec![1e30, 0.0]), ..Default::default() };
    assert!(matches!(f.engine.search("v", q).await, Err(EngineError::Index(IndexError::TooLarge))));
}

#[tokio::test]
async fn a_given_dimension_makes_a_vector_collection() {
    let f = fixture();
    create_vectors(&f.engine, "v", 128).await; // the embedder's dimension
    assert_eq!(f.engine.collection("v").unwrap().info().embedder, None);
    assert!(f.engine.upsert_documents("v", vec![doc("d", "Some text.")]).await.is_err());
}

struct SilentBroker;

#[async_trait]
impl EventSink for SilentBroker {
    async fn publish(&self, _: &CollectionChanged) -> Result<(), String> {
        std::future::pending().await
    }
    fn kind(&self) -> &'static str {
        "silent"
    }
}

#[tokio::test(start_paused = true)]
async fn a_broker_that_does_not_answer_holds_a_write_up_only_shortly() {
    let engine = Engine::new(
        Arc::new(MemoryStore::new()),
        Arc::new(HashingEmbedder::new(16)),
        Arc::new(ExtractiveAnswerer),
        Arc::new(SilentBroker),
        None,
        Metrics::new(),
        settings(),
    );
    let started = tokio::time::Instant::now();
    create_vectors(&engine, "v", 2).await;
    engine.upsert_vectors("v", vec![record("x", &[1.0, 0.0])]).await.unwrap();
    assert!(started.elapsed() < Duration::from_secs(5), "{:?}", started.elapsed());
    assert_eq!(engine.metrics().events_published.with_label_values(&["error"]).get(), 2);
}

#[tokio::test]
async fn a_late_event_of_a_deleted_collection_hides_no_write() {
    let store = Arc::new(MemoryStore::new());
    let [a, b] = replicas(&store, ["a", "b"]);
    create_vectors(&b.engine, "v", 2).await;
    b.engine.upsert_vectors("v", vec![record("old", &[1.0, 0.0])]).await.unwrap();
    let late = last_event(&b); // version 1 of the first collection
    a.engine.load().await.unwrap();
    a.engine.delete_collection("v").await.unwrap();
    create_vectors(&a.engine, "v", 2).await;
    assert_eq!(a.engine.apply_remote_change(&late).await.unwrap(), "skipped");
    assert_eq!(a.engine.collection("v").unwrap().version(), 0);
    b.engine.reconcile().await.unwrap();
    b.engine.upsert_vectors("v", vec![record("theirs", &[0.0, 1.0])]).await.unwrap();
    a.engine.reconcile().await.unwrap();
    assert_eq!(nearest(&a.engine, "v", &[0.0, 1.0]).await.len(), 1);
}

#[tokio::test]
async fn a_write_that_gets_the_version_the_replica_thinks_it_has_is_searchable() {
    let f = fixture();
    create_vectors(&f.engine, "v", 2).await;
    // As after a failover to a standby that lacked the last write.
    f.engine.collection("v").unwrap().version.store(1, Ordering::SeqCst);
    assert_eq!(f.engine.upsert_vectors("v", vec![record("x", &[1.0, 0.0])]).await.unwrap().version, 1);
    assert_eq!(nearest(&f.engine, "v", &[1.0, 0.0]).await.len(), 1);
}

#[tokio::test]
async fn a_long_catch_up_goes_in_steps() {
    let memory = Arc::new(MemoryStore::new());
    let [a] = replicas(&memory, ["a"]);
    create_vectors(&a.engine, "v", 2).await;
    let many = |n: usize, shift: f32| (0..n).map(|i| record(&format!("p{i}"), &[i as f32, shift])).collect::<Vec<_>>();
    a.engine.upsert_vectors("v", many(4000, 0.0)).await.unwrap();
    let (b, _) = slow_engine(memory);
    b.load().await.unwrap();
    a.engine.upsert_vectors("v", many(900, 1.0)).await.unwrap();
    a.engine.delete_documents("v", vec!["p3000".into()]).await.unwrap();
    assert_eq!(b.reconcile().await.unwrap(), ["v"]);
    let info = b.collection("v").unwrap().info();
    assert_eq!((info.vectors, info.version), (3999, 3));
    assert_eq!(nearest(&b, "v", &[899.0, 1.0]).await[0], ("p899".to_string(), 0.0));
}

#[tokio::test]
async fn requests_for_an_unknown_collection_share_one_load() {
    let memory = Arc::new(MemoryStore::new());
    let [a] = replicas(&memory, ["a"]);
    let (b, slow) = slow_engine(memory);
    b.load().await.unwrap();
    create_vectors(&a.engine, "v", 2).await;
    a.engine.upsert_vectors("v", vec![record("x", &[1.0, 0.0])]).await.unwrap();
    let found = futures::future::join_all((0..8).map(|_| nearest(&b, "v", &[1.0, 0.0]))).await;
    assert!(found.iter().all(|hits| hits.len() == 1));
    assert_eq!(slow.loads.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn a_busy_collection_is_an_outage_not_a_bad_record() {
    let f = fixture();
    create_vectors(&f.engine, "v", 2).await;
    let c = f.engine.collection("v").unwrap();
    let rebuild = c.write_lock.lock().await;
    let e = f.engine.upsert_vectors("v", vec![record("x", &[1.0, 0.0])]).await.unwrap_err();
    assert!(matches!(e, EngineError::Busy(_)), "{e}");
    assert!(e.is_retryable());
    assert_eq!(f.engine.cause_of(&e).await, FailureCause::Outage);
    drop(rebuild);
    f.engine.upsert_vectors("v", vec![record("x", &[1.0, 0.0])]).await.unwrap();
}

#[tokio::test]
async fn a_compaction_outlives_the_request_that_started_it() {
    let f = fixture();
    create_vectors(&f.engine, "v", 64).await;
    let recs = (0..1500).map(|i| record(&format!("p{i}"), &[(i as f32).sin(); 64])).collect();
    f.engine.upsert_vectors("v", recs).await.unwrap();
    let ids = (0..400).map(|i| format!("p{i}")).collect();
    let c = f.engine.collection("v").unwrap();
    // The client goes away while the graph is being rebuilt.
    let cut = tokio::time::timeout(Duration::from_millis(20), f.engine.delete_documents("v", ids)).await;
    assert!(cut.is_err(), "the rebuild takes longer than that");
    assert!(c.write_lock.try_lock().is_err(), "writes still wait for it");
    let _w = c.write_lock.lock().await;
    assert_eq!((c.info().vectors, c.info().tombstones), (1100, 0));
}

// Author: Animesh Kumar Dubey

//! Engine tests against the memory store, the hashing embedder and the extractive
//! answerer.

use super::*;
use crate::embed::HashingEmbedder;
use crate::events::MemoryEvents;
use crate::llm::ExtractiveAnswerer;
use crate::store::MemoryStore;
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

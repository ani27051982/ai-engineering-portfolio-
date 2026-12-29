// Author: Animesh Kumar Dubey

//! Postgres (pgvector) integration tests. Run with `cargo test --features integration`.
#![cfg(feature = "integration")]

mod common;

use std::sync::Arc;

use common::{TestDb, engine};
use serde_json::json;
use vse::corpus;
use vse::engine::{CreateCollection, SearchQuery, VectorRecord};
use vse::events::NoopEvents;
use vse::index::{HnswParams, Metadata, Metric};
use vse::store::postgres::PgOptions;
use vse::store::{ChunkWrite, CollectionSpec, DocumentWrite, PgStore, Store, StoreError, WriteBatch};

fn spec(name: &str, dim: usize, metric: Metric) -> CollectionSpec {
    CollectionSpec { name: name.into(), dimension: dim, metric, params: HnswParams::default(), embedder: None }
}

fn vector_doc(id: &str, v: Vec<f32>) -> DocumentWrite {
    DocumentWrite {
        doc_id: id.into(),
        title: None,
        body: None,
        metadata: Metadata::new(),
        content_sha256: format!("sha-{id}"),
        chunks: vec![ChunkWrite { chunk_index: 0, heading: None, text: None, embedding: v }],
    }
}

#[tokio::test]
async fn migrations_are_idempotent() {
    let db = TestDb::new().await;
    assert!(db.store.migrate().await.unwrap().is_empty());
    let c = db.store.pool().get().await.unwrap();
    let n: i64 = c.query_one("SELECT count(*) FROM schema_migrations", &[]).await.unwrap().get(0);
    assert_eq!(n, 2);
    let ext: i64 = c.query_one("SELECT count(*) FROM pg_extension WHERE extname = 'vector'", &[]).await.unwrap().get(0);
    assert_eq!(ext, 1);
    drop(c);
    db.drop().await;
}

#[tokio::test]
async fn migrate_creates_the_configured_schema() {
    use vse::store::PgStore;
    use vse::store::postgres::PgOptions;
    let schema = format!("vse_test_{}", common::unique());
    let opts = |schema: Option<String>| PgOptions { url: common::database_url(), schema, pool_max: 1, ca_file: None };
    let store = PgStore::connect(&opts(Some(schema.clone()))).unwrap();
    assert_eq!(store.migrate().await.unwrap().len(), 2);
    let admin = PgStore::connect(&opts(None)).unwrap();
    let client = admin.pool().get().await.unwrap();
    let tables: i64 =
        client.query_one("SELECT count(*) FROM pg_tables WHERE schemaname = $1", &[&schema]).await.unwrap().get(0);
    assert_eq!(tables, 5, "collections, documents, chunks, index_snapshots, schema_migrations");
    client.batch_execute(&format!("DROP SCHEMA {schema} CASCADE")).await.unwrap();
}

#[tokio::test]
async fn collections_and_writes() {
    let db = TestDb::new().await;
    let s = &db.store;
    let row = s.create_collection(&spec("v", 3, Metric::L2)).await.unwrap();
    assert_eq!(row.version, 0);
    assert!(matches!(s.create_collection(&spec("v", 3, Metric::L2)).await, Err(StoreError::AlreadyExists(_))));
    let batch = WriteBatch {
        upserts: vec![vector_doc("a", vec![1.0, 0.0, 0.0]), vector_doc("b", vec![0.0, 1.0, 0.0])],
        deletes: vec![],
    };
    assert_eq!(s.write("v", row.id, &batch).await.unwrap().version, 1);
    let chunks = s.load_chunks("v", true).await.unwrap();
    assert_eq!(chunks.len(), 2);
    assert_eq!(chunks.iter().find(|c| c.doc_id == "a").unwrap().embedding.as_deref(), Some(&[1.0, 0.0, 0.0][..]));
    assert!(s.load_chunks("v", false).await.unwrap().iter().all(|c| c.embedding.is_none()));
    let out =
        s.write("v", row.id, &WriteBatch { upserts: vec![], deletes: vec!["a".into(), "zz".into()] }).await.unwrap();
    assert_eq!((out.version, out.deleted), (2, vec!["a".to_string()]));
    // Deleting nothing keeps the version.
    assert_eq!(
        s.write("v", row.id, &WriteBatch { upserts: vec![], deletes: vec!["zz".into()] }).await.unwrap().version,
        2
    );
    assert_eq!(s.load_documents("v", &["b".into()]).await.unwrap().len(), 1);
    assert!(matches!(s.write("nope", row.id, &batch).await, Err(StoreError::NotFound(_))));
    // The hash decides, under the row lock: b is the same, c is new.
    let again = WriteBatch {
        upserts: vec![vector_doc("b", vec![0.0, 1.0, 0.0]), vector_doc("c", vec![1.0; 3])],
        deletes: vec![],
    };
    let out = s.write("v", row.id, &again).await.unwrap();
    assert_eq!((out.version, out.unchanged), (3, vec!["b".to_string()]));
    let out = s.write("v", row.id, &again).await.unwrap();
    assert_eq!((out.version, out.unchanged.len()), (3, 2));
    let all = s.document_hashes("v", None).await.unwrap();
    assert_eq!((all.len(), all["c"].as_str()), (2, "sha-c"));
    assert_eq!(s.document_hashes("v", Some(&["b".into(), "zz".into()])).await.unwrap().len(), 1);
    assert!(s.delete_collection("v").await.unwrap());
    assert!(!s.delete_collection("v").await.unwrap());
    let c = s.pool().get().await.unwrap();
    let n: i64 = c.query_one("SELECT count(*) FROM chunks", &[]).await.unwrap().get(0);
    assert_eq!(n, 0, "chunks cascade with the collection");
    drop(c);
    // The same name again is another collection, which old writes and snapshots must not reach.
    let new = s.create_collection(&spec("v", 2, Metric::L2)).await.unwrap();
    assert_ne!(new.id, row.id);
    assert!(matches!(s.write("v", row.id, &again).await, Err(StoreError::Replaced(_))));
    s.save_snapshot(row.id, 0, 1, 1, b"old").await.unwrap();
    assert!(s.load_snapshot("v").await.unwrap().is_none());
    db.drop().await;
}

#[tokio::test]
async fn data_postgres_refuses_and_a_server_that_is_away_are_told_apart() {
    let db = TestDb::new().await;
    let row = db.store.create_collection(&spec("v", 1, Metric::L2)).await.unwrap();
    let nul = DocumentWrite { title: Some("a\0b".into()), ..vector_doc("a", vec![1.0]) };
    let e = db.store.write("v", row.id, &WriteBatch { upserts: vec![nul], deletes: vec![] }).await.unwrap_err();
    assert!(matches!(e, StoreError::Rejected(_)) && !e.is_transient(), "{e}");
    let away = PgStore::connect(&PgOptions {
        url: "postgresql://u:p@127.0.0.1:1/db".into(),
        schema: None,
        pool_max: 1,
        ca_file: None,
    })
    .unwrap();
    let e = away.list_collections().await.unwrap_err();
    assert!(matches!(e, StoreError::Unavailable(_)), "{e}");
    db.drop().await;
}

#[tokio::test]
async fn concurrent_writes_get_distinct_versions() {
    let db = TestDb::new().await;
    let id = db.store.create_collection(&spec("c", 2, Metric::Cosine)).await.unwrap().id;
    let mut handles = Vec::new();
    for i in 0..10 {
        let s = db.store.clone();
        handles.push(tokio::spawn(async move {
            s.write(
                "c",
                id,
                &WriteBatch { upserts: vec![vector_doc(&format!("d{i}"), vec![1.0, i as f32])], deletes: vec![] },
            )
            .await
            .unwrap()
            .version
        }));
    }
    let mut versions = Vec::new();
    for h in handles {
        versions.push(h.await.unwrap());
    }
    versions.sort();
    assert_eq!(versions, (1..=10).collect::<Vec<u64>>());
    db.drop().await;
}

#[tokio::test]
async fn snapshots_keep_the_newest_version() {
    let db = TestDb::new().await;
    let id = db.store.create_collection(&spec("s", 2, Metric::Cosine)).await.unwrap().id;
    db.store.save_snapshot(id, 3, 10, 9, b"three").await.unwrap();
    db.store.save_snapshot(id, 2, 10, 9, b"two").await.unwrap();
    let snap = db.store.load_snapshot("s").await.unwrap().unwrap();
    assert_eq!((snap.version, snap.data.as_slice()), (3, &b"three"[..]));
    db.store.save_snapshot(id, 4, 10, 9, b"four").await.unwrap();
    assert_eq!(db.store.load_snapshot("s").await.unwrap().unwrap().version, 4);
    assert!(db.store.load_snapshot("missing").await.unwrap().is_none());
    db.drop().await;
}

#[tokio::test]
async fn pgvector_exact_search_matches_the_in_memory_exact_search() {
    let db = TestDb::new().await;
    for metric in [Metric::Cosine, Metric::Dot, Metric::L2] {
        let e = engine(db.store.clone(), Arc::new(NoopEvents), None, "a");
        let name = format!("m-{metric}");
        e.create_collection(CreateCollection {
            name: name.clone(),
            dimension: Some(8),
            metric: Some(metric),
            ..Default::default()
        })
        .await
        .unwrap();
        let mut rng = vse::index::rng::SplitMix64::new(3);
        let recs: Vec<VectorRecord> = (0..300)
            .map(|i| VectorRecord {
                id: format!("p{i}"),
                vector: (0..8).map(|_| rng.gaussian() as f32).collect(),
                metadata: Metadata::new(),
                text: None,
                title: None,
            })
            .collect();
        e.upsert_vectors(&name, recs).await.unwrap();
        for _ in 0..5 {
            let q: Vec<f32> = (0..8).map(|_| rng.gaussian() as f32).collect();
            let pg: Vec<String> =
                e.store_exact_search(&name, &q, 10).await.unwrap().unwrap().into_iter().map(|h| h.doc_id).collect();
            let mem: Vec<String> = e.exact_search(&name, &q, 10).unwrap().into_iter().map(|h| h.0).collect();
            assert_eq!(pg, mem, "{metric}");
        }
    }
    db.drop().await;
}

#[tokio::test]
async fn engine_rebuilds_then_loads_snapshots_from_postgres() {
    let db = TestDb::new().await;
    let a = engine(db.store.clone(), Arc::new(NoopEvents), None, "a");
    a.create_collection(CreateCollection { name: "kb".into(), ..Default::default() }).await.unwrap();
    a.upsert_documents("kb", corpus::documents()).await.unwrap();
    let q = SearchQuery { text: Some("how often are API keys rotated".into()), k: Some(5), ..Default::default() };
    let expected: Vec<String> = a.search("kb", q.clone()).await.unwrap().hits.into_iter().map(|h| h.id).collect();
    assert_eq!(expected[0], "api-keys");

    let b = engine(db.reopen(), Arc::new(NoopEvents), None, "b");
    let report = b.load().await.unwrap();
    assert_eq!(report.rebuilt, vec!["kb".to_string()]);
    let c = engine(db.reopen(), Arc::new(NoopEvents), None, "c");
    let report = c.load().await.unwrap();
    assert_eq!(report.from_snapshot, vec!["kb".to_string()]);
    let got: Vec<String> = c.search("kb", q).await.unwrap().hits.into_iter().map(|h| h.id).collect();
    assert_eq!(got, expected);
    let n: i64 =
        db.store.pool().get().await.unwrap().query_one("SELECT count(*) FROM chunks", &[]).await.unwrap().get(0);
    assert_eq!(n as usize, c.collection("kb").unwrap().info().vectors);
    db.drop().await;
}

#[tokio::test]
async fn two_replicas_writing_one_collection_lose_nothing() {
    let db = TestDb::new().await;
    let a = engine(db.store.clone(), Arc::new(NoopEvents), None, "a");
    a.create_collection(CreateCollection { name: "v".into(), dimension: Some(2), ..Default::default() }).await.unwrap();
    let b = engine(db.reopen(), Arc::new(NoopEvents), None, "b");
    b.load().await.unwrap();
    // No change events at all: each replica finds the other's writes when it writes itself.
    let mut tasks = Vec::new();
    for (e, name) in [(a.clone(), "a"), (b.clone(), "b")] {
        tasks.push(tokio::spawn(async move {
            for i in 0..15 {
                let r = VectorRecord {
                    id: format!("{name}{i}"),
                    vector: vec![1.0, i as f32],
                    metadata: Metadata::new(),
                    text: None,
                    title: None,
                };
                e.upsert_vectors("v", vec![r]).await.unwrap();
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    for e in [&a, &b] {
        e.reconcile().await.unwrap();
        let info = e.collection("v").unwrap().info();
        assert_eq!((info.vectors, info.version), (30, 30));
    }
    db.drop().await;
}

#[tokio::test]
async fn a_snapshot_of_the_previous_version_is_rebuilt() {
    let db = TestDb::new().await;
    let a = engine(db.store.clone(), Arc::new(NoopEvents), None, "a");
    a.create_collection(CreateCollection { name: "kb".into(), ..Default::default() }).await.unwrap();
    a.upsert_documents("kb", corpus::documents().into_iter().take(3).collect()).await.unwrap();
    a.snapshot("kb").await.unwrap();
    // Format 1 had no digest of the content and could hold a graph with holes.
    let id = db.store.get_collection("kb").await.unwrap().unwrap().id;
    let mut v1 = db.store.load_snapshot("kb").await.unwrap().unwrap().data;
    v1.truncate(v1.len() - 4);
    v1.drain(12..44);
    v1[8] = 1;
    v1.extend(crc32fast::hash(&v1).to_le_bytes());
    db.store.save_snapshot(id, 1, 1, 1, &v1).await.unwrap();
    let load = async |name| engine(db.reopen(), Arc::new(NoopEvents), None, name).load().await.unwrap();
    assert_eq!(load("b").await.rebuilt, ["kb"]);
    assert_eq!(load("c").await.from_snapshot, ["kb"]);
    db.drop().await;
}

#[tokio::test]
async fn reconcile_syncs_replicas_through_postgres() {
    let db = TestDb::new().await;
    let a = engine(db.store.clone(), Arc::new(NoopEvents), None, "a");
    let b = engine(db.reopen(), Arc::new(NoopEvents), None, "b");
    b.load().await.unwrap();
    a.create_collection(CreateCollection { name: "kb".into(), ..Default::default() }).await.unwrap();
    a.upsert_documents("kb", corpus::documents().into_iter().take(5).collect()).await.unwrap();
    assert_eq!(b.reconcile().await.unwrap(), vec!["kb".to_string()]);
    assert_eq!(b.collection("kb").unwrap().info().documents, 5);
    assert!(b.reconcile().await.unwrap().is_empty());
    db.drop().await;
}

#[tokio::test]
async fn eval_compares_hnsw_exact_and_pgvector() {
    let db = TestDb::new().await;
    let e = engine(db.store.clone(), Arc::new(NoopEvents), None, "a");
    vse::app::seed(&e, "kb").await.unwrap();
    let report = vse::eval::run(&e, "kb", &corpus::questions(), 5).await.unwrap();
    let methods: Vec<&str> = report.retrieval.iter().map(|m| m.method.as_str()).collect();
    assert_eq!(methods.len(), 3, "{methods:?}");
    let exact = &report.retrieval[1];
    let pg = &report.retrieval[2];
    assert!((exact.recall_at_k - pg.recall_at_k).abs() < 1e-9);
    assert!(report.retrieval[0].recall_at_k >= exact.recall_at_k - 0.05);
    let _ = json!(report);
    db.drop().await;
}

// Author: Animesh Kumar Dubey

//! Events: the messages exchanged over Kafka, their JSON Schemas, and the sinks the
//! engine publishes `collection.changed` through.

use async_trait::async_trait;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::sync::OnceLock;

use crate::index::Metadata;

pub mod ingest;
pub mod kafka;

/// Kind of change to a collection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChangeKind {
    /// Collection created.
    Created,
    /// Collection deleted.
    Deleted,
    /// Documents inserted or replaced.
    DocumentsUpserted,
    /// Documents deleted.
    DocumentsDeleted,
    /// Index compacted (no data change; informational).
    Compacted,
}

/// `collection.changed` v1. See `schemas/collection.changed.v1.json`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CollectionChanged {
    /// Unique id of the event.
    pub event_id: String,
    /// Collection name (also the record key).
    pub collection: String,
    /// What changed.
    pub change: ChangeKind,
    /// Documents affected, for document changes.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub doc_ids: Vec<String>,
    /// Collection version after the change.
    pub version: u64,
    /// Instance id of the writer, so it can skip its own events.
    pub origin: String,
    /// RFC 3339 time of the change.
    pub occurred_at: String,
}

/// `vectors.upsert` v1. See `schemas/vectors.upsert.v1.json`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VectorUpsertMessage {
    /// Producer's id for the event (optional).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_id: Option<String>,
    /// `upsert` or `delete`.
    pub op: IngestOp,
    /// Target collection.
    pub collection: String,
    /// Document id.
    pub id: String,
    /// Title for text documents.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Text to chunk and embed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    /// Pre-computed vector.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vector: Option<Vec<f32>>,
    /// Metadata for filters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Metadata>,
    /// Producer's timestamp.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub produced_at: Option<String>,
}

/// Operation of an ingestion message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IngestOp {
    /// Insert or replace.
    Upsert,
    /// Delete.
    Delete,
}

/// JSON Schema of `vectors.upsert` v1, compiled into the binary.
pub const VECTORS_UPSERT_SCHEMA: &str = include_str!("../../schemas/vectors.upsert.v1.json");
/// JSON Schema of `collection.changed` v1, compiled into the binary.
pub const COLLECTION_CHANGED_SCHEMA: &str = include_str!("../../schemas/collection.changed.v1.json");

fn compile(schema: &str) -> jsonschema::Validator {
    let value: serde_json::Value = serde_json::from_str(schema).expect("schema files are valid JSON (tested)");
    jsonschema::validator_for(&value).expect("schema files are valid JSON Schema (tested)")
}

/// Validates a value against `vectors.upsert` v1; returns the first errors as text.
pub fn validate_upsert(value: &serde_json::Value) -> Result<(), String> {
    static V: OnceLock<jsonschema::Validator> = OnceLock::new();
    validate(V.get_or_init(|| compile(VECTORS_UPSERT_SCHEMA)), value)
}

/// Validates a value against `collection.changed` v1.
pub fn validate_changed(value: &serde_json::Value) -> Result<(), String> {
    static V: OnceLock<jsonschema::Validator> = OnceLock::new();
    validate(V.get_or_init(|| compile(COLLECTION_CHANGED_SCHEMA)), value)
}

fn validate(v: &jsonschema::Validator, value: &serde_json::Value) -> Result<(), String> {
    let errors: Vec<String> = v.iter_errors(value).take(3).map(|e| format!("{} at {}", e, e.instance_path)).collect();
    if errors.is_empty() { Ok(()) } else { Err(errors.join("; ")) }
}

/// Where the engine publishes `collection.changed`.
#[async_trait]
pub trait EventSink: Send + Sync {
    /// Publishes one event; returns an error text when it was not acknowledged.
    async fn publish(&self, event: &CollectionChanged) -> Result<(), String>;
    /// Short name for logs and `/readyz`.
    fn kind(&self) -> &'static str;
}

/// Discards events (no Kafka configured).
#[derive(Debug, Default)]
pub struct NoopEvents;

#[async_trait]
impl EventSink for NoopEvents {
    async fn publish(&self, _: &CollectionChanged) -> Result<(), String> {
        Ok(())
    }
    fn kind(&self) -> &'static str {
        "none"
    }
}

/// Records events in memory (tests and demos).
#[derive(Debug, Default)]
pub struct MemoryEvents {
    /// Every event published, in order.
    pub events: Mutex<Vec<CollectionChanged>>,
}

#[async_trait]
impl EventSink for MemoryEvents {
    async fn publish(&self, event: &CollectionChanged) -> Result<(), String> {
        validate_changed(&serde_json::to_value(event).map_err(|e| e.to_string())?)?;
        self.events.lock().push(event.clone());
        Ok(())
    }
    fn kind(&self) -> &'static str {
        "memory"
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn upsert_schema_accepts_text_or_vector_not_both() {
        assert!(validate_upsert(&json!({"op": "upsert", "collection": "docs", "id": "a", "text": "hello"})).is_ok());
        assert!(
            validate_upsert(&json!({"op": "upsert", "collection": "docs", "id": "a", "vector": [0.1, 0.2]})).is_ok()
        );
        assert!(validate_upsert(&json!({"op": "delete", "collection": "docs", "id": "a"})).is_ok());
        for bad in [
            json!({"op": "upsert", "collection": "docs", "id": "a"}),
            json!({"op": "upsert", "collection": "docs", "id": "a", "text": "x", "vector": [1.0]}),
            json!({"op": "delete", "collection": "docs", "id": "a", "text": "x"}),
            json!({"op": "merge", "collection": "docs", "id": "a", "text": "x"}),
            json!({"op": "upsert", "collection": "Docs", "id": "a", "text": "x"}),
            json!({"op": "upsert", "collection": "docs", "id": "a#1", "text": "x"}),
            json!({"op": "upsert", "collection": "docs", "id": "a", "vector": ["x"]}),
            json!({"op": "upsert", "collection": "docs", "id": "a", "text": "x", "metadata": [1]}),
        ] {
            assert!(validate_upsert(&bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn changed_event_round_trips_and_validates() {
        let ev = CollectionChanged {
            event_id: "e1".into(),
            collection: "docs".into(),
            change: ChangeKind::DocumentsUpserted,
            doc_ids: vec!["a".into()],
            version: 3,
            origin: "pod-1".into(),
            occurred_at: "2026-01-01T00:00:00Z".into(),
        };
        let v = serde_json::to_value(&ev).unwrap();
        assert_eq!(v["change"], "documents_upserted");
        validate_changed(&v).unwrap();
        assert_eq!(serde_json::from_value::<CollectionChanged>(v).unwrap(), ev);
        assert!(validate_changed(&json!({"collection": "docs"})).is_err());
    }

    #[tokio::test]
    async fn memory_sink_records_valid_events() {
        let sink = MemoryEvents::default();
        let ev = CollectionChanged {
            event_id: "e".into(),
            collection: "c".into(),
            change: ChangeKind::Created,
            doc_ids: vec![],
            version: 0,
            origin: "o".into(),
            occurred_at: "t".into(),
        };
        sink.publish(&ev).await.unwrap();
        assert_eq!(sink.events.lock().len(), 1);
        assert!(NoopEvents.publish(&ev).await.is_ok());
    }
}

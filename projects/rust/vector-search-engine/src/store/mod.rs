// Author: Animesh Kumar Dubey

//! Persistence. [`PgStore`] keeps collections, documents, chunks (with a pgvector
//! column) and index snapshots in Postgres; [`MemoryStore`] keeps the same data in
//! process for the in-memory mode and for tests. The engine talks to both through
//! the [`Store`] trait.

use std::collections::HashMap;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::Serialize;

use crate::index::{HnswParams, Metadata, Metric};

pub mod memory;
pub mod migrate;
pub mod postgres;

pub use memory::MemoryStore;
pub use postgres::PgStore;

/// Errors from a store.
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    /// A collection with that name exists.
    #[error("collection {0:?} already exists")]
    AlreadyExists(String),
    /// No collection with that name.
    #[error("collection {0:?} not found")]
    NotFound(String),
    /// The database cannot be used now: no connection, starting, failing over, read-only.
    #[error("database unavailable: {0}")]
    Unavailable(String),
    /// Any other database error that may pass (timeout, lock, serialization failure).
    #[error("database error: {0}")]
    Database(String),
    /// The database refuses this data and always will (constraint, bad or too large value).
    #[error("the database refused the data: {0}")]
    Rejected(String),
    /// The collection was deleted and created again since this process loaded it.
    #[error("collection {0:?} was created again meanwhile; send the request again")]
    Replaced(String),
    /// Migration problem.
    #[error("migration error: {0}")]
    Migration(String),
}

impl StoreError {
    /// Whether a retry might succeed (connection problems, serialization failures).
    pub fn is_transient(&self) -> bool {
        matches!(self, StoreError::Unavailable(_) | StoreError::Database(_) | StoreError::Replaced(_))
    }
}

/// What a new collection looks like.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct CollectionSpec {
    /// Unique name, `[a-z0-9][a-z0-9_-]{0,62}`.
    pub name: String,
    /// Vector dimension.
    pub dimension: usize,
    /// Distance metric.
    pub metric: Metric,
    /// Graph parameters.
    pub params: HnswParams,
    /// Embedder that produced the vectors of text documents, if text is accepted.
    pub embedder: Option<String>,
}

/// A stored collection.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct CollectionRow {
    /// Database id.
    pub id: i64,
    /// The specification it was created with.
    #[serde(flatten)]
    pub spec: CollectionSpec,
    /// Write counter, bumped by every write batch.
    pub version: u64,
    /// Creation time.
    pub created_at: DateTime<Utc>,
}

/// One chunk to store.
#[derive(Debug, Clone, PartialEq)]
pub struct ChunkWrite {
    /// Position in the document.
    pub chunk_index: u32,
    /// Section heading.
    pub heading: Option<String>,
    /// Chunk text (absent for bare vectors).
    pub text: Option<String>,
    /// The embedding, as given (not normalised).
    pub embedding: Vec<f32>,
}

/// A document (or a bare vector, which is a document with one chunk) to store,
/// replacing any previous version with the same id.
#[derive(Debug, Clone, PartialEq)]
pub struct DocumentWrite {
    /// Document id, unique in the collection.
    pub doc_id: String,
    /// Optional title.
    pub title: Option<String>,
    /// Full original text, for text documents.
    pub body: Option<String>,
    /// Metadata used by filters.
    pub metadata: Metadata,
    /// SHA-256 of the canonical content.
    pub content_sha256: String,
    /// The chunks; replace all previous chunks.
    pub chunks: Vec<ChunkWrite>,
}

/// A batch of writes applied in one transaction and one version bump.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct WriteBatch {
    /// Documents to insert or replace.
    pub upserts: Vec<DocumentWrite>,
    /// Document ids to delete.
    pub deletes: Vec<String>,
}

/// Result of a write batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriteOutcome {
    /// Collection version after the batch.
    pub version: u64,
    /// Ids from `deletes` that existed.
    pub deleted: Vec<String>,
    /// Ids from `upserts` whose stored content is the same already; they were not written.
    pub unchanged: Vec<String>,
}

/// A chunk read back from the store.
#[derive(Debug, Clone, PartialEq)]
pub struct StoredChunk {
    /// Document id.
    pub doc_id: String,
    /// Position in the document.
    pub chunk_index: u32,
    /// Document title.
    pub title: Option<String>,
    /// Section heading.
    pub heading: Option<String>,
    /// Chunk text.
    pub text: Option<String>,
    /// Document metadata.
    pub metadata: Metadata,
    /// Document content hash.
    pub content_sha256: String,
    /// The embedding, when it was asked for.
    pub embedding: Option<Vec<f32>>,
}

/// A stored index snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotRow {
    /// Collection version the snapshot reflects.
    pub version: u64,
    /// Serialised graph.
    pub data: Vec<u8>,
}

/// Exact nearest neighbour from the store (pgvector), for comparisons.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ExactHit {
    /// Document id.
    pub doc_id: String,
    /// Chunk position.
    pub chunk_index: u32,
    /// pgvector distance for the collection's metric.
    pub distance: f64,
}

/// The persistence interface the engine needs.
#[async_trait]
pub trait Store: Send + Sync {
    /// `postgres` or `memory`.
    fn kind(&self) -> &'static str;
    /// Checks the store answers.
    async fn ping(&self) -> Result<(), StoreError>;
    /// Creates a collection; fails with [`StoreError::AlreadyExists`].
    async fn create_collection(&self, spec: &CollectionSpec) -> Result<CollectionRow, StoreError>;
    /// Every collection, by name.
    async fn list_collections(&self) -> Result<Vec<CollectionRow>, StoreError>;
    /// One collection.
    async fn get_collection(&self, name: &str) -> Result<Option<CollectionRow>, StoreError>;
    /// Deletes a collection and everything in it; false when it did not exist.
    async fn delete_collection(&self, name: &str) -> Result<bool, StoreError>;
    /// Applies a batch in one transaction and bumps the version once. `id` is the
    /// collection the caller validated the batch against: when the name now belongs to
    /// another one the write fails with [`StoreError::Replaced`]. Upserts with the content
    /// hash that is stored already are skipped.
    async fn write(&self, collection: &str, id: i64, batch: &WriteBatch) -> Result<WriteOutcome, StoreError>;
    /// Content hash by document id, of the given documents or of all; unknown ids are left out.
    async fn document_hashes(
        &self,
        collection: &str,
        doc_ids: Option<&[String]>,
    ) -> Result<HashMap<String, String>, StoreError>;
    /// Every chunk of a collection, ordered by document and position.
    async fn load_chunks(&self, collection: &str, with_embeddings: bool) -> Result<Vec<StoredChunk>, StoreError>;
    /// The chunks of some documents (with embeddings).
    async fn load_documents(&self, collection: &str, doc_ids: &[String]) -> Result<Vec<StoredChunk>, StoreError>;
    /// Stores the latest snapshot of a collection's graph; does nothing when the
    /// collection with this `id` is gone.
    async fn save_snapshot(
        &self,
        id: i64,
        version: u64,
        node_count: usize,
        live_count: usize,
        data: &[u8],
    ) -> Result<(), StoreError>;
    /// The latest snapshot, if any.
    async fn load_snapshot(&self, collection: &str) -> Result<Option<SnapshotRow>, StoreError>;
    /// Exact k nearest chunks computed by the store, when it can (pgvector).
    async fn exact_search(
        &self,
        collection: &str,
        vector: &[f32],
        k: usize,
    ) -> Result<Option<Vec<ExactHit>>, StoreError>;
}

/// Checks a collection name against the rule the database enforces.
pub fn valid_collection_name(name: &str) -> bool {
    let b = name.as_bytes();
    !b.is_empty()
        && b.len() <= 63
        && (b[0].is_ascii_lowercase() || b[0].is_ascii_digit())
        && b.iter().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'_' || *c == b'-')
}

/// Checks a document id: 1 to 256 bytes of printable characters without `#`, which separates
/// the document id from the chunk position inside the index.
pub fn valid_doc_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 256 && !id.contains('#') && id.chars().all(|c| !c.is_control())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn collection_names() {
        for ok in ["docs", "a", "team-a_v2", "0x"] {
            assert!(valid_collection_name(ok), "{ok}");
        }
        for bad in ["", "Docs", "-a", "a b", "a.b", &"x".repeat(64)] {
            assert!(!valid_collection_name(bad), "{bad}");
        }
    }

    #[test]
    fn doc_ids() {
        assert!(valid_doc_id("runbooks/queues.md"));
        assert!(!valid_doc_id(""));
        assert!(!valid_doc_id("a#1"));
        assert!(!valid_doc_id("a\nb"));
        assert!(!valid_doc_id(&"x".repeat(257)));
    }
}

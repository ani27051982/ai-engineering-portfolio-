// Author: Animesh Kumar Dubey

//! In-process store: the same contract as Postgres, kept in a mutex. Used when
//! `DATABASE_URL` is not set and by the offline tests.

use std::collections::BTreeMap;

use async_trait::async_trait;
use chrono::Utc;
use parking_lot::Mutex;

use super::{
    CollectionRow, CollectionSpec, DocumentWrite, ExactHit, SnapshotRow, Store, StoreError, StoredChunk, WriteBatch,
    WriteOutcome,
};

#[derive(Debug, Default)]
struct MemCollection {
    row: Option<CollectionRow>,
    docs: BTreeMap<String, DocumentWrite>,
    snapshot: Option<SnapshotRow>,
}

/// In-memory implementation of [`Store`].
#[derive(Debug, Default)]
pub struct MemoryStore {
    inner: Mutex<(i64, BTreeMap<String, MemCollection>)>,
    /// When set, every write fails with a transient error (for retry tests).
    fail_writes: Mutex<u32>,
}

impl MemoryStore {
    /// Creates an empty store.
    pub fn new() -> Self {
        Self::default()
    }

    /// Makes the next `n` writes fail with a transient database error.
    pub fn fail_next_writes(&self, n: u32) {
        *self.fail_writes.lock() = n;
    }

    fn to_chunks(doc: &DocumentWrite, with_embeddings: bool) -> Vec<StoredChunk> {
        doc.chunks
            .iter()
            .map(|c| StoredChunk {
                doc_id: doc.doc_id.clone(),
                chunk_index: c.chunk_index,
                title: doc.title.clone(),
                heading: c.heading.clone(),
                text: c.text.clone(),
                metadata: doc.metadata.clone(),
                content_sha256: doc.content_sha256.clone(),
                embedding: with_embeddings.then(|| c.embedding.clone()),
            })
            .collect()
    }
}

#[async_trait]
impl Store for MemoryStore {
    fn kind(&self) -> &'static str {
        "memory"
    }

    async fn ping(&self) -> Result<(), StoreError> {
        Ok(())
    }

    async fn create_collection(&self, spec: &CollectionSpec) -> Result<CollectionRow, StoreError> {
        let mut g = self.inner.lock();
        if g.1.contains_key(&spec.name) {
            return Err(StoreError::AlreadyExists(spec.name.clone()));
        }
        g.0 += 1;
        let row = CollectionRow { id: g.0, spec: spec.clone(), version: 0, created_at: Utc::now() };
        g.1.insert(spec.name.clone(), MemCollection { row: Some(row.clone()), ..Default::default() });
        Ok(row)
    }

    async fn list_collections(&self) -> Result<Vec<CollectionRow>, StoreError> {
        Ok(self.inner.lock().1.values().filter_map(|c| c.row.clone()).collect())
    }

    async fn get_collection(&self, name: &str) -> Result<Option<CollectionRow>, StoreError> {
        Ok(self.inner.lock().1.get(name).and_then(|c| c.row.clone()))
    }

    async fn delete_collection(&self, name: &str) -> Result<bool, StoreError> {
        Ok(self.inner.lock().1.remove(name).is_some())
    }

    async fn write(&self, collection: &str, batch: &WriteBatch) -> Result<WriteOutcome, StoreError> {
        {
            let mut f = self.fail_writes.lock();
            if *f > 0 {
                *f -= 1;
                return Err(StoreError::Database("injected failure".into()));
            }
        }
        let mut g = self.inner.lock();
        let c = g.1.get_mut(collection).ok_or_else(|| StoreError::NotFound(collection.to_string()))?;
        let mut deleted = Vec::new();
        for id in &batch.deletes {
            if c.docs.remove(id).is_some() {
                deleted.push(id.clone());
            }
        }
        for doc in &batch.upserts {
            c.docs.insert(doc.doc_id.clone(), doc.clone());
        }
        let row = c.row.as_mut().ok_or_else(|| StoreError::NotFound(collection.to_string()))?;
        if batch.upserts.is_empty() && deleted.is_empty() {
            return Ok(WriteOutcome { version: row.version, deleted });
        }
        row.version += 1;
        Ok(WriteOutcome { version: row.version, deleted })
    }

    async fn load_chunks(&self, collection: &str, with_embeddings: bool) -> Result<Vec<StoredChunk>, StoreError> {
        let g = self.inner.lock();
        let c = g.1.get(collection).ok_or_else(|| StoreError::NotFound(collection.to_string()))?;
        Ok(c.docs.values().flat_map(|d| Self::to_chunks(d, with_embeddings)).collect())
    }

    async fn load_documents(&self, collection: &str, doc_ids: &[String]) -> Result<Vec<StoredChunk>, StoreError> {
        let g = self.inner.lock();
        let c = g.1.get(collection).ok_or_else(|| StoreError::NotFound(collection.to_string()))?;
        Ok(doc_ids.iter().filter_map(|id| c.docs.get(id)).flat_map(|d| Self::to_chunks(d, true)).collect())
    }

    async fn save_snapshot(
        &self,
        collection: &str,
        version: u64,
        _: usize,
        _: usize,
        data: &[u8],
    ) -> Result<(), StoreError> {
        let mut g = self.inner.lock();
        let c = g.1.get_mut(collection).ok_or_else(|| StoreError::NotFound(collection.to_string()))?;
        c.snapshot = Some(SnapshotRow { version, data: data.to_vec() });
        Ok(())
    }

    async fn load_snapshot(&self, collection: &str) -> Result<Option<SnapshotRow>, StoreError> {
        Ok(self.inner.lock().1.get(collection).and_then(|c| c.snapshot.clone()))
    }

    async fn exact_search(&self, _: &str, _: &[f32], _: usize) -> Result<Option<Vec<ExactHit>>, StoreError> {
        Ok(None)
    }
}

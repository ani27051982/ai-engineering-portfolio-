// Author: Animesh Kumar Dubey

//! In-process store: the same contract as Postgres, kept in a mutex. Used when
//! `DATABASE_URL` is not set and by the offline tests.

use std::collections::{BTreeMap, HashMap};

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

type InjectedError = fn(String) -> StoreError;

/// In-memory implementation of [`Store`].
#[derive(Debug, Default)]
pub struct MemoryStore {
    inner: Mutex<(i64, BTreeMap<String, MemCollection>)>,
    /// Writes left to fail, and with which error (for retry tests).
    fail_writes: Mutex<(u32, Option<InjectedError>)>,
}

impl MemoryStore {
    /// Creates an empty store.
    pub fn new() -> Self {
        Self::default()
    }

    /// Makes the next `n` writes fail as if the database were down.
    pub fn fail_next_writes(&self, n: u32) {
        self.fail_next_writes_with(n, StoreError::Unavailable);
    }

    /// Makes the next `n` writes fail with this error.
    pub fn fail_next_writes_with(&self, n: u32, error: InjectedError) {
        *self.fail_writes.lock() = (n, Some(error));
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

    async fn write(&self, collection: &str, id: i64, batch: &WriteBatch) -> Result<WriteOutcome, StoreError> {
        {
            let mut f = self.fail_writes.lock();
            if let (1.., Some(error)) = *f {
                f.0 -= 1;
                return Err(error("injected failure".into()));
            }
        }
        let mut g = self.inner.lock();
        let c = g.1.get_mut(collection).ok_or_else(|| StoreError::NotFound(collection.to_string()))?;
        if c.row.as_ref().is_some_and(|r| r.id != id) {
            return Err(StoreError::Replaced(collection.to_string()));
        }
        let mut deleted = Vec::new();
        for id in &batch.deletes {
            if c.docs.remove(id).is_some() {
                deleted.push(id.clone());
            }
        }
        let mut unchanged = Vec::new();
        for doc in &batch.upserts {
            if c.docs.get(&doc.doc_id).is_some_and(|d| d.content_sha256 == doc.content_sha256) {
                unchanged.push(doc.doc_id.clone());
            } else {
                c.docs.insert(doc.doc_id.clone(), doc.clone());
            }
        }
        let row = c.row.as_mut().ok_or_else(|| StoreError::NotFound(collection.to_string()))?;
        if batch.upserts.len() > unchanged.len() || !deleted.is_empty() {
            row.version += 1;
        }
        Ok(WriteOutcome { version: row.version, deleted, unchanged })
    }

    async fn document_hashes(
        &self,
        collection: &str,
        doc_ids: Option<&[String]>,
    ) -> Result<HashMap<String, String>, StoreError> {
        let g = self.inner.lock();
        let Some(c) = g.1.get(collection) else { return Ok(HashMap::new()) };
        let hash = |d: &DocumentWrite| (d.doc_id.clone(), d.content_sha256.clone());
        Ok(match doc_ids {
            Some(ids) => ids.iter().filter_map(|id| c.docs.get(id)).map(hash).collect(),
            None => c.docs.values().map(hash).collect(),
        })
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

    async fn save_snapshot(&self, id: i64, version: u64, _: usize, _: usize, data: &[u8]) -> Result<(), StoreError> {
        let mut g = self.inner.lock();
        if let Some(c) = g.1.values_mut().find(|c| c.row.as_ref().is_some_and(|r| r.id == id)) {
            if c.snapshot.as_ref().is_none_or(|s| s.version <= version) {
                c.snapshot = Some(SnapshotRow { version, data: data.to_vec() });
            }
        }
        Ok(())
    }

    async fn load_snapshot(&self, collection: &str) -> Result<Option<SnapshotRow>, StoreError> {
        Ok(self.inner.lock().1.get(collection).and_then(|c| c.snapshot.clone()))
    }

    async fn exact_search(&self, _: &str, _: &[f32], _: usize) -> Result<Option<Vec<ExactHit>>, StoreError> {
        Ok(None)
    }
}

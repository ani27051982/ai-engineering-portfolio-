// Author: Animesh Kumar Dubey

//! The engine: collections of documents and chunks, each with an in-memory HNSW index
//! kept in step with the store (Postgres or memory), the Redis cache and the Kafka
//! events.
//!
//! Write path, per collection and in this order: validate, chunk and embed (no locks
//! held), take the collection's write mutex, write the batch to the store in one
//! transaction (which bumps the collection version), apply it to the index under the
//! index write lock, publish `collection.changed`, and compact the graph if tombstones
//! passed the threshold.
//!
//! A collection's local version only says `v` when its index holds every write up to `v`.
//! When the store answers a write with a version that is not the next one, other replicas
//! wrote in between; the index then takes over what differs from the store instead of
//! just its own batch. Searches only take the index read lock, so they run in
//! parallel with each other and wait only while a write is being applied.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::OwnedMutexGuard;
use tracing::{debug, error, info, warn};

use crate::cache::{RedisCache, request_hash};
use crate::embed::Embedder;
use crate::events::{ChangeKind, CollectionChanged, EventSink, IngestOp, VectorUpsertMessage};
use crate::index::snapshot::{ContentDigest, content_digest};
use crate::index::{Filter, Hnsw, HnswParams, IndexError, Metadata, Metric, SearchRequest, SearchStats, snapshot};
use crate::llm::{GenerationRequest, Generator, SourcePassage};
use crate::metrics::Metrics;
use crate::models::ModelError;
use crate::rag::{self, CheckedSentence, REFUSAL};
use crate::store::{
    ChunkWrite, CollectionRow, CollectionSpec, DocumentWrite, Store, StoreError, StoredChunk, WriteBatch,
    valid_collection_name, valid_doc_id,
};
use crate::text::{ChunkParams, chunk_text, markdown_title, tokenize};

/// Longest wait of a write for the broker's acknowledgement of its change event.
const PUBLISH_WAIT: Duration = Duration::from_secs(2);
/// With more changed documents than this (and a quarter of the collection) a replica that
/// is behind builds a new index beside the old one instead of changing it in place.
const MAX_CATCH_UP: usize = 1000;
/// Documents taken over from the store at a time: searches run in between, and what is done
/// stays done if the rest fails.
const CATCH_UP_BATCH: usize = 500;
/// Longest wait of a request for a collection's write lock, or for a collection that has to
/// be loaded first. A rebuild can take longer; the periodic reconcile then finishes it.
const BUSY_WAIT: Duration = Duration::from_secs(60);
/// Longest time a write that is stored spends on taking over other replicas' changes.
const WRITE_CATCH_UP_WAIT: Duration = Duration::from_secs(30);
/// Longest wait of a write for the compaction it set off, which goes on in the background.
const COMPACTION_WAIT: Duration = Duration::from_secs(2);

/// Errors from engine operations; the API maps them to status codes.
#[derive(Debug, thiserror::Error)]
pub enum EngineError {
    /// Unknown collection or document.
    #[error("{0}")]
    NotFound(String),
    /// Collection exists.
    #[error("{0}")]
    Conflict(String),
    /// Bad input.
    #[error("{0}")]
    Invalid(String),
    /// The collection is being loaded or rebuilt; the same request will work later.
    #[error("collection {0:?} is busy (index being loaded or rebuilt); try again later")]
    Busy(String),
    /// Store failure.
    #[error(transparent)]
    Store(#[from] StoreError),
    /// Embedding call failed.
    #[error("embedding failed: {0}")]
    Model(#[from] ModelError),
    /// Index rejected the input.
    #[error(transparent)]
    Index(#[from] IndexError),
}

impl EngineError {
    /// Whether retrying the same operation later might succeed.
    pub fn is_retryable(&self) -> bool {
        match self {
            EngineError::Busy(_) => true,
            EngineError::Store(e) => e.is_transient(),
            EngineError::Model(e) => e.is_retryable(),
            _ => false,
        }
    }

    /// Short machine readable kind, for logs and dead-letter headers.
    pub fn kind(&self) -> &'static str {
        match self {
            EngineError::NotFound(_) => "not_found",
            EngineError::Conflict(_) => "conflict",
            EngineError::Invalid(_) => "invalid",
            EngineError::Busy(_) => "busy",
            EngineError::Store(_) => "store",
            EngineError::Model(_) => "model",
            EngineError::Index(_) => "index",
        }
    }
}

impl From<StoreError> for Box<EngineError> {
    fn from(e: StoreError) -> Self {
        Box::new(EngineError::Store(e))
    }
}

/// What a failed write says about its cause (see [`Engine::cause_of`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureCause {
    /// A service that every write needs is away or misconfigured; the write is fine.
    Outage,
    /// The model provider refuses this write for now (rate limit, access) but answers a
    /// trial call: a limit that will pass, or a text too large for it.
    Unclear,
    /// The write itself.
    Write,
}

/// Engine tuning.
#[derive(Debug, Clone)]
pub struct EngineSettings {
    /// Chunking of text documents.
    pub chunk: ChunkParams,
    /// Passages retrieved for an answer.
    pub answer_k: usize,
    /// Support gate threshold (0 to 1).
    pub min_support: f64,
    /// Output token limit for generators.
    pub answer_max_tokens: u32,
    /// Compact when this share of graph nodes are tombstones ...
    pub max_tombstone_ratio: f64,
    /// ... and at least this many.
    pub min_tombstones: usize,
    /// TTL of cached search and ask responses.
    pub cache_ttl: Duration,
    /// Largest `k` accepted.
    pub max_k: usize,
    /// Default HNSW parameters of new collections.
    pub default_params: HnswParams,
    /// Id of this process in events (pod name in Kubernetes).
    pub instance_id: String,
}

impl Default for EngineSettings {
    fn default() -> Self {
        Self {
            chunk: ChunkParams::default(),
            answer_k: 5,
            min_support: 0.5,
            answer_max_tokens: 600,
            max_tombstone_ratio: 0.25,
            min_tombstones: 64,
            cache_ttl: Duration::from_secs(300),
            max_k: 100,
            default_params: HnswParams::default(),
            instance_id: "local".into(),
        }
    }
}

#[derive(Debug, Clone)]
struct ChunkInfo {
    doc_id: String,
    chunk_index: u32,
    title: Option<String>,
    heading: Option<String>,
    text: Option<String>,
}

#[derive(Debug, Clone)]
struct DocInfo {
    chunks: u32,
    sha: String,
}

/// Everything about a collection that the index read/write lock protects.
#[derive(Debug)]
struct CollectionState {
    index: Hnsw,
    chunks: HashMap<String, ChunkInfo>,
    docs: HashMap<String, DocInfo>,
    /// Number of text chunks that contain each term, for the support gate's idf.
    df: HashMap<String, u32>,
    text_chunks: u32,
}

fn chunk_key(doc_id: &str, chunk_index: u32) -> String {
    format!("{doc_id}#{chunk_index}")
}

impl CollectionState {
    fn new(index: Hnsw) -> Self {
        Self { index, chunks: HashMap::new(), docs: HashMap::new(), df: HashMap::new(), text_chunks: 0 }
    }

    fn remove_doc(&mut self, doc_id: &str) -> bool {
        let Some(doc) = self.docs.remove(doc_id) else { return false };
        for i in 0..doc.chunks {
            let key = chunk_key(doc_id, i);
            self.index.delete(&key);
            if let Some(info) = self.chunks.remove(&key) {
                if let Some(text) = &info.text {
                    self.text_chunks = self.text_chunks.saturating_sub(1);
                    for t in tokenize(text).into_iter().collect::<HashSet<_>>() {
                        if let Some(c) = self.df.get_mut(&t) {
                            *c = c.saturating_sub(1);
                            if *c == 0 {
                                self.df.remove(&t);
                            }
                        }
                    }
                }
            }
        }
        true
    }

    /// Adds chunks (all of one document, or several documents) that carry embeddings.
    /// When `in_index` is true the vectors are already in the graph (loaded snapshot).
    /// Writes are validated before they are stored; should a stored chunk still not fit the
    /// index it is logged and left out, so that one row cannot keep a service from starting.
    fn add_chunks(&mut self, chunks: &[StoredChunk], in_index: bool) {
        for ch in chunks {
            let key = chunk_key(&ch.doc_id, ch.chunk_index);
            if !in_index {
                let mut meta = ch.metadata.clone();
                meta.insert("doc_id".into(), Value::String(ch.doc_id.clone()));
                if let Err(e) = self.index.insert(&key, ch.embedding.as_deref().unwrap_or_default(), meta) {
                    error!(chunk = %key, error = %e, "a stored chunk does not fit the index; it is left out");
                    continue;
                }
            }
            if let Some(text) = &ch.text {
                self.text_chunks += 1;
                for t in tokenize(text).into_iter().collect::<HashSet<_>>() {
                    *self.df.entry(t).or_insert(0) += 1;
                }
            }
            let doc =
                self.docs.entry(ch.doc_id.clone()).or_insert(DocInfo { chunks: 0, sha: ch.content_sha256.clone() });
            doc.chunks = doc.chunks.max(ch.chunk_index + 1);
            doc.sha = ch.content_sha256.clone();
            self.chunks.insert(
                key,
                ChunkInfo {
                    doc_id: ch.doc_id.clone(),
                    chunk_index: ch.chunk_index,
                    title: ch.title.clone(),
                    heading: ch.heading.clone(),
                    text: ch.text.clone(),
                },
            );
        }
    }

    fn content_digest(&self) -> ContentDigest {
        content_digest(self.docs.iter().map(|(id, d)| (id.as_str(), d.sha.as_str(), d.chunks)))
    }
}

/// A loaded collection.
pub struct Collection {
    row: CollectionRow,
    state: RwLock<CollectionState>,
    version: AtomicU64,
    snapshot_version: AtomicU64,
    write_lock: Arc<tokio::sync::Mutex<()>>,
}

impl std::fmt::Debug for Collection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Collection").field("name", &self.row.spec.name).finish()
    }
}

impl Collection {
    fn new(row: CollectionRow, state: CollectionState, snapshot_version: u64) -> Arc<Self> {
        Arc::new(Self {
            version: AtomicU64::new(row.version),
            snapshot_version: AtomicU64::new(snapshot_version),
            row,
            state: RwLock::new(state),
            write_lock: Arc::default(),
        })
    }

    /// Tells a collection from an earlier one with the same name in cache keys. The memory
    /// store counts ids from 1 in every process, hence the creation time.
    fn generation(&self) -> String {
        format!("{}-{:x}", self.row.id, self.row.created_at.timestamp_micros())
    }

    /// The collection's specification.
    pub fn spec(&self) -> &CollectionSpec {
        &self.row.spec
    }

    /// Current version as applied to this process's index.
    pub fn version(&self) -> u64 {
        self.version.load(Ordering::SeqCst)
    }

    fn update_gauges(&self, metrics: &Metrics) {
        let st = self.state.read();
        let name = &self.row.spec.name;
        metrics.index_vectors.with_label_values(&[name]).set(st.index.len() as i64);
        metrics.index_tombstones.with_label_values(&[name]).set(st.index.deleted_count() as i64);
        metrics.collection_version.with_label_values(&[name]).set(self.version() as i64);
    }

    /// Size and shape of the index.
    pub fn info(&self) -> CollectionInfo {
        let st = self.state.read();
        CollectionInfo {
            name: self.row.spec.name.clone(),
            dimension: self.row.spec.dimension,
            metric: self.row.spec.metric,
            hnsw: self.row.spec.params,
            embedder: self.row.spec.embedder.clone(),
            version: self.version(),
            documents: st.docs.len(),
            vectors: st.index.len(),
            tombstones: st.index.deleted_count(),
            max_level: st.index.max_level(),
            memory_bytes: st.index.memory_bytes(),
            created_at: self.row.created_at.to_rfc3339(),
        }
    }
}

/// Public view of a collection.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CollectionInfo {
    /// Name.
    pub name: String,
    /// Vector dimension.
    pub dimension: usize,
    /// Metric.
    pub metric: Metric,
    /// HNSW parameters.
    pub hnsw: HnswParams,
    /// Embedder of text documents, if the collection accepts text.
    pub embedder: Option<String>,
    /// Write version.
    pub version: u64,
    /// Documents.
    pub documents: usize,
    /// Live vectors (chunks).
    pub vectors: usize,
    /// Tombstoned graph nodes awaiting compaction.
    pub tombstones: usize,
    /// Highest graph layer.
    pub max_level: usize,
    /// Approximate index memory.
    pub memory_bytes: usize,
    /// Creation time.
    pub created_at: String,
}

/// Request to create a collection.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CreateCollection {
    /// Name.
    pub name: String,
    /// Dimension; defaults to the embedder's, which makes the collection accept text.
    #[serde(default)]
    pub dimension: Option<usize>,
    /// Metric; default cosine.
    #[serde(default)]
    pub metric: Option<Metric>,
    /// HNSW `M`.
    #[serde(default)]
    pub m: Option<usize>,
    /// HNSW `ef_construction`.
    #[serde(default)]
    pub ef_construction: Option<usize>,
    /// Default `ef_search`.
    #[serde(default)]
    pub ef_search: Option<usize>,
}

/// A vector to upsert.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct VectorRecord {
    /// Id, unique in the collection.
    pub id: String,
    /// The vector.
    pub vector: Vec<f32>,
    /// Metadata for filters.
    #[serde(default)]
    pub metadata: Metadata,
    /// Optional text payload (makes the vector usable for answers).
    #[serde(default)]
    pub text: Option<String>,
    /// Optional title.
    #[serde(default)]
    pub title: Option<String>,
}

/// A text document to chunk, embed and upsert.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TextDocument {
    /// Id, unique in the collection.
    pub id: String,
    /// Markdown or plain text.
    pub text: String,
    /// Title; defaults to the first `# Heading`.
    #[serde(default)]
    pub title: Option<String>,
    /// Metadata for filters.
    #[serde(default)]
    pub metadata: Metadata,
}

/// Result of a write.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct WriteResponse {
    /// Collection.
    pub collection: String,
    /// Version after the write (unchanged when nothing changed).
    pub version: u64,
    /// Ids inserted or replaced.
    pub upserted: Vec<String>,
    /// Ids whose content was identical to the stored version (skipped).
    pub unchanged: Vec<String>,
    /// Ids deleted.
    pub deleted: Vec<String>,
    /// Chunks written.
    pub chunks: usize,
}

/// A search request.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SearchQuery {
    /// Query vector (or `text`).
    #[serde(default)]
    pub vector: Option<Vec<f32>>,
    /// Query text, embedded with the collection's embedder.
    #[serde(default)]
    pub text: Option<String>,
    /// Number of results (default 10).
    #[serde(default)]
    pub k: Option<usize>,
    /// Beam width override.
    #[serde(default)]
    pub ef: Option<usize>,
    /// Metadata filter.
    #[serde(default)]
    pub filter: Option<Filter>,
    /// Return chunk text (default true).
    #[serde(default)]
    pub include_text: Option<bool>,
}

/// One search hit.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SearchHit {
    /// Document id.
    pub id: String,
    /// Chunk position in the document.
    pub chunk: u32,
    /// Similarity (higher is better).
    pub score: f32,
    /// Distance (lower is better).
    pub distance: f32,
    /// Document title.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Section heading.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub heading: Option<String>,
    /// Chunk text.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    /// Metadata (with `doc_id`).
    pub metadata: Metadata,
}

/// Search results.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SearchResponse {
    /// Collection.
    pub collection: String,
    /// Version searched.
    pub version: u64,
    /// Hits, best first.
    pub hits: Vec<SearchHit>,
    /// How the index ran the search.
    pub stats: SearchStatsView,
    /// Served from the Redis cache.
    pub cached: bool,
}

/// Serializable copy of [`SearchStats`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SearchStatsView {
    /// `hnsw`, `brute_force` or `empty`.
    pub strategy: String,
    /// Beam width used.
    pub ef: usize,
    /// Distance evaluations.
    pub distance_computations: usize,
    /// Estimated filter selectivity.
    pub selectivity: f64,
    /// Time in the index, microseconds.
    pub index_micros: u64,
}

impl SearchStatsView {
    fn from(s: SearchStats, micros: u64) -> Self {
        Self {
            strategy: s.strategy.as_str().into(),
            ef: s.ef,
            distance_computations: s.distance_computations,
            selectivity: s.selectivity,
            index_micros: micros,
        }
    }
}

/// A question to answer from a collection.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AskRequest {
    /// The question.
    pub question: String,
    /// Passages to retrieve (default from settings).
    #[serde(default)]
    pub k: Option<usize>,
    /// Metadata filter on the passages.
    #[serde(default)]
    pub filter: Option<Filter>,
    /// Support gate override (0 to 1).
    #[serde(default)]
    pub min_support: Option<f64>,
    /// Beam width override.
    #[serde(default)]
    pub ef: Option<usize>,
}

/// A retrieved passage offered to the generator.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SourceRef {
    /// Citation number.
    pub n: usize,
    /// Document id.
    pub id: String,
    /// Chunk position.
    pub chunk: u32,
    /// Title.
    pub title: Option<String>,
    /// Heading.
    pub heading: Option<String>,
    /// Retrieval similarity.
    pub score: f32,
    /// Passage text.
    pub text: String,
}

/// A validated citation of the answer.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Citation {
    /// Citation number used in the answer.
    pub n: usize,
    /// Document id.
    pub id: String,
    /// Chunk position.
    pub chunk: u32,
    /// Title.
    pub title: Option<String>,
    /// Heading.
    pub heading: Option<String>,
    /// First 240 characters of the passage.
    pub snippet: String,
}

/// An answer (or refusal) with its evidence.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct AskResponse {
    /// The question.
    pub question: String,
    /// Answer with `[n]` markers, or the refusal sentence.
    pub answer: String,
    /// True when refused.
    pub refused: bool,
    /// Why it was refused.
    pub reason: Option<String>,
    /// Support score of the retrieved passages.
    pub support: f64,
    /// Threshold applied.
    pub min_support: f64,
    /// Generator name (`extractive-stand-in`, `openai:...`, `anthropic:...`).
    pub generator: String,
    /// Citations used by the answer, validated.
    pub citations: Vec<Citation>,
    /// Every passage retrieved.
    pub sources: Vec<SourceRef>,
    /// Per sentence citation checks.
    pub sentences: Vec<CheckedSentence>,
    /// Sentences dropped by the check.
    pub dropped_sentences: usize,
    /// Collection version answered from.
    pub version: u64,
    /// Served from the Redis cache.
    pub cached: bool,
}

/// Retrieval half of an answer, so the SSE endpoint can stream sources first.
#[derive(Debug, Clone)]
pub struct PreparedAnswer {
    /// The request after defaults.
    pub question: String,
    /// Retrieved passages.
    pub sources: Vec<SourceRef>,
    /// Support score.
    pub support: f64,
    /// Threshold.
    pub min_support: f64,
    /// Refusal reason decided before generation, if any.
    pub refusal: Option<String>,
    /// Version.
    pub version: u64,
    /// Which collection of this name the passages came from (see [`Engine::cache_answer`]).
    pub generation: String,
}

/// What [`Engine::load`] found.
#[derive(Debug, Clone, Default, Serialize)]
pub struct LoadReport {
    /// Collections loaded from a snapshot.
    pub from_snapshot: Vec<String>,
    /// Collections rebuilt from chunks.
    pub rebuilt: Vec<String>,
    /// Total live vectors.
    pub vectors: usize,
    /// Time taken.
    pub millis: u128,
}

/// The engine. Cheap to share behind an `Arc`.
pub struct Engine {
    store: Arc<dyn Store>,
    embedder: Arc<dyn Embedder>,
    generator: Arc<dyn Generator>,
    events: Arc<dyn EventSink>,
    cache: Option<RedisCache>,
    metrics: Metrics,
    settings: EngineSettings,
    collections: RwLock<HashMap<String, Arc<Collection>>>,
    /// One turn per collection that is being loaded, so that requests for it wait for one
    /// load instead of each starting its own.
    loading: parking_lot::Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
}

impl std::fmt::Debug for Engine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Engine").field("store", &self.store.kind()).field("embedder", &self.embedder.name()).finish()
    }
}

/// SHA-256 over a canonical JSON value.
fn content_hash(v: &Value) -> String {
    hex::encode(Sha256::digest(v.to_string().as_bytes()))
}

impl Engine {
    /// Creates an engine with no collections loaded; call [`Engine::load`] next.
    pub fn new(
        store: Arc<dyn Store>,
        embedder: Arc<dyn Embedder>,
        generator: Arc<dyn Generator>,
        events: Arc<dyn EventSink>,
        cache: Option<RedisCache>,
        metrics: Metrics,
        settings: EngineSettings,
    ) -> Self {
        Self {
            store,
            embedder,
            generator,
            events,
            cache,
            metrics,
            settings,
            collections: RwLock::default(),
            loading: parking_lot::Mutex::default(),
        }
    }

    /// The metrics registry.
    pub fn metrics(&self) -> &Metrics {
        &self.metrics
    }

    /// The settings.
    pub fn settings(&self) -> &EngineSettings {
        &self.settings
    }

    /// The store.
    pub fn store(&self) -> &Arc<dyn Store> {
        &self.store
    }

    /// The embedder.
    pub fn embedder(&self) -> &Arc<dyn Embedder> {
        &self.embedder
    }

    /// The generator.
    pub fn generator(&self) -> &Arc<dyn Generator> {
        &self.generator
    }

    /// The Redis cache, when configured.
    pub fn cache(&self) -> Option<&RedisCache> {
        self.cache.as_ref()
    }

    /// The event sink kind.
    pub fn events_kind(&self) -> &'static str {
        self.events.kind()
    }

    /// A loaded collection.
    pub fn collection(&self, name: &str) -> Result<Arc<Collection>, EngineError> {
        self.collections
            .read()
            .get(name)
            .cloned()
            .ok_or_else(|| EngineError::NotFound(format!("collection {name:?} not found")))
    }

    /// Every loaded collection, by name.
    pub fn list(&self) -> Vec<CollectionInfo> {
        let mut out: Vec<CollectionInfo> = self.collections.read().values().map(|c| c.info()).collect();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    fn update_gauges(&self, c: &Collection) {
        c.update_gauges(&self.metrics);
    }

    /// Loads every collection from the store: from its snapshot when the snapshot's
    /// version matches, otherwise by rebuilding the graph from the stored chunks (and
    /// saving a fresh snapshot).
    pub async fn load(&self) -> Result<LoadReport, EngineError> {
        let started = Instant::now();
        let mut report = LoadReport::default();
        let rows = self.store.list_collections().await?;
        let mut loaded = HashMap::new();
        for row in rows {
            let (c, from_snapshot) = self.load_collection(row).await?;
            report.vectors += c.state.read().index.len();
            let name = c.row.spec.name.clone();
            if from_snapshot {
                report.from_snapshot.push(name.clone());
            } else {
                report.rebuilt.push(name.clone());
            }
            self.update_gauges(&c);
            loaded.insert(name, c);
        }
        *self.collections.write() = loaded;
        report.millis = started.elapsed().as_millis();
        info!(collections = report.from_snapshot.len() + report.rebuilt.len(), vectors = report.vectors,
              from_snapshot = ?report.from_snapshot, rebuilt = ?report.rebuilt, millis = report.millis as u64,
              "index loaded");
        Ok(report)
    }

    async fn load_collection(&self, row: CollectionRow) -> Result<(Arc<Collection>, bool), EngineError> {
        let (state, from_snapshot) = self.load_state(&row).await?;
        let snapshot_version = if from_snapshot { row.version } else { 0 };
        let c = Collection::new(row, state, snapshot_version);
        if !from_snapshot {
            if let Err(e) = self.save_snapshot(&c).await {
                warn!(collection = %c.row.spec.name, error = %e, "could not save the snapshot after a rebuild");
            }
        }
        Ok((c, from_snapshot))
    }

    /// Reads a collection's documents and gets their graph from the snapshot, or builds it.
    /// The version in `row` was read first, so the state holds every write up to it.
    async fn load_state(&self, row: &CollectionRow) -> Result<(CollectionState, bool), EngineError> {
        let name = &row.spec.name;
        let snapshot = self.store.load_snapshot(name).await?;
        if let Some(snap) = snapshot.filter(|s| s.version == row.version) {
            match snapshot::from_bytes(&snap.data) {
                Ok(index) => {
                    let chunks = self.store.load_chunks(name, false).await?;
                    let expected: HashSet<String> =
                        chunks.iter().map(|c| chunk_key(&c.doc_id, c.chunk_index)).collect();
                    let same_ids = expected.len() == index.len() && index.live_ids().all(|id| expected.contains(id));
                    let same_spec = index.dim() == row.spec.dimension && index.metric() == row.spec.metric;
                    let mut state = CollectionState::new(index);
                    state.add_chunks(&chunks, true);
                    // The ids alone would let a graph with an old vector of a replaced document pass.
                    let same_content = snapshot::stored_digest(&snap.data) == Some(state.content_digest());
                    if same_ids && same_spec && same_content {
                        return Ok((state, true));
                    }
                    warn!(collection = %name, "snapshot does not match the stored chunks; rebuilding");
                }
                Err(e) => warn!(collection = %name, error = %e, "snapshot not usable; rebuilding"),
            }
        }
        let chunks = self.store.load_chunks(name, true).await?;
        let spec = row.spec.clone();
        // A blocking task goes on when the request that waits for it is cut off; this one
        // stops then, or builds would pile up.
        let caller = Arc::new(());
        let waiting = Arc::downgrade(&caller);
        let state = tokio::task::spawn_blocking(move || -> Result<CollectionState, EngineError> {
            let mut state = CollectionState::new(Hnsw::new(spec.dimension, spec.metric, spec.params)?);
            for part in chunks.chunks(256) {
                if waiting.strong_count() == 0 {
                    return Err(EngineError::Busy(spec.name));
                }
                state.add_chunks(part, false);
            }
            Ok(state)
        })
        .await
        .map_err(|e| EngineError::Invalid(format!("index build task failed: {e}")))??;
        drop(caller);
        Ok((state, false))
    }

    /// The loaded collection, or the one another replica (or the CLI) created and this
    /// process has not heard of yet.
    pub async fn open_collection(&self, name: &str) -> Result<Arc<Collection>, EngineError> {
        let loaded = self.collection(name);
        if loaded.is_ok() || !valid_collection_name(name) {
            return loaded;
        }
        tokio::time::timeout(BUSY_WAIT, self.sync_collection(name))
            .await
            .map_err(|_| EngineError::Busy(name.to_string()))??;
        self.collection(name)
    }

    /// Makes a collection visible unless the same or a newer one with its name is already.
    fn install(&self, c: &Arc<Collection>) {
        {
            let mut all = self.collections.write();
            if all.get(&c.row.spec.name).is_some_and(|old| old.row.id >= c.row.id) {
                return;
            }
            all.insert(c.row.spec.name.clone(), c.clone());
        }
        self.update_gauges(c);
    }

    /// Drops a collection from memory, but not a newer one with the same name.
    fn forget(&self, c: &Collection) {
        let name = c.row.spec.name.as_str();
        let mut all = self.collections.write();
        if all.get(name).is_some_and(|now| now.row.id == c.row.id) {
            all.remove(name);
            for g in [&self.metrics.index_vectors, &self.metrics.index_tombstones, &self.metrics.collection_version] {
                let _ = g.remove_label_values(&[name]);
            }
        }
    }

    /// Brings one collection to the store's state: loads it, drops it, replaces one that was
    /// deleted and created again, or catches up. Returns whether anything changed.
    async fn sync_collection(&self, name: &str) -> Result<bool, EngineError> {
        // Memory is read before the store: what the store then does not have is really gone.
        let local = self.collection(name).ok();
        match (self.store.get_collection(name).await?, local) {
            (None, None) => Ok(false),
            (None, Some(c)) => {
                self.forget(&c);
                Ok(true)
            }
            (Some(row), Some(c)) if c.row.id == row.id => {
                if c.version() == row.version {
                    return Ok(false);
                }
                let lock = c.write_lock.clone().lock_owned().await;
                let changed = self.catch_up(&c, false).await?;
                self.maybe_compact(&c, lock).await;
                Ok(changed)
            }
            (Some(_), _) => {
                let turn = self.loading.lock().entry(name.to_string()).or_default().clone();
                let _turn = turn.lock().await;
                // Whoever had the turn before may have loaded it.
                let Some(row) = self.store.get_collection(name).await? else { return Ok(false) };
                if self.collection(name).is_ok_and(|c| c.row.id == row.id) {
                    return Ok(true);
                }
                let loaded = self.load_collection(row).await;
                self.loading.lock().remove(name);
                let (c, _) = loaded?;
                self.install(&c);
                // Deleted while it was loading: nobody else would drop it again.
                if self.store.get_collection(name).await?.is_none_or(|now| now.id != c.row.id) {
                    self.forget(&c);
                }
                Ok(true)
            }
        }
    }

    /// Takes over what differs between the index and the store. The caller holds the
    /// collection's write lock. The collection object stays the same, so a write that waits
    /// for the lock applies to the index that searches use. Equal versions mean that there is
    /// nothing to do, unless `compare` is set. Returns whether anything changed.
    async fn catch_up(&self, c: &Arc<Collection>, compare: bool) -> Result<bool, EngineError> {
        let name = &c.row.spec.name;
        let Some(row) = self.store.get_collection(name).await?.filter(|r| r.id == c.row.id) else {
            self.forget(c);
            return Ok(true);
        };
        if row.version == c.version() && !compare {
            return Ok(false);
        }
        // Documents are compared by content hash, which finds every difference however the
        // versions came about and reads vectors only for documents that changed.
        let stored = self.store.document_hashes(name, None).await?;
        let (changed, gone) = {
            let st = c.state.read();
            let changed: Vec<String> = stored
                .iter()
                .filter(|(id, sha)| st.docs.get(*id).is_none_or(|d| d.sha != **sha))
                .map(|(id, _)| id.clone())
                .collect();
            let gone: Vec<String> = st.docs.keys().filter(|id| !stored.contains_key(*id)).cloned().collect();
            (changed, gone)
        };
        if changed.len() > MAX_CATCH_UP && changed.len() > stored.len() / 4 {
            let (state, _) = self.load_state(&row).await?;
            let mut st = c.state.write();
            *st = state;
            c.version.store(row.version, Ordering::SeqCst);
        } else {
            for part in changed.chunks(CATCH_UP_BATCH) {
                let chunks = self.store.load_documents(name, part).await?;
                self.apply(c, part.iter(), &chunks, c.version());
            }
            self.apply(c, gone.iter(), &[], row.version);
        }
        self.update_gauges(c);
        Ok(true)
    }

    /// Replaces documents in the index and sets the version the index then reflects.
    fn apply<'a>(&self, c: &Collection, remove: impl Iterator<Item = &'a String>, add: &[StoredChunk], version: u64) {
        let mut st = c.state.write();
        for id in remove {
            st.remove_doc(id);
        }
        st.add_chunks(add, false);
        c.version.store(version, Ordering::SeqCst);
    }

    /// Serialises a collection's graph and stores it with the version it reflects.
    async fn save_snapshot(&self, c: &Arc<Collection>) -> Result<usize, EngineError> {
        let c2 = Arc::clone(c);
        let (bytes, version, nodes, live) = tokio::task::spawn_blocking(move || {
            let st = c2.state.read();
            let bytes = snapshot::to_bytes(&st.index, &st.content_digest());
            (bytes, c2.version(), st.index.node_count(), st.index.len())
        })
        .await
        .map_err(|e| EngineError::Invalid(format!("snapshot task failed: {e}")))?;
        self.store.save_snapshot(c.row.id, version, nodes, live, &bytes).await?;
        c.snapshot_version.store(version, Ordering::SeqCst);
        Ok(bytes.len())
    }

    /// Saves a snapshot of one collection now; returns its size in bytes and version.
    pub async fn snapshot(&self, name: &str) -> Result<(usize, u64), EngineError> {
        let c = self.open_collection(name).await?;
        let _w = c.write_lock.lock().await;
        let size = self.save_snapshot(&c).await?;
        Ok((size, c.version()))
    }

    /// Saves snapshots of collections whose version moved since their last snapshot.
    pub async fn snapshot_changed(&self) -> Vec<String> {
        let all: Vec<Arc<Collection>> = self.collections.read().values().cloned().collect();
        let mut saved = Vec::new();
        for c in all {
            if c.version() != c.snapshot_version.load(Ordering::SeqCst) {
                let _w = c.write_lock.lock().await;
                match self.save_snapshot(&c).await {
                    Ok(_) => saved.push(c.row.spec.name.clone()),
                    Err(e) => warn!(collection = %c.row.spec.name, error = %e, "periodic snapshot failed"),
                }
            }
        }
        saved
    }

    fn now() -> String {
        chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
    }

    async fn publish(&self, collection: &str, change: ChangeKind, doc_ids: Vec<String>, version: u64) {
        let ev = CollectionChanged {
            event_id: uuid::Uuid::new_v4().to_string(),
            collection: collection.to_string(),
            change,
            doc_ids,
            version,
            origin: self.settings.instance_id.clone(),
            occurred_at: Self::now(),
        };
        // The caller waits for the broker only shortly and holds the collection's write lock:
        // the event is queued at once and goes out later if the broker comes back in time.
        let sent = tokio::time::timeout(PUBLISH_WAIT, self.events.publish(&ev)).await;
        match sent.unwrap_or_else(|_| Err(format!("no acknowledgement within {} s", PUBLISH_WAIT.as_secs()))) {
            Ok(()) => self.metrics.events_published.with_label_values(&["ok"]).inc(),
            Err(e) => {
                // The write is committed; other replicas catch up through reconciliation.
                self.metrics.events_published.with_label_values(&["error"]).inc();
                warn!(collection, error = %e, "collection.changed was not published");
            }
        }
    }

    /// Creates a collection.
    pub async fn create_collection(&self, req: CreateCollection) -> Result<CollectionInfo, EngineError> {
        if !valid_collection_name(&req.name) {
            return Err(EngineError::Invalid(format!(
                "invalid collection name {:?}: use 1 to 63 of a-z, 0-9, '_' and '-', starting with a letter or digit",
                req.name
            )));
        }
        let defaults = self.settings.default_params;
        let params = HnswParams {
            m: req.m.unwrap_or(defaults.m),
            ef_construction: req.ef_construction.unwrap_or(defaults.ef_construction),
            ef_search: req.ef_search.unwrap_or(defaults.ef_search),
            seed: defaults.seed,
        };
        params.validate()?;
        let (dimension, embedder) = match req.dimension {
            Some(d) => (d, None),
            None => (self.embedder.dim(), Some(self.embedder.name().to_string())),
        };
        let metric = req.metric.unwrap_or(Metric::Cosine);
        // Validate dimension and parameters before touching the store.
        Hnsw::new(dimension, metric, params)?;
        let spec = CollectionSpec { name: req.name.clone(), dimension, metric, params, embedder };
        let row = match self.store.create_collection(&spec).await {
            Ok(r) => r,
            Err(StoreError::AlreadyExists(n)) => {
                return Err(EngineError::Conflict(format!("collection {n:?} already exists")));
            }
            Err(e) => return Err(e.into()),
        };
        let c = Collection::new(row, CollectionState::new(Hnsw::new(dimension, metric, params)?), 0);
        let info = c.info();
        self.install(&c);
        self.publish(&req.name, ChangeKind::Created, vec![], info.version).await;
        Ok(info)
    }

    /// Deletes a collection.
    pub async fn delete_collection(&self, name: &str) -> Result<(), EngineError> {
        let loaded = self.collection(name).ok();
        let existed = valid_collection_name(name) && self.store.delete_collection(name).await?;
        if !existed && loaded.is_none() {
            return Err(EngineError::NotFound(format!("collection {name:?} not found")));
        }
        if let Some(c) = loaded {
            self.forget(&c);
        }
        self.publish(name, ChangeKind::Deleted, vec![], 0).await;
        Ok(())
    }

    fn check_doc_id(id: &str) -> Result<(), EngineError> {
        if valid_doc_id(id) {
            Ok(())
        } else {
            Err(EngineError::Invalid(format!("invalid id {id:?}: 1 to 256 bytes, no '#' or control characters")))
        }
    }

    /// Postgres stores no NUL character in text or JSON; the memory store refuses it too.
    fn check_no_nul(id: &str, texts: [Option<&str>; 2], metadata: &Metadata) -> Result<(), EngineError> {
        fn in_json(v: &Value) -> bool {
            match v {
                Value::String(s) => s.contains('\0'),
                Value::Array(a) => a.iter().any(in_json),
                Value::Object(m) => in_object(m),
                _ => false,
            }
        }
        fn in_object(m: &Metadata) -> bool {
            m.iter().any(|(k, v)| k.contains('\0') || in_json(v))
        }
        if texts.into_iter().flatten().any(|t| t.contains('\0')) || in_object(metadata) {
            return Err(EngineError::Invalid(format!(
                "{id:?}: text, title and metadata must not contain NUL (\\u0000)"
            )));
        }
        Ok(())
    }

    /// Splits documents into those to write and the ids of those the store holds with the
    /// same content. Memory says which ones are worth asking about, only the store decides:
    /// another replica may have changed or deleted a document this one still has.
    async fn split_unchanged<T>(
        &self,
        c: &Collection,
        docs: Vec<T>,
        id_and_sha: impl Fn(&T) -> (&str, &str),
    ) -> Result<(Vec<T>, Vec<String>), EngineError> {
        let candidates: Vec<String> = {
            let st = c.state.read();
            docs.iter()
                .map(&id_and_sha)
                .filter(|(id, sha)| st.docs.get(*id).is_some_and(|d| d.sha == *sha))
                .map(|(id, _)| id.to_string())
                .collect()
        };
        if candidates.is_empty() {
            return Ok((docs, vec![]));
        }
        let stored = self.store.document_hashes(&c.row.spec.name, Some(&candidates)).await?;
        let mut unchanged = Vec::new();
        let mut write = Vec::with_capacity(docs.len());
        for d in docs {
            let (id, sha) = id_and_sha(&d);
            if stored.get(id).is_some_and(|s| s == sha) {
                unchanged.push(id.to_string());
            } else {
                write.push(d);
            }
        }
        Ok((write, unchanged))
    }

    /// Upserts text documents: chunk, embed with the collection's embedder, store, index.
    pub async fn upsert_documents(&self, name: &str, docs: Vec<TextDocument>) -> Result<WriteResponse, EngineError> {
        let c = self.open_collection(name).await?;
        match &c.row.spec.embedder {
            Some(e) if e == self.embedder.name() => {}
            Some(e) => {
                return Err(EngineError::Invalid(format!(
                    "collection {name:?} was embedded with {e}, but this process uses {}; text writes and text queries are refused",
                    self.embedder.name()
                )));
            }
            None => {
                return Err(EngineError::Invalid(format!(
                    "collection {name:?} stores vectors of dimension {}, not text; send vectors instead",
                    c.row.spec.dimension
                )));
            }
        }
        if docs.is_empty() || docs.len() > 1000 {
            return Err(EngineError::Invalid("send between 1 and 1000 documents".into()));
        }
        let mut seen = HashSet::new();
        let mut planned = Vec::with_capacity(docs.len());
        for d in docs {
            Self::check_doc_id(&d.id)?;
            Self::check_no_nul(&d.id, [Some(&d.text), d.title.as_deref()], &d.metadata)?;
            if !seen.insert(d.id.clone()) {
                return Err(EngineError::Invalid(format!("document {:?} appears twice in the request", d.id)));
            }
            if d.text.trim().is_empty() || d.text.len() > 1_000_000 {
                return Err(EngineError::Invalid(format!("document {:?}: text must be 1 byte to 1 MB", d.id)));
            }
            let title = d.title.clone().or_else(|| markdown_title(&d.text));
            let sha = content_hash(&json!({"kind": "text", "title": title, "text": d.text,
                                           "metadata": d.metadata, "embedder": self.embedder.name()}));
            planned.push((d, title, sha));
        }
        let (planned, unchanged) =
            self.split_unchanged(&c, planned, |(d, _, sha)| (d.id.as_str(), sha.as_str())).await?;
        // Chunk and embed outside every lock.
        let mut writes = Vec::with_capacity(planned.len());
        let mut inputs = Vec::new();
        for (d, title, sha) in planned {
            let chunks = chunk_text(&d.text, self.settings.chunk);
            if chunks.is_empty() {
                return Err(EngineError::Invalid(format!("document {:?} has no sentences", d.id)));
            }
            for ch in &chunks {
                let mut input = String::new();
                if let Some(t) = &title {
                    input.push_str(t);
                    input.push('\n');
                }
                if let Some(h) = ch.heading.as_ref().filter(|h| Some(*h) != title.as_ref()) {
                    input.push_str(h);
                    input.push('\n');
                }
                input.push_str(&ch.text);
                inputs.push(input);
            }
            writes.push((d, title, sha, chunks));
        }
        let vectors = if inputs.is_empty() { Vec::new() } else { self.embed(&inputs).await? };
        let mut vi = vectors.into_iter();
        let mut batch = WriteBatch::default();
        for (d, title, sha, chunks) in writes {
            let chunk_writes = chunks
                .into_iter()
                .map(|ch| ChunkWrite {
                    chunk_index: ch.index as u32,
                    heading: ch.heading,
                    text: Some(ch.text),
                    embedding: vi.next().unwrap_or_default(),
                })
                .collect();
            batch.upserts.push(DocumentWrite {
                doc_id: d.id,
                title,
                body: Some(d.text),
                metadata: d.metadata,
                content_sha256: sha,
                chunks: chunk_writes,
            });
        }
        self.commit(&c, batch, unchanged).await
    }

    /// Upserts vectors (each is a document with one chunk).
    pub async fn upsert_vectors(&self, name: &str, records: Vec<VectorRecord>) -> Result<WriteResponse, EngineError> {
        let c = self.open_collection(name).await?;
        if records.is_empty() || records.len() > 10_000 {
            return Err(EngineError::Invalid("send between 1 and 10000 vectors".into()));
        }
        let dim = c.row.spec.dimension;
        let mut seen = HashSet::new();
        let mut upserts = Vec::with_capacity(records.len());
        for r in records {
            Self::check_doc_id(&r.id)?;
            Self::check_no_nul(&r.id, [r.text.as_deref(), r.title.as_deref()], &r.metadata)?;
            if !seen.insert(r.id.clone()) {
                return Err(EngineError::Invalid(format!("id {:?} appears twice in the request", r.id)));
            }
            if r.vector.len() != dim {
                return Err(IndexError::DimensionMismatch { expected: dim, got: r.vector.len() }.into());
            }
            if r.vector.iter().any(|x| !x.is_finite()) {
                return Err(IndexError::NonFinite.into());
            }
            if !c.row.spec.metric.accepts(&r.vector) {
                return Err(IndexError::TooLarge.into());
            }
            let sha = content_hash(&json!({"kind": "vector", "vector": r.vector, "metadata": r.metadata,
                                           "text": r.text, "title": r.title}));
            upserts.push(DocumentWrite {
                doc_id: r.id,
                title: r.title,
                body: None,
                metadata: r.metadata,
                content_sha256: sha,
                chunks: vec![ChunkWrite { chunk_index: 0, heading: None, text: r.text, embedding: r.vector }],
            });
        }
        let (upserts, unchanged) =
            self.split_unchanged(&c, upserts, |d| (d.doc_id.as_str(), d.content_sha256.as_str())).await?;
        self.commit(&c, WriteBatch { upserts, deletes: vec![] }, unchanged).await
    }

    /// Deletes documents (or vectors) by id.
    pub async fn delete_documents(&self, name: &str, ids: Vec<String>) -> Result<WriteResponse, EngineError> {
        let c = self.open_collection(name).await?;
        if ids.is_empty() || ids.len() > 10_000 {
            return Err(EngineError::Invalid("send between 1 and 10000 ids".into()));
        }
        for id in &ids {
            Self::check_doc_id(id)?;
        }
        let batch = WriteBatch { upserts: vec![], deletes: ids };
        self.commit(&c, batch, vec![]).await
    }

    async fn embed(&self, inputs: &[String]) -> Result<Vec<Vec<f32>>, EngineError> {
        match self.embedder.embed(inputs).await {
            Ok(v) => {
                self.metrics.model_calls.with_label_values(&["embed", "ok"]).inc();
                if v.len() != inputs.len() {
                    return Err(
                        ModelError::Decode(format!("{} embeddings for {} inputs", v.len(), inputs.len())).into()
                    );
                }
                Ok(v)
            }
            Err(e) => {
                self.metrics.model_calls.with_label_values(&["embed", "error"]).inc();
                Err(e.into())
            }
        }
    }

    /// Writes a batch to the store, applies it to the index, publishes the change.
    async fn commit(
        &self,
        c: &Arc<Collection>,
        batch: WriteBatch,
        mut unchanged: Vec<String>,
    ) -> Result<WriteResponse, EngineError> {
        let name = c.row.spec.name.clone();
        if batch.upserts.is_empty() && batch.deletes.is_empty() {
            return Ok(WriteResponse { collection: name, version: c.version(), unchanged, ..Default::default() });
        }
        let lock = tokio::time::timeout(BUSY_WAIT, c.write_lock.clone().lock_owned())
            .await
            .map_err(|_| EngineError::Busy(name.clone()))?;
        let outcome = match self.store.write(&name, c.row.id, &batch).await {
            Ok(outcome) => outcome,
            Err(e @ (StoreError::NotFound(_) | StoreError::Replaced(_))) => {
                // Another replica deleted the collection, or deleted and created it.
                drop(lock);
                self.sync_collection(&name).await?;
                return Err(match e {
                    StoreError::NotFound(n) => EngineError::NotFound(format!("collection {n:?} not found")),
                    other => EngineError::Store(other),
                });
            }
            Err(e) => return Err(e.into()),
        };
        let same: HashSet<&String> = outcome.unchanged.iter().collect();
        let upserts: Vec<DocumentWrite> = batch.upserts.into_iter().filter(|d| !same.contains(&d.doc_id)).collect();
        unchanged.extend(outcome.unchanged);
        let upserted: Vec<String> = upserts.iter().map(|d| d.doc_id.clone()).collect();
        let changed = !upserted.is_empty() || !outcome.deleted.is_empty();
        let stored: Vec<StoredChunk> = upserts
            .into_iter()
            .flat_map(|d| {
                let (doc_id, title, metadata, sha) = (d.doc_id, d.title, d.metadata, d.content_sha256);
                d.chunks.into_iter().map(move |ch| StoredChunk {
                    doc_id: doc_id.clone(),
                    chunk_index: ch.chunk_index,
                    title: title.clone(),
                    heading: ch.heading,
                    text: ch.text,
                    metadata: metadata.clone(),
                    content_sha256: sha.clone(),
                    embedding: Some(ch.embedding),
                })
            })
            .collect();
        if outcome.version != c.version() + u64::from(changed) {
            // Other replicas wrote since this one last looked (or an earlier request was cut off
            // after its commit). This batch alone would leave a hole under the new version.
            // A local version that is not behind the store's was wrong: compare anyway.
            let compare = outcome.version <= c.version();
            let caught_up = tokio::time::timeout(WRITE_CATCH_UP_WAIT, self.catch_up(c, compare)).await;
            if let Err(e) = caught_up.unwrap_or_else(|_| Err(EngineError::Busy(name.clone()))) {
                warn!(collection = %name, error = %e, "written, but the index could not catch up; reconcile will retry");
            }
        } else if changed {
            self.apply(c, batch.deletes.iter().chain(&upserted), &stored, outcome.version);
            self.update_gauges(c);
        }
        if changed {
            // One event per batch (one version bump). Replicas reload every listed id from
            // the store, so ids that were deleted simply disappear there too.
            let kind = if upserted.is_empty() { ChangeKind::DocumentsDeleted } else { ChangeKind::DocumentsUpserted };
            let ids: Vec<String> = upserted.iter().chain(outcome.deleted.iter()).cloned().collect();
            self.publish(&name, kind, ids, outcome.version).await;
        }
        self.maybe_compact(c, lock).await;
        Ok(WriteResponse {
            collection: name,
            version: outcome.version,
            upserted,
            unchanged,
            deleted: outcome.deleted,
            chunks: stored.len(),
        })
    }

    /// Compacts the index when tombstones pass the threshold, and waits a little for it.
    async fn maybe_compact(&self, c: &Arc<Collection>, lock: OwnedMutexGuard<()>) {
        let (ratio, deleted) = {
            let st = c.state.read();
            (st.index.tombstone_ratio(), st.index.deleted_count())
        };
        if ratio >= self.settings.max_tombstone_ratio && deleted >= self.settings.min_tombstones {
            let _ = tokio::time::timeout(COMPACTION_WAIT, self.start_compaction(c, lock)).await;
        }
    }

    /// Rebuilds the graph without tombstones; the task returns how many it removed. It holds
    /// the collection's write mutex (so no write can interleave) and only a read lock on the
    /// index while building, so searches continue; the swap takes the write lock. It is a
    /// task of its own because a request that gave up waiting would release the mutex: the
    /// next write would then wait for the read lock of the rebuild, and searches behind it.
    fn start_compaction(
        &self,
        c: &Arc<Collection>,
        lock: OwnedMutexGuard<()>,
    ) -> tokio::task::JoinHandle<Option<usize>> {
        let (c, metrics) = (Arc::clone(c), self.metrics.clone());
        tokio::spawn(async move {
            let _lock = lock;
            let started = Instant::now();
            let c2 = Arc::clone(&c);
            let built = tokio::task::spawn_blocking(move || {
                let st = c2.state.read();
                (st.index.rebuild(), st.index.deleted_count(), st.index.mutations())
            });
            let (fresh, removed, mutations) = built.await.ok()?;
            {
                let mut st = c.state.write();
                if st.index.mutations() != mutations {
                    return None;
                }
                st.index = fresh;
            }
            let name = &c.row.spec.name;
            metrics.compactions.with_label_values(&[name]).inc();
            c.update_gauges(&metrics);
            info!(collection = %name, removed, millis = started.elapsed().as_millis() as u64, "index compacted");
            Some(removed)
        })
    }

    /// Compacts a collection now regardless of the threshold; returns tombstones removed.
    pub async fn compact(&self, name: &str) -> Result<usize, EngineError> {
        let c = self.open_collection(name).await?;
        let lock = c.write_lock.clone().lock_owned().await;
        match self.start_compaction(&c, lock).await {
            Ok(Some(removed)) => Ok(removed),
            _ => Err(EngineError::Invalid("the compaction task failed".into())),
        }
    }

    fn resolve_k(&self, k: Option<usize>, default: usize) -> Result<usize, EngineError> {
        let k = k.unwrap_or(default);
        if k == 0 || k > self.settings.max_k {
            return Err(EngineError::Invalid(format!("k must be between 1 and {}", self.settings.max_k)));
        }
        Ok(k)
    }

    async fn query_vector(
        &self,
        c: &Collection,
        vector: Option<Vec<f32>>,
        text: Option<&str>,
    ) -> Result<Vec<f32>, EngineError> {
        match (vector, text) {
            (Some(v), None) if v.iter().all(|x| x.is_finite()) && !c.row.spec.metric.accepts(&v) => {
                Err(IndexError::TooLarge.into())
            }
            (Some(v), None) => Ok(v),
            (None, Some(t)) => {
                if c.row.spec.embedder.as_deref() != Some(self.embedder.name()) {
                    return Err(EngineError::Invalid(format!(
                        "collection {:?} cannot be searched by text with embedder {}",
                        c.row.spec.name,
                        self.embedder.name()
                    )));
                }
                if t.trim().is_empty() || t.len() > 8000 {
                    return Err(EngineError::Invalid("query text must be 1 to 8000 bytes".into()));
                }
                Ok(self.embed(&[t.to_string()]).await?.remove(0))
            }
            _ => Err(EngineError::Invalid("give exactly one of `vector` and `text`".into())),
        }
    }

    fn run_search(
        &self,
        c: &Collection,
        v: &[f32],
        k: usize,
        ef: Option<usize>,
        filter: Option<&Filter>,
        include_text: bool,
    ) -> Result<(Vec<SearchHit>, SearchStatsView), EngineError> {
        if let Some(f) = filter {
            f.validate().map_err(EngineError::Invalid)?;
        }
        if let Some(ef) = ef {
            if ef == 0 || ef > 4096 {
                return Err(EngineError::Invalid("ef must be between 1 and 4096".into()));
            }
        }
        let name = &c.row.spec.name;
        let st = c.state.read();
        let started = Instant::now();
        let out = st.index.search(&SearchRequest { vector: v, k, ef, filter })?;
        let micros = started.elapsed().as_micros() as u64;
        self.metrics.search_latency.with_label_values(&[name]).observe(micros as f64 / 1e6);
        let stats = SearchStatsView::from(out.stats, micros);
        self.metrics.searches.with_label_values(&[name, &stats.strategy]).inc();
        self.metrics
            .search_distance_computations
            .with_label_values(&[name])
            .observe(out.stats.distance_computations as f64);
        let hits = out
            .hits
            .into_iter()
            .filter_map(|h| {
                let info = st.chunks.get(&h.id)?;
                Some(SearchHit {
                    id: info.doc_id.clone(),
                    chunk: info.chunk_index,
                    score: h.score,
                    distance: h.distance,
                    title: info.title.clone(),
                    heading: info.heading.clone(),
                    text: if include_text { info.text.clone() } else { None },
                    metadata: st.index.metadata(&h.id).cloned().unwrap_or_default(),
                })
            })
            .collect();
        Ok((hits, stats))
    }

    async fn cache_get<T: serde::de::DeserializeOwned>(&self, kind: &str, key: &str) -> Option<T> {
        let cache = self.cache.as_ref()?;
        match cache.get(key).await {
            Ok(Some(s)) => match serde_json::from_str(&s) {
                Ok(v) => {
                    self.metrics.cache.with_label_values(&[kind, "hit"]).inc();
                    Some(v)
                }
                Err(_) => None,
            },
            Ok(None) => {
                self.metrics.cache.with_label_values(&[kind, "miss"]).inc();
                None
            }
            Err(e) => {
                self.metrics.cache.with_label_values(&[kind, "error"]).inc();
                debug!(error = %e, "cache read failed");
                None
            }
        }
    }

    async fn cache_put<T: Serialize>(&self, kind: &str, key: &str, value: &T) {
        let Some(cache) = self.cache.as_ref() else { return };
        if let Ok(s) = serde_json::to_string(value) {
            if let Err(e) = cache.set_ex(key, &s, self.settings.cache_ttl).await {
                self.metrics.cache.with_label_values(&[kind, "error"]).inc();
                debug!(error = %e, "cache write failed");
            }
        }
    }

    /// Searches a collection by vector or text.
    pub async fn search(&self, name: &str, q: SearchQuery) -> Result<SearchResponse, EngineError> {
        let c = self.open_collection(name).await?;
        let k = self.resolve_k(q.k, 10)?;
        let include_text = q.include_text.unwrap_or(true);
        let version = c.version();
        let key = self.cache.as_ref().map(|cache| {
            let canonical = json!({"v": q.vector, "t": q.text, "k": k, "ef": q.ef, "f": q.filter, "i": include_text});
            cache.cache_key("search", name, version, &c.generation(), &request_hash(&canonical))
        });
        if let Some(key) = &key {
            if let Some(mut hit) = self.cache_get::<SearchResponse>("search", key).await {
                hit.cached = true;
                return Ok(hit);
            }
        }
        let v = self.query_vector(&c, q.vector, q.text.as_deref()).await?;
        let (hits, stats) = self.run_search(&c, &v, k, q.ef, q.filter.as_ref(), include_text)?;
        let resp = SearchResponse { collection: name.to_string(), version, hits, stats, cached: false };
        if let Some(key) = &key {
            self.cache_put("search", key, &resp).await;
        }
        Ok(resp)
    }

    /// Retrieval and support gate of an answer.
    pub async fn prepare_answer(&self, name: &str, req: &AskRequest) -> Result<PreparedAnswer, EngineError> {
        let c = self.open_collection(name).await?;
        let question = req.question.trim().to_string();
        if question.is_empty() || question.len() > 2000 {
            return Err(EngineError::Invalid("question must be 1 to 2000 bytes".into()));
        }
        let min_support = req.min_support.unwrap_or(self.settings.min_support);
        if !(0.0..=1.0).contains(&min_support) {
            return Err(EngineError::Invalid("min_support must be between 0 and 1".into()));
        }
        let k = self.resolve_k(req.k, self.settings.answer_k)?;
        let version = c.version();
        let v = self.query_vector(&c, None, Some(&question)).await?;
        let (hits, _) = self.run_search(&c, &v, k, req.ef, req.filter.as_ref(), true)?;
        let sources: Vec<SourceRef> = hits
            .into_iter()
            .filter_map(|h| {
                let text = h.text?;
                Some((h.id, h.chunk, h.title, h.heading, h.score, text))
            })
            .enumerate()
            .map(|(i, (id, chunk, title, heading, score, text))| SourceRef {
                n: i + 1,
                id,
                chunk,
                title,
                heading,
                score,
                text,
            })
            .collect();
        let support = {
            let st = c.state.read();
            let top: Vec<&str> = sources.iter().take(3).map(|s| s.text.as_str()).collect();
            rag::support_score(&question, &top, &st.df, st.text_chunks)
        };
        let refusal = if sources.is_empty() {
            Some("no passages with text were retrieved".to_string())
        } else if support < min_support {
            Some(format!("support {support:.3} is below min_support {min_support:.2}"))
        } else {
            None
        };
        Ok(PreparedAnswer { question, sources, support, min_support, refusal, version, generation: c.generation() })
    }

    /// Generation and citation check of an answer.
    pub async fn finish_answer(&self, p: PreparedAnswer) -> AskResponse {
        let generator = self.generator.name().to_string();
        let refuse = |reason: String, outcome: &str| {
            self.metrics.answers.with_label_values(&[outcome]).inc();
            AskResponse {
                question: p.question.clone(),
                answer: REFUSAL.to_string(),
                refused: true,
                reason: Some(reason),
                support: p.support,
                min_support: p.min_support,
                generator: generator.clone(),
                citations: vec![],
                sources: p.sources.clone(),
                sentences: vec![],
                dropped_sentences: 0,
                version: p.version,
                cached: false,
            }
        };
        if let Some(reason) = &p.refusal {
            return refuse(reason.clone(), "refused_support");
        }
        let passages: Vec<SourcePassage> = p
            .sources
            .iter()
            .map(|s| SourcePassage {
                n: s.n,
                title: s.title.clone().unwrap_or_else(|| s.id.clone()),
                text: s.text.clone(),
            })
            .collect();
        let gen_req = GenerationRequest {
            question: p.question.clone(),
            system: rag::system_prompt(),
            prompt: rag::user_prompt(&p.question, &passages),
            sources: passages,
            max_tokens: self.settings.answer_max_tokens,
        };
        let raw = match self.generator.generate(&gen_req).await {
            Ok(t) => {
                self.metrics.model_calls.with_label_values(&["generate", "ok"]).inc();
                t
            }
            Err(e) => {
                self.metrics.model_calls.with_label_values(&["generate", "error"]).inc();
                warn!(error = %e, "answer generation failed; refusing");
                return refuse(format!("the answer generator failed: {e}"), "error");
            }
        };
        let checked = rag::check_answer(&raw, p.sources.len());
        if checked.refused {
            let reason = if checked.dropped > 0 {
                format!("no sentence of the generated answer had a valid citation ({} dropped)", checked.dropped)
            } else {
                "the generator found no answer in the sources".to_string()
            };
            let mut r = refuse(reason, "refused_generator");
            r.sentences = checked.sentences;
            r.dropped_sentences = checked.dropped;
            return r;
        }
        self.metrics.answers.with_label_values(&["answered"]).inc();
        let citations = checked
            .cited
            .iter()
            .filter_map(|n| p.sources.get(n - 1))
            .map(|s| Citation {
                n: s.n,
                id: s.id.clone(),
                chunk: s.chunk,
                title: s.title.clone(),
                heading: s.heading.clone(),
                snippet: s.text.chars().take(240).collect(),
            })
            .collect();
        AskResponse {
            question: p.question,
            answer: checked.answer,
            refused: false,
            reason: None,
            support: p.support,
            min_support: p.min_support,
            generator,
            citations,
            sources: p.sources,
            sentences: checked.sentences,
            dropped_sentences: checked.dropped,
            version: p.version,
            cached: false,
        }
    }

    /// Answers a question from a collection, with validated citations or a refusal.
    pub async fn ask(&self, name: &str, req: AskRequest) -> Result<AskResponse, EngineError> {
        if let Some(hit) = self.cached_answer(name, &req).await? {
            return Ok(hit);
        }
        let prepared = self.prepare_answer(name, &req).await?;
        let generation = prepared.generation.clone();
        let resp = self.finish_answer(prepared).await;
        self.cache_answer(name, &generation, &req, &resp).await;
        Ok(resp)
    }

    fn answer_key(&self, name: &str, generation: &str, req: &AskRequest, version: u64) -> Option<String> {
        let cache = self.cache.as_ref()?;
        let canonical = json!({"q": req.question.trim(), "k": req.k.unwrap_or(self.settings.answer_k),
                               "f": req.filter, "s": req.min_support.unwrap_or(self.settings.min_support),
                               "ef": req.ef, "g": self.generator.name()});
        Some(cache.cache_key("ask", name, version, generation, &request_hash(&canonical)))
    }

    /// The cached answer to the same question at the collection's current version.
    pub async fn cached_answer(&self, name: &str, req: &AskRequest) -> Result<Option<AskResponse>, EngineError> {
        let c = self.open_collection(name).await?;
        let Some(key) = self.answer_key(name, &c.generation(), req, c.version()) else { return Ok(None) };
        let hit = self.cache_get::<AskResponse>("ask", &key).await;
        Ok(hit.map(|r| AskResponse { cached: true, ..r }))
    }

    /// Caches an answer, unless the generator failed. `generation` is that of the
    /// [`PreparedAnswer`]: the name may belong to a new collection by now.
    pub async fn cache_answer(&self, name: &str, generation: &str, req: &AskRequest, resp: &AskResponse) {
        if resp.reason.as_deref().is_some_and(|r| r.starts_with("the answer generator failed")) {
            return;
        }
        if let Some(key) = self.answer_key(name, generation, req, resp.version) {
            self.cache_put("ask", &key, resp).await;
        }
    }

    /// Whether a write failed because a service every write needs is away or misconfigured,
    /// so that the same write will succeed later, or because of the write itself. Errors that
    /// could be either are settled by a trial call to that service.
    pub async fn cause_of(&self, e: &EngineError) -> FailureCause {
        let (answers, otherwise) = match e {
            EngineError::Busy(_) | EngineError::Store(StoreError::Unavailable(_)) => return FailureCause::Outage,
            EngineError::Store(StoreError::Database(_)) => (self.store.ping().await.is_ok(), FailureCause::Write),
            EngineError::Model(m) => {
                let otherwise = match m {
                    // wrong or expired key, no credit, wrong model name, rate limit
                    ModelError::Status { status: 401..=404 | 408 | 429, .. } => FailureCause::Unclear,
                    m if m.is_retryable() => FailureCause::Write,
                    _ => return FailureCause::Write,
                };
                (self.embedder.embed(&["ping".into()]).await.is_ok(), otherwise)
            }
            _ => return FailureCause::Write,
        };
        if answers { otherwise } else { FailureCause::Outage }
    }

    /// Applies one Kafka ingestion message.
    pub async fn apply_ingest(&self, msg: &VectorUpsertMessage) -> Result<WriteResponse, EngineError> {
        match msg.op {
            IngestOp::Delete => self.delete_documents(&msg.collection, vec![msg.id.clone()]).await,
            IngestOp::Upsert => match (&msg.text, &msg.vector) {
                (Some(text), None) => {
                    self.upsert_documents(
                        &msg.collection,
                        vec![TextDocument {
                            id: msg.id.clone(),
                            text: text.clone(),
                            title: msg.title.clone(),
                            metadata: msg.metadata.clone().unwrap_or_default(),
                        }],
                    )
                    .await
                }
                (None, Some(v)) => {
                    self.upsert_vectors(
                        &msg.collection,
                        vec![VectorRecord {
                            id: msg.id.clone(),
                            vector: v.clone(),
                            metadata: msg.metadata.clone().unwrap_or_default(),
                            text: None,
                            title: msg.title.clone(),
                        }],
                    )
                    .await
                }
                _ => Err(EngineError::Invalid("an upsert carries exactly one of text and vector".into())),
            },
        }
    }

    /// Applies a `collection.changed` event written by another replica: incrementally
    /// when it is the next version, by reloading the collection when versions were
    /// skipped. Returns what was done.
    pub async fn apply_remote_change(&self, ev: &CollectionChanged) -> Result<&'static str, EngineError> {
        if ev.origin == self.settings.instance_id {
            return Ok("own");
        }
        let kind = match ev.change {
            ChangeKind::Compacted => "skipped",
            // These events can be late (deleted, then created again): the store knows better.
            ChangeKind::Created | ChangeKind::Deleted => {
                if self.sync_collection(&ev.collection).await? {
                    "reload"
                } else {
                    "skipped"
                }
            }
            ChangeKind::DocumentsUpserted | ChangeKind::DocumentsDeleted => match self.collection(&ev.collection) {
                Err(_) => {
                    if self.sync_collection(&ev.collection).await? {
                        "reload"
                    } else {
                        "skipped"
                    }
                }
                Ok(c) => {
                    let lock = c.write_lock.clone().lock_owned().await;
                    let local = c.version();
                    if ev.version <= local {
                        "skipped"
                    } else if self
                        .store
                        .get_collection(&ev.collection)
                        .await?
                        .is_none_or(|row| row.id != c.row.id || row.version < ev.version)
                    {
                        // A late event of a deleted collection with the same name. Its version
                        // must not count here, or this one's next write would look known.
                        drop(lock);
                        if self.sync_collection(&ev.collection).await? { "reload" } else { "skipped" }
                    } else if ev.version == local + 1 {
                        let chunks = self.store.load_documents(&ev.collection, &ev.doc_ids).await?;
                        self.apply(&c, ev.doc_ids.iter(), &chunks, ev.version);
                        self.update_gauges(&c);
                        self.maybe_compact(&c, lock).await;
                        "incremental"
                    } else {
                        self.catch_up(&c, false).await?;
                        self.maybe_compact(&c, lock).await;
                        "reload"
                    }
                }
            },
        };
        self.metrics.sync_applied.with_label_values(&[kind]).inc();
        Ok(kind)
    }

    /// Compares every collection's identity and version with the store and brings those that
    /// differ up to date (missed events, another replica's writes without Kafka). Returns
    /// the collections that changed. One that fails is logged and does not stop the others.
    pub async fn reconcile(&self) -> Result<Vec<String>, EngineError> {
        let local: HashMap<String, (i64, u64)> =
            self.collections.read().iter().map(|(n, c)| (n.clone(), (c.row.id, c.version()))).collect();
        let stored: HashMap<String, (i64, u64)> =
            self.store.list_collections().await?.into_iter().map(|r| (r.spec.name, (r.id, r.version))).collect();
        let names: BTreeSet<&String> = local.keys().chain(stored.keys()).collect();
        let mut changed = Vec::new();
        for name in names.into_iter().filter(|n| local.get(*n) != stored.get(*n)) {
            match self.sync_collection(name).await {
                Ok(true) => changed.push(name.clone()),
                Ok(false) => {}
                Err(e) => warn!(collection = %name, error = %e, "could not reconcile; the next round will retry"),
            }
        }
        if !changed.is_empty() {
            info!(collections = ?changed, "reconciled with the store");
        }
        Ok(changed)
    }

    /// Readiness: the store answers.
    pub async fn ready(&self) -> Result<(), EngineError> {
        Ok(self.store.ping().await?)
    }

    /// Exact search in the store (pgvector) for comparisons; `None` without Postgres.
    pub async fn store_exact_search(
        &self,
        name: &str,
        v: &[f32],
        k: usize,
    ) -> Result<Option<Vec<crate::store::ExactHit>>, EngineError> {
        Ok(self.store.exact_search(name, v, k).await?)
    }

    /// Exact search over this process's index (brute force) for comparisons.
    pub fn exact_search(&self, name: &str, v: &[f32], k: usize) -> Result<Vec<(String, u32, f32)>, EngineError> {
        let c = self.collection(name)?;
        let st = c.state.read();
        Ok(st
            .index
            .exact_search(v, k, None)?
            .into_iter()
            .filter_map(|h| st.chunks.get(&h.id).map(|i| (i.doc_id.clone(), i.chunk_index, h.score)))
            .collect())
    }

    /// Embeds a text with the engine's embedder (for the CLI and evaluation).
    pub async fn embed_text(&self, text: &str) -> Result<Vec<f32>, EngineError> {
        Ok(self.embed(&[text.to_string()]).await?.remove(0))
    }
}

#[cfg(test)]
mod tests;

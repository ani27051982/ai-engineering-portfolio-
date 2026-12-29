// Author: Animesh Kumar Dubey

//! PostgreSQL (with pgvector) as the system of record.

use std::collections::HashMap;
use std::path::Path;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use deadpool_postgres::{Manager, ManagerConfig, Pool, RecyclingMethod};
use pgvector::Vector;
use serde_json::Value;
use tokio_postgres::Row;
use tokio_postgres::types::ToSql;

use super::{
    CollectionRow, CollectionSpec, DocumentWrite, ExactHit, SnapshotRow, Store, StoreError, StoredChunk, WriteBatch,
    WriteOutcome, migrate,
};
use crate::index::{HnswParams, Metadata, Metric};

fn db(e: impl std::fmt::Display) -> StoreError {
    StoreError::Database(e.to_string())
}

/// Longest wait for a short statement. A write batch, up to 10,000 documents with a few round
/// trips each, gets [`WRITE_TIMEOUT`]; loading a collection or a snapshot, which grows with
/// the collection, [`LOAD_TIMEOUT`].
const QUERY_TIMEOUT: Duration = Duration::from_secs(60);
const WRITE_TIMEOUT: Duration = Duration::from_secs(120);
const LOAD_TIMEOUT: Duration = Duration::from_secs(600);
/// Longest wait of a health check.
const PING_TIMEOUT: Duration = Duration::from_secs(5);

async fn within<T>(
    limit: Duration,
    work: impl std::future::Future<Output = Result<T, StoreError>>,
) -> Result<T, StoreError> {
    tokio::time::timeout(limit, work)
        .await
        .unwrap_or_else(|_| Err(StoreError::Database(format!("no answer within {} s", limit.as_secs()))))
}

/// Sorts a failed statement: the server is away, the data is refused for good, or neither
/// is certain.
fn pg(e: tokio_postgres::Error) -> StoreError {
    let text = e.to_string();
    let Some(code) = e.code().map(|c| c.code().to_string()) else {
        let io = std::error::Error::source(&e).is_some_and(|s| s.is::<std::io::Error>());
        return if e.is_closed() || io { StoreError::Unavailable(text) } else { StoreError::Database(text) };
    };
    classify(&code, format!("{text} (SQLSTATE {code})"))
}

/// See the SQLSTATE classes in appendix A of the PostgreSQL manual.
fn classify(code: &str, text: String) -> StoreError {
    match code.get(..2).unwrap_or_default() {
        // bad value, constraint, value or row beyond a limit
        "22" | "23" | "54" => StoreError::Rejected(text),
        // a cancelled statement (57014) can be this statement's own fault
        "57" if code == "57014" => StoreError::Database(text),
        // connection, login, database or schema missing, tables missing, out of resources,
        // shutdown or startup, I/O; 25006 is a server that became a read-only standby
        "08" | "28" | "3D" | "3F" | "42" | "53" | "57" | "58" | "XX" => StoreError::Unavailable(text),
        "25" if code == "25006" => StoreError::Unavailable(text),
        _ => StoreError::Database(text),
    }
}

fn no_connection(e: impl std::fmt::Display) -> StoreError {
    StoreError::Unavailable(e.to_string())
}

/// Connection settings for [`PgStore`].
#[derive(Debug, Clone)]
pub struct PgOptions {
    /// `postgresql://user:pass@host:5432/db?sslmode=require`.
    pub url: String,
    /// Schema for the tables (`search_path`); `None` keeps the server default.
    pub schema: Option<String>,
    /// Pool size.
    pub pool_max: usize,
    /// Extra PEM CA bundle for the server certificate (RDS, Cloud SQL server CA).
    pub ca_file: Option<String>,
}

/// Rewrites `sslmode=verify-ca` and `sslmode=verify-full` (libpq names that the Rust
/// driver does not parse) to `require`. With rustls `require` always verifies the
/// certificate chain and the host name, so this is not a downgrade.
pub fn normalize_sslmode(url: &str) -> String {
    url.replace("sslmode=verify-full", "sslmode=require").replace("sslmode=verify-ca", "sslmode=require")
}

/// Parses a connection URL into a driver config, with the schema applied as the
/// `search_path` (public stays on the path so the `vector` type resolves).
pub fn parse_config(opts: &PgOptions) -> Result<tokio_postgres::Config, StoreError> {
    let mut cfg = tokio_postgres::Config::from_str(&normalize_sslmode(&opts.url))
        .map_err(|e| StoreError::Database(format!("invalid DATABASE_URL: {e}")))?;
    if let Some(schema) = &opts.schema {
        if !schema.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') || schema.is_empty() {
            return Err(StoreError::Database(format!("invalid schema name {schema:?}")));
        }
        cfg.options(format!("-c search_path={schema},public"));
    }
    if cfg.get_connect_timeout().is_none() {
        cfg.connect_timeout(Duration::from_secs(10));
    }
    // A host that vanishes without closing its connections is noticed in about half a
    // minute instead of the operating system's hours.
    cfg.keepalives_idle(Duration::from_secs(30)).keepalives_interval(Duration::from_secs(10)).keepalives_retries(3);
    cfg.tcp_user_timeout(Duration::from_secs(30));
    cfg.application_name("vector-search-engine");
    Ok(cfg)
}

/// TLS for Postgres: webpki roots plus an optional extra CA file.
fn tls(ca_file: Option<&str>) -> Result<tokio_postgres_rustls::MakeRustlsConnect, StoreError> {
    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    if let Some(path) = ca_file {
        let pem = std::fs::read(Path::new(path)).map_err(|e| db(format!("reading DATABASE_CA_FILE {path}: {e}")))?;
        for cert in rustls_pemfile::certs(&mut pem.as_slice()) {
            let cert = cert.map_err(|e| db(format!("parsing {path}: {e}")))?;
            roots.add(cert).map_err(|e| db(format!("adding CA from {path}: {e}")))?;
        }
    }
    // ring is used on purpose (no C toolchain needed for aws-lc-rs in the image); the
    // deprecation only concerns post-quantum key exchange, which Postgres servers do
    // not negotiate today.
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(db)?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(tokio_postgres_rustls::MakeRustlsConnect::new(config))
}

/// Postgres implementation of [`Store`].
#[derive(Clone)]
pub struct PgStore {
    pool: Pool,
    schema: Option<String>,
}

impl std::fmt::Debug for PgStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PgStore").field("pool_max", &self.pool.status().max_size).finish()
    }
}

impl PgStore {
    /// Creates the pool (connections are opened lazily).
    pub fn connect(opts: &PgOptions) -> Result<Self, StoreError> {
        let cfg = parse_config(opts)?;
        let mgr = Manager::from_config(
            cfg,
            tls(opts.ca_file.as_deref())?,
            ManagerConfig { recycling_method: RecyclingMethod::Fast },
        );
        let pool = Pool::builder(mgr)
            .max_size(opts.pool_max.max(1))
            .wait_timeout(Some(Duration::from_secs(10)))
            .create_timeout(Some(Duration::from_secs(10)))
            .runtime(deadpool_postgres::Runtime::Tokio1)
            .build()
            .map_err(db)?;
        Ok(Self { pool, schema: opts.schema.clone() })
    }

    /// Applies pending migrations; returns the files applied.
    pub async fn migrate(&self) -> Result<Vec<&'static str>, StoreError> {
        let mut client = self.pool.get().await.map_err(no_connection)?;
        if let Some(schema) = &self.schema {
            // The name was validated in `parse_config` (letters, digits, underscore).
            client.batch_execute(&format!("CREATE SCHEMA IF NOT EXISTS \"{schema}\"")).await.map_err(db)?;
        }
        migrate::run(&mut client).await
    }

    /// The underlying pool, for tests and tools.
    pub fn pool(&self) -> &Pool {
        &self.pool
    }

    fn row_to_collection(r: &Row) -> Result<CollectionRow, StoreError> {
        let metric: String = r.get("metric");
        Ok(CollectionRow {
            id: r.get("id"),
            spec: CollectionSpec {
                name: r.get("name"),
                dimension: r.get::<_, i32>("dimension") as usize,
                metric: metric.parse().map_err(db)?,
                params: HnswParams {
                    m: r.get::<_, i32>("hnsw_m") as usize,
                    ef_construction: r.get::<_, i32>("hnsw_ef_construction") as usize,
                    ef_search: r.get::<_, i32>("hnsw_ef_search") as usize,
                    seed: r.get::<_, i64>("hnsw_seed") as u64,
                },
                embedder: r.get("embedder"),
            },
            version: r.get::<_, i64>("version") as u64,
            created_at: r.get::<_, DateTime<Utc>>("created_at"),
        })
    }

    fn row_to_chunk(r: &Row, with_embedding: bool) -> StoredChunk {
        let metadata = match r.get::<_, Value>("metadata") {
            Value::Object(m) => m,
            _ => Metadata::new(),
        };
        StoredChunk {
            doc_id: r.get("doc_id"),
            chunk_index: r.get::<_, i32>("chunk_index") as u32,
            title: r.get("title"),
            heading: r.get("heading"),
            text: r.get("text"),
            metadata,
            content_sha256: r.get("content_sha256"),
            embedding: with_embedding.then(|| r.get::<_, Vector>("embedding").to_vec()),
        }
    }
}

const COLLECTION_COLUMNS: &str = "id, name, dimension, metric, hnsw_m, hnsw_ef_construction, hnsw_ef_search, \
                                  hnsw_seed, embedder, version, created_at";

#[async_trait]
impl Store for PgStore {
    fn kind(&self) -> &'static str {
        "postgres"
    }

    async fn ping(&self) -> Result<(), StoreError> {
        within(PING_TIMEOUT, async {
            let c = self.pool.get().await.map_err(no_connection)?;
            c.simple_query("SELECT 1").await.map_err(pg)?;
            Ok(())
        })
        .await
    }

    async fn create_collection(&self, spec: &CollectionSpec) -> Result<CollectionRow, StoreError> {
        within(QUERY_TIMEOUT, async {
            let c = self.pool.get().await.map_err(no_connection)?;
            let sql = format!(
                "INSERT INTO collections (name, dimension, metric, hnsw_m, hnsw_ef_construction, hnsw_ef_search, hnsw_seed, embedder)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8) RETURNING {COLLECTION_COLUMNS}"
            );
            let res = c
                .query_one(
                    &sql,
                    &[
                        &spec.name,
                        &(spec.dimension as i32),
                        &spec.metric.to_string(),
                        &(spec.params.m as i32),
                        &(spec.params.ef_construction as i32),
                        &(spec.params.ef_search as i32),
                        &(spec.params.seed as i64),
                        &spec.embedder,
                    ],
                )
                .await;
            match res {
                Ok(row) => Self::row_to_collection(&row),
                Err(e) if e.code() == Some(&tokio_postgres::error::SqlState::UNIQUE_VIOLATION) => {
                    Err(StoreError::AlreadyExists(spec.name.clone()))
                }
                Err(e) => Err(pg(e)),
            }
        })
        .await
    }

    async fn list_collections(&self) -> Result<Vec<CollectionRow>, StoreError> {
        within(QUERY_TIMEOUT, async {
            let c = self.pool.get().await.map_err(no_connection)?;
            let rows = c
                .query(&format!("SELECT {COLLECTION_COLUMNS} FROM collections ORDER BY name"), &[])
                .await
                .map_err(pg)?;
            rows.iter().map(Self::row_to_collection).collect()
        })
        .await
    }

    async fn get_collection(&self, name: &str) -> Result<Option<CollectionRow>, StoreError> {
        within(QUERY_TIMEOUT, async {
            let c = self.pool.get().await.map_err(no_connection)?;
            let row = c
                .query_opt(&format!("SELECT {COLLECTION_COLUMNS} FROM collections WHERE name = $1"), &[&name])
                .await
                .map_err(pg)?;
            row.as_ref().map(Self::row_to_collection).transpose()
        })
        .await
    }

    async fn delete_collection(&self, name: &str) -> Result<bool, StoreError> {
        within(LOAD_TIMEOUT, async {
            let c = self.pool.get().await.map_err(no_connection)?;
            Ok(c.execute("DELETE FROM collections WHERE name = $1", &[&name]).await.map_err(pg)? > 0)
        })
        .await
    }

    async fn write(&self, collection: &str, id: i64, batch: &WriteBatch) -> Result<WriteOutcome, StoreError> {
        within(WRITE_TIMEOUT, async {
            let mut c = self.pool.get().await.map_err(no_connection)?;
            let tx = c.transaction().await.map_err(pg)?;
            // The server gives up the row lock of a writer that vanished in mid-transaction.
            tx.batch_execute("SET LOCAL idle_in_transaction_session_timeout = '60s'; SET LOCAL lock_timeout = '30s'")
                .await
                .map_err(pg)?;
            // The row lock orders concurrent writers to one collection, across replicas too,
            // so versions are assigned in commit order.
            let current: i64 = tx
                .query_opt("SELECT id FROM collections WHERE name = $1 FOR UPDATE", &[&collection])
                .await
                .map_err(pg)?
                .ok_or_else(|| StoreError::NotFound(collection.to_string()))?
                .get(0);
            if current != id {
                return Err(StoreError::Replaced(collection.to_string()));
            }
            let mut deleted = Vec::new();
            if !batch.deletes.is_empty() {
                let rows = tx
                    .query(
                        "DELETE FROM documents WHERE collection_id = $1 AND doc_id = ANY($2) RETURNING doc_id",
                        &[&id, &batch.deletes],
                    )
                    .await
                    .map_err(pg)?;
                let gone: std::collections::HashSet<String> = rows.iter().map(|r| r.get(0)).collect();
                deleted = batch.deletes.iter().filter(|d| gone.contains(*d)).cloned().collect();
            }
            // Only here, under the row lock, is it certain what a document replaces.
            let stored: HashMap<String, String> = if batch.upserts.is_empty() {
                HashMap::new()
            } else {
                let ids: Vec<&str> = batch.upserts.iter().map(|d| d.doc_id.as_str()).collect();
                tx.query(
                    "SELECT doc_id, content_sha256 FROM documents WHERE collection_id = $1 AND doc_id = ANY($2)",
                    &[&id, &ids],
                )
                .await
                .map_err(pg)?
                .iter()
                .map(|r| (r.get(0), r.get(1)))
                .collect()
            };
            let (same, changed): (Vec<&DocumentWrite>, Vec<&DocumentWrite>) =
                batch.upserts.iter().partition(|d| stored.get(&d.doc_id) == Some(&d.content_sha256));
            let unchanged: Vec<String> = same.into_iter().map(|d| d.doc_id.clone()).collect();
            if changed.is_empty() && deleted.is_empty() {
                // Nothing changed: keep the version so caches and replicas stay valid.
                let version: i64 =
                    tx.query_one("SELECT version FROM collections WHERE id = $1", &[&id]).await.map_err(pg)?.get(0);
                tx.commit().await.map_err(pg)?;
                return Ok(WriteOutcome { version: version as u64, deleted, unchanged });
            }
            let upsert_doc = tx
                .prepare(
                    "INSERT INTO documents (collection_id, doc_id, title, body, metadata, content_sha256)
                     VALUES ($1, $2, $3, $4, $5, $6)
                     ON CONFLICT (collection_id, doc_id) DO UPDATE SET
                       title = EXCLUDED.title, body = EXCLUDED.body, metadata = EXCLUDED.metadata,
                       content_sha256 = EXCLUDED.content_sha256, updated_at = now()",
                )
                .await
                .map_err(pg)?;
            let delete_chunks =
                tx.prepare("DELETE FROM chunks WHERE collection_id = $1 AND doc_id = $2").await.map_err(pg)?;
            let insert_chunk = tx
                .prepare(
                    "INSERT INTO chunks (collection_id, doc_id, chunk_index, heading, text, embedding)
                     VALUES ($1, $2, $3, $4, $5, $6)",
                )
                .await
                .map_err(pg)?;
            for doc in changed {
                let meta = Value::Object(doc.metadata.clone());
                tx.execute(&upsert_doc, &[&id, &doc.doc_id, &doc.title, &doc.body, &meta, &doc.content_sha256])
                    .await
                    .map_err(pg)?;
                tx.execute(&delete_chunks, &[&id, &doc.doc_id]).await.map_err(pg)?;
                // Pipelined: the driver sends every insert before waiting for the replies.
                let vectors: Vec<Vector> = doc.chunks.iter().map(|ch| Vector::from(ch.embedding.clone())).collect();
                let indexes: Vec<i32> = doc.chunks.iter().map(|ch| ch.chunk_index as i32).collect();
                let params: Vec<[&(dyn ToSql + Sync); 6]> = doc
                    .chunks
                    .iter()
                    .zip(vectors.iter())
                    .zip(indexes.iter())
                    .map(|((ch, v), ix)| -> [&(dyn ToSql + Sync); 6] {
                        [&id, &doc.doc_id, ix, &ch.heading, &ch.text, v]
                    })
                    .collect();
                let inserts = params.iter().map(|p| tx.execute(&insert_chunk, p));
                futures::future::try_join_all(inserts).await.map_err(pg)?;
            }
            let version: i64 = tx
                .query_one(
                    "UPDATE collections SET version = version + 1, updated_at = now() WHERE id = $1 RETURNING version",
                    &[&id],
                )
                .await
                .map_err(pg)?
                .get(0);
            tx.commit().await.map_err(pg)?;
            Ok(WriteOutcome { version: version as u64, deleted, unchanged })
        })
        .await
    }

    async fn load_chunks(&self, collection: &str, with_embeddings: bool) -> Result<Vec<StoredChunk>, StoreError> {
        within(LOAD_TIMEOUT, async {
            let c = self.pool.get().await.map_err(no_connection)?;
            let embedding = if with_embeddings { "ch.embedding" } else { "NULL::vector AS embedding" };
            let rows = c
                .query(
                    &format!(
                        "SELECT d.doc_id, ch.chunk_index, d.title, ch.heading, ch.text, d.metadata, d.content_sha256, {embedding}
                         FROM collections co
                         JOIN documents d ON d.collection_id = co.id
                         JOIN chunks ch ON ch.collection_id = d.collection_id AND ch.doc_id = d.doc_id
                         WHERE co.name = $1
                         ORDER BY d.doc_id, ch.chunk_index"
                    ),
                    &[&collection],
                )
                .await
                .map_err(pg)?;
            Ok(rows.iter().map(|r| Self::row_to_chunk(r, with_embeddings)).collect())
        })
        .await
    }

    async fn load_documents(&self, collection: &str, doc_ids: &[String]) -> Result<Vec<StoredChunk>, StoreError> {
        within(QUERY_TIMEOUT, async {
            let c = self.pool.get().await.map_err(no_connection)?;
            let rows = c
                .query(
                    "SELECT d.doc_id, ch.chunk_index, d.title, ch.heading, ch.text, d.metadata, d.content_sha256, ch.embedding
                     FROM collections co
                     JOIN documents d ON d.collection_id = co.id
                     JOIN chunks ch ON ch.collection_id = d.collection_id AND ch.doc_id = d.doc_id
                     WHERE co.name = $1 AND d.doc_id = ANY($2)
                     ORDER BY d.doc_id, ch.chunk_index",
                    &[&collection, &doc_ids],
                )
                .await
                .map_err(pg)?;
            Ok(rows.iter().map(|r| Self::row_to_chunk(r, true)).collect())
        })
        .await
    }

    async fn document_hashes(
        &self,
        collection: &str,
        doc_ids: Option<&[String]>,
    ) -> Result<HashMap<String, String>, StoreError> {
        within(QUERY_TIMEOUT, async {
            let c = self.pool.get().await.map_err(no_connection)?;
            let rows = c
                .query(
                    "SELECT d.doc_id, d.content_sha256
                     FROM collections co JOIN documents d ON d.collection_id = co.id
                     WHERE co.name = $1 AND ($2::text[] IS NULL OR d.doc_id = ANY($2))",
                    &[&collection, &doc_ids],
                )
                .await
                .map_err(pg)?;
            Ok(rows.iter().map(|r| (r.get(0), r.get(1))).collect())
        })
        .await
    }

    async fn save_snapshot(
        &self,
        id: i64,
        version: u64,
        node_count: usize,
        live_count: usize,
        data: &[u8],
    ) -> Result<(), StoreError> {
        within(LOAD_TIMEOUT, async {
            let c = self.pool.get().await.map_err(no_connection)?;
            c.execute(
                "INSERT INTO index_snapshots (collection_id, version, format_version, node_count, live_count, size_bytes, data)
                 SELECT id, $2, $3, $4, $5, $6, $7 FROM collections WHERE id = $1
                 ON CONFLICT (collection_id) DO UPDATE SET
                   version = EXCLUDED.version, format_version = EXCLUDED.format_version,
                   node_count = EXCLUDED.node_count, live_count = EXCLUDED.live_count,
                   size_bytes = EXCLUDED.size_bytes, data = EXCLUDED.data, created_at = now()
                 WHERE index_snapshots.version <= EXCLUDED.version",
                &[
                    &id,
                    &(version as i64),
                    &(crate::index::snapshot::FORMAT_VERSION as i32),
                    &(node_count as i32),
                    &(live_count as i32),
                    &(data.len() as i32),
                    &data,
                ],
            )
            .await
            .map_err(pg)?;
            Ok(())
        })
        .await
    }

    async fn load_snapshot(&self, collection: &str) -> Result<Option<SnapshotRow>, StoreError> {
        within(LOAD_TIMEOUT, async {
            let c = self.pool.get().await.map_err(no_connection)?;
            let row = c
                .query_opt(
                    "SELECT s.version, s.data FROM index_snapshots s JOIN collections c ON c.id = s.collection_id WHERE c.name = $1",
                    &[&collection],
                )
                .await
                .map_err(pg)?;
            Ok(row.map(|r| SnapshotRow { version: r.get::<_, i64>(0) as u64, data: r.get(1) }))
        })
        .await
    }

    async fn exact_search(
        &self,
        collection: &str,
        vector: &[f32],
        k: usize,
    ) -> Result<Option<Vec<ExactHit>>, StoreError> {
        within(QUERY_TIMEOUT, async {
            let Some(info) = self.get_collection(collection).await? else {
                return Err(StoreError::NotFound(collection.to_string()));
            };
            let op = match info.spec.metric {
                Metric::Cosine => "<=>",
                Metric::Dot => "<#>",
                Metric::L2 => "<->",
            };
            let c = self.pool.get().await.map_err(no_connection)?;
            let q = Vector::from(vector.to_vec());
            let rows = c
                .query(
                    &format!(
                        "SELECT doc_id, chunk_index, (embedding {op} $2)::float8 AS d FROM chunks
                         WHERE collection_id = $1 ORDER BY d, doc_id, chunk_index LIMIT $3"
                    ),
                    &[&info.id, &q, &(k as i64)],
                )
                .await
                .map_err(pg)?;
            Ok(Some(
                rows.iter()
                    .map(|r| ExactHit { doc_id: r.get(0), chunk_index: r.get::<_, i32>(1) as u32, distance: r.get(2) })
                    .collect(),
            ))
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn opts(url: &str, schema: Option<&str>) -> PgOptions {
        PgOptions { url: url.into(), schema: schema.map(str::to_string), pool_max: 4, ca_file: None }
    }

    #[test]
    fn sslmode_variants_parse() {
        for (url, mode) in [
            ("postgresql://u:p@h:5432/db", tokio_postgres::config::SslMode::Prefer),
            ("postgresql://u:p@h:5432/db?sslmode=disable", tokio_postgres::config::SslMode::Disable),
            ("postgresql://u:p@h:5432/db?sslmode=require", tokio_postgres::config::SslMode::Require),
            ("postgresql://u:p@h:5432/db?sslmode=verify-full", tokio_postgres::config::SslMode::Require),
            ("postgresql://u:p@h:5432/db?sslmode=verify-ca", tokio_postgres::config::SslMode::Require),
        ] {
            let cfg = parse_config(&opts(url, None)).unwrap();
            assert_eq!(cfg.get_ssl_mode(), mode, "{url}");
            assert_eq!(cfg.get_dbname(), Some("db"));
        }
    }

    #[test]
    fn failures_are_sorted_by_what_a_retry_can_do() {
        let kind = |code: &str| classify(code, String::new());
        for refused in ["22P05", "22021", "23502", "54000"] {
            assert!(matches!(kind(refused), StoreError::Rejected(_)), "{refused}");
            assert!(!kind(refused).is_transient());
        }
        for away in ["08006", "57P01", "57P03", "53300", "25006", "28P01", "42P01"] {
            assert!(matches!(kind(away), StoreError::Unavailable(_)), "{away}");
        }
        for unsure in ["40001", "55P03", "57014", ""] {
            assert!(matches!(kind(unsure), StoreError::Database(_)), "{unsure}");
        }
    }

    #[tokio::test]
    async fn a_store_that_never_answers_is_given_up() {
        let r = within(Duration::from_millis(10), std::future::pending::<Result<(), StoreError>>()).await;
        assert!(r.unwrap_err().is_transient());
    }

    #[test]
    fn schema_becomes_search_path_and_is_validated() {
        let cfg = parse_config(&opts("postgresql://u:p@h/db", Some("vse_test_1"))).unwrap();
        assert_eq!(cfg.get_options(), Some("-c search_path=vse_test_1,public"));
        assert!(parse_config(&opts("postgresql://u:p@h/db", Some("x; DROP"))).is_err());
        assert!(parse_config(&opts("not a url", None)).is_err());
    }

    #[test]
    fn tls_config_builds_and_rejects_missing_ca_file() {
        assert!(tls(None).is_ok());
        assert!(tls(Some("/nonexistent/ca.pem")).is_err());
    }
}

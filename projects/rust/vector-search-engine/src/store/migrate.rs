// Author: Animesh Kumar Dubey

//! A small migration runner for the numbered SQL files in `migrations/`.
//!
//! Files are compiled into the binary, applied in order, each in its own transaction,
//! and recorded in `schema_migrations` with their SHA-256; an applied file that was
//! edited afterwards is an error. A Postgres advisory lock serialises concurrent runs
//! (several replicas or an init container starting together).

use sha2::{Digest, Sha256};
use tokio_postgres::Client;

use super::StoreError;

/// One migration file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Migration {
    /// Number from the file name.
    pub version: i32,
    /// File name.
    pub name: &'static str,
    /// SQL text.
    pub sql: &'static str,
}

/// Every migration, in order.
pub const MIGRATIONS: &[Migration] = &[
    Migration {
        version: 1,
        name: "001_collections_documents_chunks.sql",
        sql: include_str!("../../migrations/001_collections_documents_chunks.sql"),
    },
    Migration {
        version: 2,
        name: "002_metadata_index.sql",
        sql: include_str!("../../migrations/002_metadata_index.sql"),
    },
];

/// Advisory lock key: the first 8 bytes of SHA-256("vector-search-engine migrations").
fn lock_key() -> i64 {
    let d = Sha256::digest(b"vector-search-engine migrations");
    i64::from_be_bytes([d[0], d[1], d[2], d[3], d[4], d[5], d[6], d[7]])
}

/// Hex SHA-256 of a migration's SQL.
pub fn checksum(sql: &str) -> String {
    hex::encode(Sha256::digest(sql.as_bytes()))
}

/// Checks the embedded list is numbered 1, 2, 3 ... with matching file names.
pub fn validate_list(list: &[Migration]) -> Result<(), StoreError> {
    for (i, m) in list.iter().enumerate() {
        let expected = i as i32 + 1;
        if m.version != expected || !m.name.starts_with(&format!("{expected:03}_")) || !m.name.ends_with(".sql") {
            return Err(StoreError::Migration(format!("migration {} is out of sequence", m.name)));
        }
    }
    Ok(())
}

/// Applies pending migrations; returns the names applied by this call.
pub async fn run(client: &mut Client) -> Result<Vec<&'static str>, StoreError> {
    validate_list(MIGRATIONS)?;
    let db = |e: tokio_postgres::Error| StoreError::Migration(e.to_string());
    client.execute("SELECT pg_advisory_lock($1)", &[&lock_key()]).await.map_err(db)?;
    let result = apply(client).await;
    let unlock = client.execute("SELECT pg_advisory_unlock($1)", &[&lock_key()]).await.map_err(db);
    let applied = result?;
    unlock?;
    Ok(applied)
}

async fn apply(client: &mut Client) -> Result<Vec<&'static str>, StoreError> {
    let db = |e: tokio_postgres::Error| StoreError::Migration(e.to_string());
    // The extension lives in public so every schema (tests use their own) sees the type.
    client
        .batch_execute(
            "CREATE EXTENSION IF NOT EXISTS vector WITH SCHEMA public;
             CREATE TABLE IF NOT EXISTS schema_migrations (
                 version    INTEGER PRIMARY KEY,
                 name       TEXT NOT NULL,
                 checksum   TEXT NOT NULL,
                 applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
             );",
        )
        .await
        .map_err(db)?;
    let rows = client
        .query("SELECT version, name, checksum FROM schema_migrations ORDER BY version", &[])
        .await
        .map_err(db)?;
    let mut applied_before = std::collections::HashMap::new();
    for r in rows {
        applied_before.insert(r.get::<_, i32>(0), (r.get::<_, String>(1), r.get::<_, String>(2)));
    }
    let mut applied = Vec::new();
    for m in MIGRATIONS {
        let sum = checksum(m.sql);
        if let Some((name, stored)) = applied_before.get(&m.version) {
            if *stored != sum {
                return Err(StoreError::Migration(format!(
                    "{name} was edited after it was applied (checksum {stored} in the database, {sum} in the binary)"
                )));
            }
            continue;
        }
        let tx = client.transaction().await.map_err(db)?;
        tx.batch_execute(m.sql).await.map_err(|e| StoreError::Migration(format!("{}: {e}", m.name)))?;
        tx.execute(
            "INSERT INTO schema_migrations (version, name, checksum) VALUES ($1, $2, $3)",
            &[&m.version, &m.name, &sum],
        )
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        applied.push(m.name);
    }
    if let Some(max) = applied_before.keys().max() {
        if *max as usize > MIGRATIONS.len() {
            return Err(StoreError::Migration(format!(
                "the database is at migration {max}, newer than this binary ({})",
                MIGRATIONS.len()
            )));
        }
    }
    Ok(applied)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn embedded_migrations_are_in_sequence() {
        validate_list(MIGRATIONS).unwrap();
        assert!(MIGRATIONS[0].sql.contains("CREATE TABLE collections"));
        let bad = [Migration { version: 2, name: "002_x.sql", sql: "" }];
        assert!(validate_list(&bad).is_err());
    }

    #[test]
    fn checksums_are_stable_hex() {
        assert_eq!(checksum("").len(), 64);
        assert_eq!(checksum("SELECT 1"), checksum("SELECT 1"));
        assert_ne!(checksum("SELECT 1"), checksum("SELECT 2"));
        assert_ne!(lock_key(), 0);
    }
}

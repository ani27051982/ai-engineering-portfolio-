// Author: Animesh Kumar Dubey

//! PostgreSQL: the decision table, the daily aggregates, and the queries behind the
//! admin API.

pub mod migrate;

use std::collections::BTreeMap;
use std::path::Path;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, NaiveDate, Utc};
use deadpool_postgres::{Manager, ManagerConfig, Pool, RecyclingMethod};
use tokio_postgres::Row;
use tokio_postgres::types::ToSql;
use uuid::Uuid;

use crate::decisions::{
    Bucket, Decision, DecisionPage, DecisionQuery, OutcomeCounts, PolicyCounts, Stats, StatsWindow, TenantCost,
};
use crate::guard::Outcome;

/// A database error; `retryable` is true for connection and server-side transient
/// failures, false for data the database refuses (constraint violations).
#[derive(Debug, Clone, thiserror::Error)]
#[error("{message}")]
pub struct StoreError {
    /// Text.
    pub message: String,
    /// Worth retrying.
    pub retryable: bool,
}

impl StoreError {
    fn new(message: impl Into<String>, retryable: bool) -> Self {
        Self { message: message.into(), retryable }
    }
}

fn db(e: impl std::fmt::Display) -> StoreError {
    StoreError::new(e.to_string(), true)
}

fn pg(e: tokio_postgres::Error) -> StoreError {
    // Class 22 (data exception) and 23 (integrity constraint violation) will fail again.
    let permanent = e.code().map(|c| c.code().starts_with("22") || c.code().starts_with("23")).unwrap_or(false);
    // The driver's own text is only "db error".
    let message = e.as_db_error().map_or_else(|| e.to_string(), ToString::to_string);
    StoreError::new(message, !permanent)
}

/// Connection settings.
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

/// Rewrites `sslmode=verify-ca` and `sslmode=verify-full` (libpq names the Rust driver
/// does not parse) to `require`. With rustls `require` always verifies the certificate
/// chain and the host name, so this is not a downgrade.
pub fn normalize_sslmode(url: &str) -> String {
    url.replace("sslmode=verify-full", "sslmode=require").replace("sslmode=verify-ca", "sslmode=require")
}

/// Parses a connection URL, applying the schema as the `search_path`.
pub fn parse_config(opts: &PgOptions) -> Result<tokio_postgres::Config, StoreError> {
    let mut cfg = tokio_postgres::Config::from_str(&normalize_sslmode(&opts.url))
        .map_err(|e| StoreError::new(format!("invalid DATABASE_URL: {e}"), false))?;
    if let Some(schema) = &opts.schema {
        if schema.is_empty() || !schema.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            return Err(StoreError::new(format!("invalid schema name {schema:?}"), false));
        }
        cfg.options(format!("-c search_path={schema}"));
    }
    if cfg.get_connect_timeout().is_none() {
        cfg.connect_timeout(Duration::from_secs(10));
    }
    // A server that vanishes without closing its connections is noticed within half a minute.
    cfg.keepalives_idle(Duration::from_secs(10));
    cfg.keepalives_interval(Duration::from_secs(5));
    cfg.keepalives_retries(3);
    cfg.tcp_user_timeout(Duration::from_secs(20));
    cfg.application_name("llm-guardrail-proxy");
    Ok(cfg)
}

fn tls(ca_file: Option<&str>) -> Result<tokio_postgres_rustls::MakeRustlsConnect, StoreError> {
    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    if let Some(path) = ca_file {
        let pem = std::fs::read(Path::new(path))
            .map_err(|e| StoreError::new(format!("reading DATABASE_CA_FILE {path}: {e}"), false))?;
        for cert in rustls_pemfile::certs(&mut pem.as_slice()) {
            let cert = cert.map_err(|e| StoreError::new(format!("parsing {path}: {e}"), false))?;
            roots.add(cert).map_err(|e| StoreError::new(format!("adding CA from {path}: {e}"), false))?;
        }
    }
    // ring keeps the image free of a C toolchain for aws-lc-rs.
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| StoreError::new(e.to_string(), false))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(tokio_postgres_rustls::MakeRustlsConnect::new(config))
}

/// The Postgres store.
#[derive(Clone)]
pub struct PgStore {
    pool: Pool,
    schema: Option<String>,
}

impl std::fmt::Debug for PgStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PgStore").field("pool_max", &self.pool.status().max_size).field("schema", &self.schema).finish()
    }
}

const COLUMNS: &str = "id, ts, tenant, key_id, route, model, policy_id, policy_version, outcome, reason, \
    input_findings, output_findings, injection_score, topics, input_tokens, output_tokens, tokens_estimated, \
    cost_usd, upstream, upstream_kind, fallback, attempts, latency_ms, upstream_ms, stream, status, prompt_sha256, \
    instance";

fn counts_json(m: &BTreeMap<String, u32>) -> serde_json::Value {
    serde_json::to_value(m).unwrap_or_default()
}

fn counts_from(v: serde_json::Value) -> BTreeMap<String, u32> {
    serde_json::from_value(v).unwrap_or_default()
}

fn row_to_decision(r: &Row) -> Decision {
    let outcome: String = r.get("outcome");
    Decision {
        schema_version: 1,
        id: r.get("id"),
        ts: r.get("ts"),
        tenant: r.get("tenant"),
        key_id: r.get("key_id"),
        route: r.get("route"),
        model: r.get("model"),
        policy_id: r.get("policy_id"),
        policy_version: r.get("policy_version"),
        outcome: Outcome::parse(&outcome).unwrap_or(Outcome::Error),
        reason: r.get("reason"),
        input_findings: counts_from(r.get("input_findings")),
        output_findings: counts_from(r.get("output_findings")),
        injection_score: r.get("injection_score"),
        topics: r.get("topics"),
        input_tokens: r.get::<_, i64>("input_tokens").max(0) as u64,
        output_tokens: r.get::<_, i64>("output_tokens").max(0) as u64,
        tokens_estimated: r.get("tokens_estimated"),
        cost_usd: r.get("cost_usd"),
        upstream: r.get("upstream"),
        upstream_kind: r.get("upstream_kind"),
        fallback: r.get("fallback"),
        attempts: r.get::<_, i32>("attempts").max(0) as u32,
        latency_ms: r.get::<_, i64>("latency_ms").max(0) as u64,
        upstream_ms: r.get::<_, Option<i64>>("upstream_ms").map(|v| v.max(0) as u64),
        stream: r.get("stream"),
        status: r.get::<_, i32>("status").clamp(0, 999) as u16,
        prompt_sha256: r.get("prompt_sha256"),
        instance: r.get("instance"),
    }
}

/// WHERE clause and parameters of a query.
fn where_clause(q: &DecisionQuery) -> (String, Vec<Box<dyn ToSql + Sync + Send>>) {
    let mut parts = Vec::new();
    let mut params: Vec<Box<dyn ToSql + Sync + Send>> = Vec::new();
    let mut add = |sql: &str, v: Box<dyn ToSql + Sync + Send>| {
        params.push(v);
        parts.push(format!("{sql} ${}", params.len()));
    };
    if let Some(t) = &q.tenant {
        add("tenant =", Box::new(t.clone()));
    }
    if let Some(p) = &q.policy {
        add("policy_id =", Box::new(p.clone()));
    }
    if let Some(o) = q.outcome {
        add("outcome =", Box::new(o.as_str().to_string()));
    }
    if let Some(r) = &q.reason {
        add("reason =", Box::new(r.clone()));
    }
    if let Some(s) = q.since {
        add("ts >=", Box::new(s));
    }
    if let Some(u) = q.until {
        add("ts <", Box::new(u));
    }
    let sql = if parts.is_empty() { String::new() } else { format!("WHERE {}", parts.join(" AND ")) };
    (sql, params)
}

impl PgStore {
    /// Creates the pool (connections open lazily).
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
            .map_err(|e| StoreError::new(e.to_string(), false))?;
        Ok(Self { pool, schema: opts.schema.clone() })
    }

    /// Applies pending migrations; returns the files applied.
    pub async fn migrate(&self) -> Result<Vec<&'static str>, StoreError> {
        let mut client = self.pool.get().await.map_err(db)?;
        if let Some(schema) = &self.schema {
            // Validated in `parse_config`: letters, digits and underscores only.
            client.batch_execute(&format!("CREATE SCHEMA IF NOT EXISTS \"{schema}\"")).await.map_err(pg)?;
        }
        migrate::run(&mut client).await
    }

    /// The pool, for tests and tools.
    pub fn pool(&self) -> &Pool {
        &self.pool
    }

    /// `SELECT 1`, for `/readyz`.
    pub async fn ping(&self) -> bool {
        match tokio::time::timeout(Duration::from_secs(2), self.pool.get()).await {
            Ok(Ok(c)) => {
                let query = c.query_one("SELECT 1", &[]);
                matches!(tokio::time::timeout(Duration::from_secs(2), query).await, Ok(Ok(_)))
            }
            _ => false,
        }
    }

    /// Inserts a decision and, if it is new, adds it to the day's aggregate, in one
    /// transaction. Returns false for a decision already stored (a redelivery).
    pub async fn insert_decision(&self, d: &Decision) -> Result<bool, StoreError> {
        // Repeating it after a timeout is safe: a decision is stored once.
        tokio::time::timeout(Duration::from_secs(30), self.insert(d))
            .await
            .unwrap_or_else(|_| Err(StoreError::new("the database did not answer within 30 s", true)))
    }

    async fn insert(&self, d: &Decision) -> Result<bool, StoreError> {
        let mut client = self.pool.get().await.map_err(db)?;
        let tx = client.transaction().await.map_err(pg)?;
        let input = counts_json(&d.input_findings);
        let output = counts_json(&d.output_findings);
        let input_tokens = d.input_tokens.min(i64::MAX as u64) as i64;
        let output_tokens = d.output_tokens.min(i64::MAX as u64) as i64;
        let attempts = d.attempts.min(i32::MAX as u32) as i32;
        let latency = d.latency_ms.min(i64::MAX as u64) as i64;
        let upstream_ms = d.upstream_ms.map(|v| v.min(i64::MAX as u64) as i64);
        let status = i32::from(d.status);
        let outcome = d.outcome.as_str();
        let sql = format!(
            "INSERT INTO decisions ({COLUMNS}) VALUES \
             ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24,$25,$26,$27,$28) \
             ON CONFLICT (id) DO NOTHING"
        );
        let inserted = tx
            .execute(
                &sql,
                &[
                    &d.id,
                    &d.ts,
                    &d.tenant,
                    &d.key_id,
                    &d.route,
                    &d.model,
                    &d.policy_id,
                    &d.policy_version,
                    &outcome,
                    &d.reason,
                    &input,
                    &output,
                    &d.injection_score,
                    &d.topics,
                    &input_tokens,
                    &output_tokens,
                    &d.tokens_estimated,
                    &d.cost_usd,
                    &d.upstream,
                    &d.upstream_kind,
                    &d.fallback,
                    &attempts,
                    &latency,
                    &upstream_ms,
                    &d.stream,
                    &status,
                    &d.prompt_sha256,
                    &d.instance,
                ],
            )
            .await
            .map_err(pg)?;
        if inserted == 1 {
            let day: NaiveDate = d.ts.date_naive();
            tx.execute(
                "INSERT INTO decision_daily (day, tenant, policy_id, outcome, requests, input_tokens, output_tokens, \
                 cost_usd, latency_ms_sum) VALUES ($1, $2, $3, $4, 1, $5, $6, $7, $8) \
                 ON CONFLICT (day, tenant, policy_id, outcome) DO UPDATE SET \
                   requests = decision_daily.requests + 1, \
                   input_tokens = decision_daily.input_tokens + EXCLUDED.input_tokens, \
                   output_tokens = decision_daily.output_tokens + EXCLUDED.output_tokens, \
                   cost_usd = decision_daily.cost_usd + EXCLUDED.cost_usd, \
                   latency_ms_sum = decision_daily.latency_ms_sum + EXCLUDED.latency_ms_sum, \
                   updated_at = now()",
                &[&day, &d.tenant, &d.policy_id, &outcome, &input_tokens, &output_tokens, &d.cost_usd, &latency],
            )
            .await
            .map_err(pg)?;
        }
        tx.commit().await.map_err(pg)?;
        Ok(inserted == 1)
    }

    /// A page of decisions, newest first.
    pub async fn query(&self, q: &DecisionQuery) -> Result<DecisionPage, StoreError> {
        let client = self.pool.get().await.map_err(db)?;
        let (wh, params) = where_clause(q);
        let refs: Vec<&(dyn ToSql + Sync)> = params.iter().map(|p| p.as_ref() as &(dyn ToSql + Sync)).collect();
        let total: i64 =
            client.query_one(&format!("SELECT count(*) FROM decisions {wh}"), &refs).await.map_err(pg)?.get(0);
        let sql = format!(
            "SELECT {COLUMNS} FROM decisions {wh} ORDER BY ts DESC, id LIMIT {} OFFSET {}",
            q.page(),
            q.offset.unwrap_or(0).min(1_000_000)
        );
        let rows = client.query(&sql, &refs).await.map_err(pg)?;
        Ok(DecisionPage {
            items: rows.iter().map(row_to_decision).collect(),
            total: total.max(0) as u64,
            source: "postgres",
        })
    }

    /// One decision.
    pub async fn get(&self, id: Uuid) -> Result<Option<Decision>, StoreError> {
        let client = self.pool.get().await.map_err(db)?;
        let row =
            client.query_opt(&format!("SELECT {COLUMNS} FROM decisions WHERE id = $1"), &[&id]).await.map_err(pg)?;
        Ok(row.as_ref().map(row_to_decision))
    }

    /// Aggregates for the dashboard.
    pub async fn stats(&self, w: StatsWindow, tenant: Option<&str>) -> Result<Stats, StoreError> {
        let client = self.pool.get().await.map_err(db)?;
        let secs = w.bucket.num_seconds().max(1) as f64;
        let tenant = tenant.map(str::to_string);
        let rows = client
            .query(
                "SELECT to_timestamp(floor((extract(epoch FROM ts)::float8 - extract(epoch FROM $1::timestamptz)::float8) / $3::float8) \
                        * $3::float8 + extract(epoch FROM $1::timestamptz)::float8) AS bucket, outcome, count(*) \
                 FROM decisions WHERE ts >= $1 AND ts < $2 AND ($4::text IS NULL OR tenant = $4) \
                 GROUP BY 1, 2",
                &[&w.since, &w.until, &secs, &tenant],
            )
            .await
            .map_err(pg)?;
        let mut buckets: BTreeMap<DateTime<Utc>, OutcomeCounts> =
            w.starts().into_iter().map(|s| (s, OutcomeCounts::default())).collect();
        let mut totals = OutcomeCounts::default();
        for r in &rows {
            let start: DateTime<Utc> = r.get(0);
            let o = Outcome::parse(r.get::<_, &str>(1)).unwrap_or(Outcome::Error);
            let n = r.get::<_, i64>(2).max(0) as u64;
            buckets.entry(w.bucket_of(start)).or_default().add(o, n);
            totals.add(o, n);
        }
        let rows = client
            .query(
                "SELECT policy_id, outcome, count(*) FROM decisions \
                 WHERE ts >= $1 AND ts < $2 AND ($3::text IS NULL OR tenant = $3) GROUP BY 1, 2 ORDER BY 1",
                &[&w.since, &w.until, &tenant],
            )
            .await
            .map_err(pg)?;
        let mut by_policy: BTreeMap<String, OutcomeCounts> = BTreeMap::new();
        for r in &rows {
            let o = Outcome::parse(r.get::<_, &str>(1)).unwrap_or(Outcome::Error);
            by_policy.entry(r.get(0)).or_default().add(o, r.get::<_, i64>(2).max(0) as u64);
        }
        let rows = client
            .query(
                "SELECT tenant, count(*), coalesce(sum(input_tokens), 0)::bigint, coalesce(sum(output_tokens), 0)::bigint, \
                        coalesce(sum(cost_usd), 0)::float8 \
                 FROM decisions WHERE ts >= $1 AND ts < $2 AND ($3::text IS NULL OR tenant = $3) \
                 GROUP BY 1 ORDER BY 5 DESC, 1",
                &[&w.since, &w.until, &tenant],
            )
            .await
            .map_err(pg)?;
        let cost_by_tenant = rows
            .iter()
            .map(|r| TenantCost {
                tenant: r.get(0),
                requests: r.get::<_, i64>(1).max(0) as u64,
                input_tokens: r.get::<_, i64>(2).max(0) as u64,
                output_tokens: r.get::<_, i64>(3).max(0) as u64,
                cost_usd: r.get(4),
            })
            .collect();
        let rows = client
            .query(
                "SELECT reason, count(*) FROM decisions \
                 WHERE ts >= $1 AND ts < $2 AND reason IS NOT NULL AND ($3::text IS NULL OR tenant = $3) GROUP BY 1",
                &[&w.since, &w.until, &tenant],
            )
            .await
            .map_err(pg)?;
        let reasons = rows.iter().map(|r| (r.get::<_, String>(0), r.get::<_, i64>(1).max(0) as u64)).collect();
        let lat = client
            .query_one(
                "SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY latency_ms), \
                        percentile_disc(0.99) WITHIN GROUP (ORDER BY latency_ms) \
                 FROM decisions WHERE ts >= $1 AND ts < $2 AND ($3::text IS NULL OR tenant = $3)",
                &[&w.since, &w.until, &tenant],
            )
            .await
            .map_err(pg)?;
        Ok(Stats {
            since: w.since,
            until: w.until,
            bucket_secs: w.bucket.num_seconds(),
            buckets: buckets.into_iter().map(|(start, counts)| Bucket { start, counts }).collect(),
            by_policy: by_policy.into_iter().map(|(policy_id, counts)| PolicyCounts { policy_id, counts }).collect(),
            cost_by_tenant,
            reasons,
            totals,
            latency_p50_ms: lat.get::<_, Option<i64>>(0).map(|v| v.max(0) as u64),
            latency_p99_ms: lat.get::<_, Option<i64>>(1).map(|v| v.max(0) as u64),
            source: "postgres",
        })
    }

    /// Daily aggregate rows of the last `days` days.
    pub async fn daily(&self, days: i64, tenant: Option<&str>) -> Result<Vec<serde_json::Value>, StoreError> {
        let client = self.pool.get().await.map_err(db)?;
        let since = (Utc::now() - chrono::Duration::days(days.clamp(1, 400))).date_naive();
        let tenant = tenant.map(str::to_string);
        let rows = client
            .query(
                "SELECT day, tenant, policy_id, outcome, requests, input_tokens, output_tokens, cost_usd \
                 FROM decision_daily WHERE day >= $1 AND ($2::text IS NULL OR tenant = $2) \
                 ORDER BY day DESC, tenant, policy_id, outcome",
                &[&since, &tenant],
            )
            .await
            .map_err(pg)?;
        Ok(rows
            .iter()
            .map(|r| {
                serde_json::json!({
                    "day": r.get::<_, NaiveDate>(0).to_string(),
                    "tenant": r.get::<_, String>(1),
                    "policy_id": r.get::<_, String>(2),
                    "outcome": r.get::<_, String>(3),
                    "requests": r.get::<_, i64>(4),
                    "input_tokens": r.get::<_, i64>(5),
                    "output_tokens": r.get::<_, i64>(6),
                    "cost_usd": r.get::<_, f64>(7),
                })
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sslmode_and_schema() {
        assert_eq!(normalize_sslmode("postgres://h/db?sslmode=verify-full"), "postgres://h/db?sslmode=require");
        let ok = PgOptions {
            url: "postgresql://u:p@localhost/db".into(),
            schema: Some("t_1".into()),
            pool_max: 1,
            ca_file: None,
        };
        assert!(parse_config(&ok).is_ok());
        let bad = PgOptions { schema: Some("x; drop".into()), ..ok.clone() };
        assert!(parse_config(&bad).is_err());
        assert!(PgStore::connect(&ok).is_ok(), "the pool connects lazily");
    }

    #[test]
    fn where_clause_numbers_parameters() {
        let q = DecisionQuery {
            tenant: Some("acme".into()),
            outcome: Some(Outcome::Blocked),
            reason: Some("pii_blocked".into()),
            ..Default::default()
        };
        let (sql, params) = where_clause(&q);
        assert_eq!(sql, "WHERE tenant = $1 AND outcome = $2 AND reason = $3");
        assert_eq!(params.len(), 3);
        assert_eq!(where_clause(&DecisionQuery::default()).0, "");
    }
}

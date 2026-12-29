// Author: Animesh Kumar Dubey

//! The admin API under `/admin`, for operators and the dashboard. It needs
//! `Authorization: Bearer $GUARD_ADMIN_KEY`; with no key configured it is off unless
//! `GUARD_ALLOW_ANONYMOUS_ADMIN=true` (local development only).
//!
//! * `GET  /admin/info`: backends and versions.
//! * `GET  /admin/policies`, `POST /admin/policies/reload`.
//! * `POST /admin/dry-run`: findings and redacted text for a prompt, no upstream call.
//! * `GET  /admin/decisions`, `GET /admin/decisions/{id}`: the decision log.
//! * `GET  /admin/stats`: outcomes over time, by policy, cost by tenant.
//! * `GET  /admin/daily`: the daily aggregates (Postgres).
//! * `GET  /admin/budgets`: usage against each tenant's budget.
//! * `GET  /admin/upstreams`: availability and breaker state.

use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, Query, Request, State};
use axum::http::{StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use chrono::Utc;
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tracing::warn;
use uuid::Uuid;

use crate::app::AppState;
use crate::decisions::{DecisionQuery, StatsWindow};
use crate::guard;

fn err(status: StatusCode, message: impl Into<String>) -> Response {
    (status, Json(json!({"error": message.into()}))).into_response()
}

/// Constant-time comparison of two secrets (through their digests).
fn same_secret(a: &str, b: &str) -> bool {
    let (x, y) = (Sha256::digest(a.as_bytes()), Sha256::digest(b.as_bytes()));
    x.iter().zip(y.iter()).fold(0u8, |acc, (p, q)| acc | (p ^ q)) == 0
}

/// Checks the admin key.
pub async fn require_admin(State(state): State<Arc<AppState>>, req: Request, next: Next) -> Response {
    match &state.config.admin_key {
        Some(key) => {
            let given = req
                .headers()
                .get(header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.strip_prefix("Bearer "))
                .unwrap_or("");
            if !same_secret(given, key) {
                return err(StatusCode::UNAUTHORIZED, "admin key required (Authorization: Bearer)");
            }
        }
        None if state.config.allow_anonymous_admin => {}
        None => return err(StatusCode::FORBIDDEN, "the admin API is off: set GUARD_ADMIN_KEY"),
    }
    next.run(req).await
}

/// The admin routes (the caller adds the auth layer).
pub fn routes() -> axum::Router<Arc<AppState>> {
    axum::Router::new()
        .route("/admin/info", get(info))
        .route("/admin/policies", get(policies))
        .route("/admin/policies/reload", post(reload))
        .route("/admin/dry-run", post(dry_run))
        .route("/admin/decisions", get(decisions))
        .route("/admin/decisions/{id}", get(decision))
        .route("/admin/stats", get(stats))
        .route("/admin/daily", get(daily))
        .route("/admin/budgets", get(budgets))
        .route("/admin/upstreams", get(upstreams))
}

async fn info(State(state): State<Arc<AppState>>) -> Json<Value> {
    let set = state.policies.current();
    Json(json!({
        "service": "llm-guardrail-proxy",
        "version": env!("CARGO_PKG_VERSION"),
        "instance": state.config.instance_id,
        "policy_version": set.version,
        "policy_source": set.source,
        "decisions_sink": state.recorder.sink_kind(),
        "decisions_store": if state.store.is_some() { "postgres" } else { "memory" },
        "limits": state.limits.backend(),
        "injection_model": state.injection.training.get("model_id").cloned().unwrap_or(Value::Null),
        "stream_holdback_bytes": state.config.stream_holdback,
    }))
}

async fn policies(State(state): State<Arc<AppState>>) -> Json<Value> {
    let set = state.policies.current();
    let tenants: Vec<Value> = set
        .file
        .tenants
        .iter()
        .map(|t| {
            json!({"id": t.id, "policy": t.policy, "description": t.description, "rate_limit": t.rate_limit,
                   "budget": t.budget, "api_keys": t.api_keys_sha256.len()})
        })
        .collect();
    Json(json!({
        "version": set.version,
        "loaded_at": set.loaded_at,
        "source": set.source,
        "last_error": state.policies.last_error(),
        "policies": set.file.policies,
        "topics": set.file.topics,
        "pricing": set.file.pricing,
        "tenants": tenants,
        "upstreams": state.registry.status(),
    }))
}

async fn reload(State(state): State<Arc<AppState>>) -> Response {
    match state.policies.reload() {
        Ok(r) => {
            state.metrics.policy_reloads.with_label_values(&["ok"]).inc();
            state.ensure_synced(&state.policies.current());
            Json(json!({"version": r.version, "changed": r.changed})).into_response()
        }
        Err(e) => {
            state.metrics.policy_reloads.with_label_values(&["error"]).inc();
            err(StatusCode::UNPROCESSABLE_ENTITY, format!("reload failed, previous version kept: {}", e.0))
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct DryRunRequest {
    text: String,
    policy: Option<String>,
    tenant: Option<String>,
}

async fn dry_run(State(state): State<Arc<AppState>>, Json(req): Json<DryRunRequest>) -> Response {
    if req.text.len() > 256 * 1024 {
        return err(StatusCode::PAYLOAD_TOO_LARGE, "text is limited to 256 KiB");
    }
    let set = state.policies.current();
    let policy = match (&req.policy, &req.tenant) {
        (Some(p), _) => set.policy(p),
        (None, Some(t)) => set.resolve_tenant(t).map(|r| r.policy),
        (None, None) => set.file.policies.first().and_then(|p| set.policy(&p.id)),
    };
    let Some(policy) = policy else {
        return err(StatusCode::NOT_FOUND, "unknown policy or tenant");
    };
    let r = guard::dry_run(&policy, state.injection, &req.text);
    Json(json!({"policy": policy.spec.id, "policy_version": set.version, "result": r})).into_response()
}

async fn decisions(State(state): State<Arc<AppState>>, Query(q): Query<DecisionQuery>) -> Response {
    if let Some(store) = &state.store {
        match store.query(&q).await {
            Ok(page) => return Json(page).into_response(),
            Err(e) => warn!(error = %e, "decision query failed; answering from memory"),
        }
    }
    Json(state.recorder.memory().query(&q)).into_response()
}

async fn decision(State(state): State<Arc<AppState>>, Path(id): Path<Uuid>) -> Response {
    if let Some(store) = &state.store {
        match store.get(id).await {
            Ok(Some(d)) => return Json(d).into_response(),
            Ok(None) => {}
            Err(e) => warn!(error = %e, "decision lookup failed; answering from memory"),
        }
    }
    match state.recorder.memory().get(id) {
        Some(d) => Json(d).into_response(),
        None => err(StatusCode::NOT_FOUND, "no such decision"),
    }
}

#[derive(Debug, Deserialize)]
struct StatsQuery {
    hours: Option<i64>,
    tenant: Option<String>,
}

async fn stats(State(state): State<Arc<AppState>>, Query(q): Query<StatsQuery>) -> Response {
    let w = StatsWindow::last_hours(Utc::now(), q.hours.unwrap_or(24));
    if let Some(store) = &state.store {
        match store.stats(w, q.tenant.as_deref()).await {
            Ok(s) => return Json(s).into_response(),
            Err(e) => warn!(error = %e, "stats query failed; answering from memory"),
        }
    }
    Json(state.recorder.memory().stats(w, q.tenant.as_deref())).into_response()
}

#[derive(Debug, Deserialize)]
struct DailyQuery {
    days: Option<i64>,
    tenant: Option<String>,
}

async fn daily(State(state): State<Arc<AppState>>, Query(q): Query<DailyQuery>) -> Response {
    let Some(store) = &state.store else {
        return Json(json!({"items": [], "source": "memory"})).into_response();
    };
    match store.daily(q.days.unwrap_or(30), q.tenant.as_deref()).await {
        Ok(items) => Json(json!({"items": items, "source": "postgres"})).into_response(),
        Err(e) => err(StatusCode::SERVICE_UNAVAILABLE, e.message),
    }
}

async fn budgets(State(state): State<Arc<AppState>>) -> Json<Value> {
    let set = state.policies.current();
    let now = Utc::now();
    let mut items = Vec::new();
    // One answer from this replica's own count is enough to say so.
    let mut backend = state.limits.backend();
    for t in set.tenants() {
        let u = state.limits.usage(&t.id, &t.budget, now).await;
        if u.backend == "memory" {
            backend = "memory";
        }
        items.push(json!({
            "tenant": t.id,
            "policy": t.policy,
            "rate_limit": t.rate_limit,
            "usage": u,
            "day_ratio": if u.day_limit > 0 { u.day_used as f64 / u.day_limit as f64 } else { 0.0 },
            "month_ratio": if u.month_limit > 0 { u.month_used as f64 / u.month_limit as f64 } else { 0.0 },
        }));
    }
    Json(json!({"items": items, "backend": backend, "as_of": now}))
}

async fn upstreams(State(state): State<Arc<AppState>>) -> Json<Value> {
    Json(json!({"items": state.registry.status()}))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn secrets_compare_whole() {
        assert!(same_secret("abc", "abc"));
        assert!(!same_secret("abc", "abd"));
        assert!(!same_secret("", "abc"));
    }
}

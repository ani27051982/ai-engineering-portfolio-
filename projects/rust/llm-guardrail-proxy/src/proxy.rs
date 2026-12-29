// Author: Animesh Kumar Dubey

//! The proxied routes: `POST /v1/chat/completions` (OpenAI) and `POST /v1/messages`
//! (Anthropic).
//!
//! Per request: authenticate the key and resolve its tenant and policy, take one
//! request from the tenant's rate limit, check and rewrite the prompt, reserve the
//! token budget, call the policy's upstreams (retries, breakers, fallback), check the
//! reply (streamed through the sliding-window scanner, or whole with the optional JSON
//! Schema check and one repair call), settle the budget to the tokens used, and record
//! the decision. All of this runs in a task of its own, so a caller that hangs up does not
//! leave a request without a decision or a reservation without a correction, and neither does
//! a panic. From the moment its body has arrived it has `REQUEST_TIMEOUT_SECS` to answer.
//! Prompts are never logged unless `GUARD_LOG_PROMPTS` is set; logs and decisions carry the
//! prompt's SHA-256 only.

use std::collections::BTreeMap;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use axum::body::{Body, Bytes};
use axum::extract::{FromRequest, Request, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use chrono::{DurationRound, Utc};
use futures::{FutureExt, StreamExt};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::mpsc;
use tracing::{Instrument, error, info, warn};
use uuid::Uuid;

use crate::app::AppState;
use crate::decisions::Decision;
use crate::guard::{self, FindingRecord, InputReport, Outcome, count_by_kind};
use crate::policy::{self, CompiledPolicy, PolicySet, Resolved};
use crate::protocol::{self, Protocol, Usage};
use crate::redact::{Action, Vault};
use crate::stream::relay::StreamRelay;
use crate::stream::sse::SseParser;
use crate::tokens;
use crate::upstream::standin::REPAIR_MARKER;
use crate::upstream::{CallInfo, RouteError, TimeLimit, UpstreamReply};

/// `POST /v1/chat/completions`.
pub async fn chat_completions(State(state): State<Arc<AppState>>, request: Request) -> Response {
    enter(state, Protocol::ChatCompletions, request).await
}

/// `POST /v1/messages`.
pub async fn messages(State(state): State<Arc<AppState>>, request: Request) -> Response {
    enter(state, Protocol::Messages, request).await
}

/// Tells the request's task that nobody waits for the answer any more: set when the
/// connection's future is dropped before the task has finished.
struct Hangup {
    gone: Arc<AtomicBool>,
    answered: bool,
}

impl Drop for Hangup {
    fn drop(&mut self) {
        if !self.answered {
            self.gone.store(true, Ordering::Release);
        }
    }
}

/// Reads the body and runs the request in its own task.
async fn enter(state: Arc<AppState>, protocol: Protocol, request: Request) -> Response {
    let headers = request.headers().clone();
    let body = match tokio::time::timeout(state.config.request_timeout, Bytes::from_request(request, &())).await {
        Ok(Ok(body)) => body,
        Ok(Err(rejection)) => return rejection.into_response(),
        Err(_) => {
            let body =
                protocol::error_body(protocol, 408, "request_timeout", "the request body did not arrive in time");
            return json_response(408, &body, &[]);
        }
    };
    let gone = Arc::new(AtomicBool::new(false));
    let mut hangup = Hangup { gone: gone.clone(), answered: false };
    let task = tokio::spawn(handle(state, protocol, headers, body, gone).in_current_span());
    let answer = task.await;
    hangup.answered = true;
    answer.unwrap_or_else(|e| {
        error!(error = %e, "request task failed");
        json_response(500, &protocol::error_body(protocol, 500, "internal_error", "internal error"), &[])
    })
}

/// The caller's key: `Authorization: Bearer <key>` or `x-api-key: <key>`.
pub fn api_key(headers: &HeaderMap) -> Option<&str> {
    if let Some(v) = headers.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok()) {
        if let Some(k) = v.strip_prefix("Bearer ").or_else(|| v.strip_prefix("bearer ")) {
            return Some(k.trim()).filter(|k| !k.is_empty());
        }
    }
    headers.get("x-api-key").and_then(|v| v.to_str().ok()).map(str::trim).filter(|k| !k.is_empty())
}

/// SHA-256 of the prompt: every request text in order, each prefixed by its role.
pub fn prompt_digest(protocol: Protocol, body: &mut Value) -> String {
    let mut h = Sha256::new();
    protocol::for_each_request_text(protocol, body, &mut |role, t| {
        h.update(format!("{role:?}").as_bytes());
        h.update([0]);
        h.update(t.as_bytes());
        h.update([0]);
    });
    hex::encode(h.finalize())
}

/// Adds the policy's JSON Schema to a request: OpenAI `response_format`, or a
/// `<json-schema>` block in the Anthropic system prompt.
pub fn add_schema(protocol: Protocol, body: &mut Value, policy_id: &str, schema: &Value) {
    match protocol {
        Protocol::ChatCompletions => {
            if body.get("response_format").is_none() {
                body["response_format"] = json!({
                    "type": "json_schema",
                    "json_schema": {"name": format!("guard_{}", policy_id.replace('-', "_")), "schema": schema}
                });
            }
        }
        Protocol::Messages => {
            let block = format!(
                "Reply with only a JSON value that matches this JSON Schema, with no other text: <json-schema>{schema}</json-schema>"
            );
            match body.get_mut("system") {
                Some(Value::String(s)) => {
                    s.push_str("\n\n");
                    s.push_str(&block);
                }
                Some(Value::Array(parts)) => parts.push(json!({"type": "text", "text": block})),
                _ => body["system"] = json!(block),
            }
        }
    }
}

/// The request for the repair call: the original conversation, the invalid reply, and
/// a user turn naming the validation errors.
pub fn repair_request(protocol: Protocol, body: &Value, bad_reply: &str, errors: &str) -> Value {
    let mut b = body.clone();
    let note = format!(
        "Your previous reply {REPAIR_MARKER} ({errors}). Reply again with only the corrected JSON value, nothing else."
    );
    if let Some(Value::Array(msgs)) = b.get_mut("messages") {
        msgs.push(json!({"role": "assistant", "content": bad_reply}));
        msgs.push(json!({"role": "user", "content": note}));
    }
    if protocol == Protocol::ChatCompletions {
        b["stream"] = json!(false);
    }
    b
}

/// What is known about a request while it is handled, turned into a [`Decision`] at
/// the end.
struct Trace {
    state: Arc<AppState>,
    id: Uuid,
    started: Instant,
    ts: chrono::DateTime<Utc>,
    protocol: Protocol,
    tenant: String,
    key_id: String,
    model: Option<String>,
    policy_id: String,
    policy_version: String,
    input: Option<InputReport>,
    output_findings: Vec<FindingRecord>,
    prompt_sha256: String,
    stream: bool,
    call: Option<CallInfo>,
    held: Option<Held>,
    /// Input and output tokens, whether they are estimated, and their cost, as far as known.
    spent: (u64, u64, bool, f64),
}

impl Drop for Trace {
    /// A panic in the request's task must not leave it without a decision and the
    /// tenant with a reservation that nobody corrects.
    fn drop(&mut self) {
        if !std::thread::panicking() {
            return;
        }
        let (input, output, estimated, cost) = self.spent;
        let state = self.state.clone();
        finish(
            &state,
            self.decision(&state, Outcome::Error, Some("internal_error"), 500, (input, output, estimated), cost),
        );
        if let (Some(held), Ok(runtime)) = (self.held.take(), tokio::runtime::Handle::try_current()) {
            runtime.spawn(async move { held.settle(&state, input.saturating_add(output)).await });
        }
    }
}

impl Trace {
    /// Corrects the budget reservation to the tokens used.
    async fn settle(&mut self, used: u64) {
        if let Some(held) = self.held.take() {
            held.settle(&self.state, used).await;
        }
    }

    fn decision(
        &self,
        state: &AppState,
        outcome: Outcome,
        reason: Option<&str>,
        status: u16,
        tokens_used: (u64, u64, bool),
        cost_usd: f64,
    ) -> Decision {
        let input = self.input.as_ref();
        Decision {
            schema_version: 1,
            id: self.id,
            ts: self.ts,
            tenant: self.tenant.clone(),
            key_id: self.key_id.clone(),
            route: self.protocol.as_str().to_string(),
            model: self.model.clone(),
            policy_id: self.policy_id.clone(),
            policy_version: self.policy_version.clone(),
            outcome,
            reason: reason.map(str::to_string),
            input_findings: input.map(InputReport::counts).unwrap_or_default(),
            output_findings: count_by_kind(self.output_findings.iter().map(|f| f.kind)),
            injection_score: input.and_then(|i| i.injection.as_ref()).map(|s| s.score),
            topics: input.map(|i| i.topics.iter().map(|t| t.topic.clone()).collect()).unwrap_or_default(),
            input_tokens: tokens_used.0,
            output_tokens: tokens_used.1,
            tokens_estimated: tokens_used.2,
            cost_usd,
            upstream: self.call.as_ref().map(|c| c.upstream.clone()).filter(|u| !u.is_empty()),
            upstream_kind: self.call.as_ref().map(|c| c.kind.to_string()).filter(|k| !k.is_empty()),
            fallback: self.call.as_ref().is_some_and(|c| c.fallback),
            attempts: self.call.as_ref().map_or(0, |c| c.attempts),
            latency_ms: self.started.elapsed().as_millis() as u64,
            upstream_ms: self.call.as_ref().map(|c| c.upstream_ms.round() as u64),
            stream: self.stream,
            status,
            prompt_sha256: self.prompt_sha256.clone(),
            instance: state.config.instance_id.clone(),
        }
    }
}

fn finish(state: &AppState, d: Decision) {
    let m = &state.metrics;
    m.requests
        .with_label_values(&[d.route.as_str(), d.tenant.as_str(), d.policy_id.as_str(), d.outcome.as_str()])
        .inc();
    if let Some(r) = &d.reason {
        if d.outcome == Outcome::Blocked {
            m.blocks.with_label_values(&[d.route.as_str(), r.as_str()]).inc();
        }
    }
    m.latency
        .with_label_values(&[d.route.as_str(), if d.stream { "true" } else { "false" }])
        .observe(d.latency_ms as f64);
    m.tokens.with_label_values(&[&d.tenant, "input"]).inc_by(d.input_tokens);
    m.tokens.with_label_values(&[&d.tenant, "output"]).inc_by(d.output_tokens);
    if d.fallback {
        m.fallbacks.inc();
    }
    info!(decision = %d.id, tenant = %d.tenant, policy = %d.policy_id, outcome = d.outcome.as_str(),
          reason = d.reason.as_deref().unwrap_or(""), status = d.status, latency_ms = d.latency_ms,
          input_tokens = d.input_tokens, output_tokens = d.output_tokens, upstream = d.upstream.as_deref().unwrap_or(""),
          prompt_sha256 = %d.prompt_sha256, "decision");
    state.recorder.record(d);
}

fn count_findings(state: &AppState, side: &str, findings: &[FindingRecord]) {
    for f in findings {
        state.metrics.findings.with_label_values(&[side, f.kind.as_str(), f.action.as_str()]).inc();
    }
}

fn json_response(status: u16, body: &Value, extra: &[(&'static str, String)]) -> Response {
    let mut r = (StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY), axum::Json(body)).into_response();
    for (k, v) in extra {
        if let Ok(v) = HeaderValue::from_str(v) {
            r.headers_mut().insert(*k, v);
        }
    }
    r
}

fn guard_headers(trace: &Trace, outcome: Outcome) -> Vec<(&'static str, String)> {
    let mut h = vec![("x-guard-decision-id", trace.id.to_string()), ("x-guard-outcome", outcome.as_str().to_string())];
    if let Some(c) = &trace.call {
        h.push(("x-guard-upstream", c.upstream.clone()));
        h.push(("x-guard-upstream-kind", c.kind.to_string()));
        if c.fallback {
            h.push(("x-guard-fallback", "true".into()));
        }
    }
    h
}

/// An error answer in the protocol's format, recorded as a decision.
#[allow(clippy::too_many_arguments)]
fn refuse(
    state: &AppState,
    trace: &Trace,
    outcome: Outcome,
    status: u16,
    code: &str,
    message: &str,
    tokens_used: (u64, u64, bool),
    extra_headers: Vec<(&'static str, String)>,
) -> Response {
    let mut body = protocol::error_body(trace.protocol, status, code, message);
    let input = trace.input.as_ref();
    body["guard"] = json!({
        "decision_id": trace.id,
        "outcome": outcome.as_str(),
        "reason": code,
        "policy": trace.policy_id,
        "findings": input.map(InputReport::counts).unwrap_or_default(),
        "injection_score": input.and_then(|i| i.injection.as_ref()).map(|s| s.score),
        "topics": input.map(|i| i.topics.iter().map(|t| t.topic.clone()).collect::<Vec<_>>()).unwrap_or_default(),
    });
    let mut headers = guard_headers(trace, outcome);
    headers.extend(extra_headers);
    finish(state, trace.decision(state, outcome, Some(code), status, tokens_used, 0.0));
    json_response(status, &body, &headers)
}

fn unauthenticated(state: &AppState, protocol: Protocol, status: u16, code: &str, message: &str) -> Response {
    state.metrics.requests.with_label_values(&[protocol.as_str(), "", "", "unauthenticated"]).inc();
    json_response(status, &protocol::error_body(protocol, status, code, message), &[])
}

async fn handle(
    state: Arc<AppState>,
    protocol: Protocol,
    headers: HeaderMap,
    raw: Bytes,
    gone: Arc<AtomicBool>,
) -> Response {
    let started = Instant::now();
    let limit = TimeLimit::new(state.config.request_timeout);
    // Microseconds: what Postgres stores, so a stored decision equals the produced one.
    let ts = Utc::now().duration_trunc(chrono::TimeDelta::microseconds(1)).unwrap_or_else(|_| Utc::now());
    let Some(key) = api_key(&headers) else {
        return unauthenticated(
            &state,
            protocol,
            401,
            "missing_api_key",
            "send the key as Authorization: Bearer or x-api-key",
        );
    };
    let set = state.policies.current();
    state.ensure_synced(&set);
    let Some(Resolved { tenant, policy, policy_version }) = set.resolve_key(key) else {
        return unauthenticated(&state, protocol, 401, "invalid_api_key", "unknown API key");
    };
    let key_id = policy::key_digest(key)[..12].to_string();
    let mut trace = Trace {
        state: state.clone(),
        id: Uuid::new_v4(),
        started,
        ts,
        protocol,
        tenant: tenant.id.clone(),
        key_id,
        model: None,
        policy_id: policy.spec.id.clone(),
        policy_version,
        input: None,
        output_findings: Vec::new(),
        prompt_sha256: String::new(),
        stream: false,
        call: None,
        held: None,
        spent: (0, 0, false, 0.0),
    };
    let none = (0, 0, false);

    let mut body: Value = match serde_json::from_slice(&raw) {
        Ok(v) => v,
        Err(e) => {
            return refuse(
                &state,
                &trace,
                Outcome::Error,
                400,
                "invalid_json",
                &format!("the body is not JSON: {e}"),
                none,
                vec![],
            );
        }
    };
    if let Err(e) = protocol::validate_request(protocol, &body) {
        return refuse(&state, &trace, Outcome::Error, 400, "invalid_request", &e.0, none, vec![]);
    }
    trace.model = Some(protocol::model(&body).to_string());
    trace.stream = protocol::is_stream(&body);
    trace.prompt_sha256 = prompt_digest(protocol, &mut body);
    if state.config.log_prompts {
        // Only with GUARD_LOG_PROMPTS=true, for local debugging.
        warn!(decision = %trace.id, prompt = %body, "raw prompt (GUARD_LOG_PROMPTS is on)");
    }

    let rate = state.limits.check_rate(&tenant.id, &tenant.rate_limit).await;
    if !rate.allowed {
        state.metrics.limited.with_label_values(&[&tenant.id, "rate"]).inc();
        let secs = rate.retry_after_ms.div_ceil(1000).max(1);
        return refuse(
            &state,
            &trace,
            Outcome::Blocked,
            429,
            "rate_limited",
            &format!("rate limit of {} requests/s exceeded", tenant.rate_limit.rps),
            none,
            vec![("retry-after", secs.to_string())],
        );
    }

    let mut vault = Vault::new();
    let report = guard::check_input(&policy, state.injection, protocol, &mut body, &mut vault);
    count_findings(&state, "input", &report.findings);
    let input_tokens = report.input_tokens as u64;
    let input_outcome = report.outcome;
    let block = report.block.clone();
    trace.input = Some(report);
    if let Some(b) = block {
        return refuse(&state, &trace, Outcome::Blocked, 400, b.code, &b.message, (input_tokens, 0, true), vec![]);
    }
    if trace.stream && policy.schema.is_some() {
        return refuse(
            &state,
            &trace,
            Outcome::Error,
            400,
            "stream_not_supported",
            "this route validates replies against a JSON Schema; send stream: false",
            none,
            vec![],
        );
    }

    let max_out = protocol::max_tokens(&body).unwrap_or(u64::from(policy.spec.default_max_tokens));
    let reserved = max_out.saturating_mul(protocol::choices(protocol, &body)).saturating_add(input_tokens);
    let budget = state.limits.reserve(&tenant.id, &tenant.budget, reserved, ts).await;
    if !budget.reserved {
        state.metrics.limited.with_label_values(&[&tenant.id, "budget"]).inc();
        let period = budget.exceeded.unwrap_or("day");
        return refuse(
            &state,
            &trace,
            Outcome::Blocked,
            429,
            "budget_exceeded",
            &format!("the {period} token budget of tenant {} is used up", tenant.id),
            none,
            vec![],
        );
    }

    trace.held = Some(Held { tenant: tenant.id.clone(), at: ts, tokens: reserved, backend: budget.backend });

    if let Some(schema) = &policy.spec.output.schema {
        add_schema(protocol, &mut body, &policy.spec.id, schema);
    }
    let caller_wants_usage = body.pointer("/stream_options/include_usage").and_then(Value::as_bool).unwrap_or(false);
    if trace.stream && protocol == Protocol::ChatCompletions && !caller_wants_usage {
        body["stream_options"]["include_usage"] = json!(true);
    }

    let vault = Arc::new(vault);
    let call = state.registry.call(&policy.spec.upstreams, protocol, &body, trace.stream, Some(limit)).await;
    let (reply, info) = match call {
        Ok(ok) => ok,
        Err(e) => {
            for u in &e.info.skipped_open {
                state.metrics.upstream_calls.with_label_values(&[u, "breaker_open"]).inc();
            }
            if !e.info.upstream.is_empty() {
                state.metrics.upstream_calls.with_label_values(&[&e.info.upstream, "error"]).inc();
            }
            let RouteError { info, last, out_of_time } = *e;
            trace.call = Some(info);
            trace.settle(0).await;
            let (status, code) = match last.status {
                Some(429) => (429, "upstream_unavailable"),
                _ if out_of_time => (504, "request_timeout"),
                _ => (502, "upstream_unavailable"),
            };
            return refuse(&state, &trace, Outcome::Error, status, code, &last.to_string(), none, vec![]);
        }
    };
    state.metrics.upstream_calls.with_label_values(&[&info.upstream, "ok"]).inc();
    trace.call = Some(info);
    state.update_breaker_gauges();

    match reply {
        UpstreamReply::Json { status, body: reply_body } => {
            non_stream(state, trace, set, policy, body, reply_body, status, vault, input_outcome, limit, gone).await
        }
        UpstreamReply::Stream(bytes) => {
            stream_reply(state, trace, set, policy, bytes, vault, input_outcome, caller_wants_usage)
        }
    }
}

/// The budget reservation of a request.
struct Held {
    tenant: String,
    at: chrono::DateTime<Utc>,
    tokens: u64,
    backend: &'static str,
}

impl Held {
    /// Corrects the reservation to the tokens used.
    async fn settle(self, state: &AppState, used: u64) {
        let delta = i64::try_from(used).unwrap_or(i64::MAX).saturating_sub_unsigned(self.tokens);
        state.limits.settle(&self.tenant, self.at, delta, self.backend).await;
    }
}

fn price_for(set: &PolicySet, reply_model: Option<&str>, requested: Option<&str>) -> Option<crate::policy::Price> {
    reply_model.and_then(|m| set.price(m)).or_else(|| requested.and_then(|m| set.price(m)))
}

#[allow(clippy::too_many_arguments)]
async fn non_stream(
    state: Arc<AppState>,
    mut trace: Trace,
    set: Arc<PolicySet>,
    policy: Arc<CompiledPolicy>,
    request: Value,
    mut reply: Value,
    status: u16,
    vault: Arc<Vault>,
    input_outcome: Outcome,
    limit: TimeLimit,
    gone: Arc<AtomicBool>,
) -> Response {
    let protocol = trace.protocol;
    let input_est = trace.input.as_ref().map_or(0, |i| i.input_tokens as u64);
    if !(200..300).contains(&status) {
        // A client error from the provider (bad parameter, unknown model): passed through.
        trace.settle(0).await;
        let headers = guard_headers(&trace, Outcome::Error);
        finish(
            &state,
            trace.decision(&state, Outcome::Error, Some("upstream_client_error"), status, (0, 0, false), 0.0),
        );
        return json_response(status, &reply, &headers);
    }
    let mut usage = protocol::usage(protocol, &reply);
    let cost_of =
        |model: Option<&str>, asked: Option<&str>, used: Usage| policy::cost_usd(price_for(&set, model, asked), used);
    // The provider has to be paid whatever happens to the reply from here on.
    let first = usage.unwrap_or(Usage { input: input_est, ..Usage::default() });
    let model = reply.get("model").and_then(Value::as_str);
    trace.spent = (first.input, first.output, usage.is_none(), cost_of(model, trace.model.as_deref(), first));
    let mut reason: Option<&str> = None;
    let mut outcome_override = None;

    if let Some(schema) = &policy.schema {
        if let Err(errors) = guard::validate_response_body(schema, protocol, &reply) {
            let mut fixed = false;
            if policy.spec.output.schema_repair && !gone.load(Ordering::Acquire) {
                let repair = repair_request(protocol, &request, &protocol::response_text(protocol, &reply), &errors);
                match state.registry.call(&policy.spec.upstreams, protocol, &repair, false, Some(limit)).await {
                    Ok((UpstreamReply::Json { status: 200..=299, body: second }, info2)) => {
                        if let (Some(first), Some(second)) = (usage, protocol::usage(protocol, &second)) {
                            usage = Some(first.plus(second));
                        }
                        if let Some(c) = trace.call.as_mut() {
                            c.attempts += info2.attempts;
                            c.upstream_ms += info2.upstream_ms;
                        }
                        if guard::validate_response_body(schema, protocol, &second).is_ok() {
                            reply = second;
                            fixed = true;
                            state.metrics.findings.with_label_values(&["output", "schema", "repaired"]).inc();
                        }
                    }
                    Ok(_) | Err(_) => warn!(decision = %trace.id, "schema repair call failed"),
                }
            }
            if !fixed {
                reason = Some("schema_validation_failed");
            }
        }
    }

    let reply_text_before = protocol::response_text(protocol, &reply);
    let (mut findings, mut blocked) = (Vec::new(), false);
    if reason.is_none() {
        let checked = match &policy.schema {
            None => Ok(guard::check_response_body(&policy, protocol, &mut reply, &vault)),
            Some(schema) => guard::check_structured_body(&policy, schema, protocol, &mut reply, &vault),
        };
        match checked {
            Ok(r) => (findings, blocked) = r,
            Err(e) => {
                warn!(decision = %trace.id, error = %e, "the masked reply does not match the schema");
                reason = Some("schema_validation_failed");
            }
        }
    }
    if reason.is_some() {
        protocol::withhold_response(protocol, &mut reply, "The reply did not match the required JSON Schema.");
        outcome_override = Some(Outcome::Blocked);
        state.metrics.findings.with_label_values(&["output", "schema", "block"]).inc();
    }
    count_findings(&state, "output", &findings);
    let masked = findings.iter().any(|f| f.action == Action::Mask);
    trace.output_findings = findings;
    let outcome = if let Some(o) = outcome_override {
        o
    } else if blocked {
        reason = Some("output_blocked");
        Outcome::Blocked
    } else if masked || input_outcome == Outcome::Redacted {
        Outcome::Redacted
    } else {
        Outcome::Allowed
    };

    let estimated = usage.is_none();
    let used = usage.unwrap_or_else(|| Usage {
        input: input_est,
        output: tokens::estimate(&reply_text_before) as u64,
        ..Usage::default()
    });
    let reply_model = reply.get("model").and_then(Value::as_str).map(str::to_string);
    let cost = cost_of(reply_model.as_deref(), trace.model.as_deref(), used);
    trace.settle(used.total()).await;
    if let Some(c) = &trace.call {
        let overhead = trace.started.elapsed().as_secs_f64() * 1000.0 - c.upstream_ms;
        state.metrics.overhead.with_label_values(&[protocol.as_str()]).observe(overhead.max(0.0));
    }
    let headers = guard_headers(&trace, outcome);
    // The caller hung up while the provider was working: it was asked and has to be paid.
    let status = if gone.load(Ordering::Acquire) { 499 } else { 200 };
    if status == 499 {
        reason = reason.or(Some("client_disconnected"));
    }
    finish(&state, trace.decision(&state, outcome, reason, status, (used.input, used.output, estimated), cost));
    json_response(200, &reply, &headers)
}

#[allow(clippy::too_many_arguments)]
fn stream_reply(
    state: Arc<AppState>,
    mut trace: Trace,
    set: Arc<PolicySet>,
    policy: Arc<CompiledPolicy>,
    mut upstream: crate::upstream::ByteStream,
    vault: Arc<Vault>,
    input_outcome: Outcome,
    caller_wants_usage: bool,
) -> Response {
    let protocol = trace.protocol;
    let (tx, rx) = mpsc::channel::<Result<Bytes, std::io::Error>>(32);
    let headers = guard_headers(&trace, input_outcome);
    if let Some(c) = &trace.call {
        let overhead = trace.started.elapsed().as_secs_f64() * 1000.0 - c.upstream_ms;
        state.metrics.overhead.with_label_values(&[protocol.as_str()]).observe(overhead.max(0.0));
    }
    let holdback = state.config.stream_holdback;
    trace.spent = (trace.input.as_ref().map_or(0, |i| i.input_tokens as u64), 0, true, 0.0);
    state.metrics.streams_open.inc();
    tokio::spawn(async move {
        let mut relay = StreamRelay::new(protocol, policy.clone(), vault, holdback, caller_wants_usage);
        let mut parser = SseParser::new(1 << 20);
        let mut client_gone = false;
        let mut upstream_error: Option<String> = None;
        let send = |frames: Vec<String>, tx: &mpsc::Sender<Result<Bytes, std::io::Error>>| {
            let tx = tx.clone();
            async move {
                for f in frames {
                    if tx.send(Ok(Bytes::from(f))).await.is_err() {
                        return false;
                    }
                }
                true
            }
        };
        let pump = async {
            'read: while let Some(chunk) = upstream.next().await {
                match chunk {
                    Ok(bytes) => match parser.push(&bytes) {
                        Ok(events) => {
                            for ev in events {
                                let frames = relay.on_event(&ev);
                                if !send(frames, &tx).await {
                                    client_gone = true;
                                    break 'read;
                                }
                                if relay.blocked.is_some() || relay.done {
                                    break 'read;
                                }
                            }
                        }
                        Err(e) => {
                            upstream_error = Some(format!("unreadable event stream: {e:?}"));
                            break 'read;
                        }
                    },
                    Err(e) => {
                        upstream_error = Some(e.to_string());
                        break 'read;
                    }
                }
            }
            if !client_gone && relay.blocked.is_none() && !relay.done {
                if let Ok(Some(ev)) = parser.finish() {
                    let frames = relay.on_event(&ev);
                    client_gone = !send(frames, &tx).await;
                }
                if !client_gone {
                    // A provider that broke off ends with an error event; text that is still
                    // held back is not released.
                    let frames = match &upstream_error {
                        Some(e) => relay.fail(e, None),
                        None => relay.on_end(),
                    };
                    client_gone = !send(frames, &tx).await;
                }
            }
        };
        // A panic must not end the reply without a word, a decision and the settlement.
        if AssertUnwindSafe(pump).catch_unwind().await.is_err() {
            client_gone = !send(relay.crash(), &tx).await;
        }
        if let Some(e) = &relay.error {
            warn!(decision = %trace.id, error = %e, "stream failed");
        }
        state.metrics.dropped_events.inc_by(relay.dropped_events);
        if let Some(entry) = trace.call.as_ref().and_then(|c| state.registry.get(&c.upstream)) {
            if relay.provider_failed {
                entry.breaker.on_failure();
            } else if relay.done && relay.error.is_none() && relay.blocked.is_none() {
                entry.breaker.on_success();
            }
        }
        drop(tx);
        state.metrics.streams_open.dec();

        let findings = relay.findings();
        count_findings(&state, "output", &findings);
        let masked = findings.iter().any(|f| f.action == Action::Mask);
        trace.output_findings = findings;
        let (outcome, reason, status) = if relay.blocked.is_some() {
            (Outcome::Blocked, Some("output_blocked"), 200)
        } else if relay.crashed {
            (Outcome::Error, Some("internal_error"), 200)
        } else if relay.error.is_some() {
            (Outcome::Error, Some("upstream_stream_error"), 200)
        } else if client_gone {
            (
                if masked || input_outcome == Outcome::Redacted { Outcome::Redacted } else { Outcome::Allowed },
                Some("client_disconnected"),
                499,
            )
        } else if masked || input_outcome == Outcome::Redacted {
            (Outcome::Redacted, None, 200)
        } else {
            (Outcome::Allowed, None, 200)
        };
        let input_est = trace.input.as_ref().map_or(0, |i| i.input_tokens as u64);
        let estimated = relay.input_usage.is_none() || relay.output_tokens.is_none();
        let used = Usage {
            output: relay.output_tokens.unwrap_or((relay.released_chars as u64).div_ceil(4)),
            ..relay.input_usage.unwrap_or(Usage { input: input_est, ..Usage::default() })
        };
        let cost = policy::cost_usd(price_for(&set, relay.model.as_deref(), trace.model.as_deref()), used);
        trace.settle(used.total()).await;
        finish(&state, trace.decision(&state, outcome, reason, status, (used.input, used.output, estimated), cost));
    });

    let body = Body::from_stream(tokio_stream::wrappers::ReceiverStream::new(rx));
    let mut r = Response::builder()
        .status(200)
        .header(header::CONTENT_TYPE, "text/event-stream")
        .header(header::CACHE_CONTROL, "no-cache")
        .header("x-accel-buffering", "no")
        .body(body)
        .expect("response");
    for (k, v) in headers {
        if let Ok(v) = HeaderValue::from_str(&v) {
            r.headers_mut().insert(k, v);
        }
    }
    r
}

/// Counts of findings, for responses and tests.
pub fn finding_counts(findings: &[FindingRecord]) -> BTreeMap<String, u32> {
    count_by_kind(findings.iter().map(|f| f.kind))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::guard::validate_reply;

    #[test]
    fn keys_come_from_either_header() {
        let mut h = HeaderMap::new();
        assert_eq!(api_key(&h), None);
        h.insert("x-api-key", HeaderValue::from_static("k1"));
        assert_eq!(api_key(&h), Some("k1"));
        h.insert(header::AUTHORIZATION, HeaderValue::from_static("Bearer k2"));
        assert_eq!(api_key(&h), Some("k2"));
    }

    #[test]
    fn schema_goes_where_each_provider_reads_it() {
        let schema = json!({"type": "object"});
        let mut oai = json!({"model": "m", "messages": []});
        add_schema(Protocol::ChatCompletions, &mut oai, "structured-triage", &schema);
        assert_eq!(oai["response_format"]["json_schema"]["name"], "guard_structured_triage");
        let mut ant = json!({"model": "m", "system": "Be brief.", "messages": []});
        add_schema(Protocol::Messages, &mut ant, "p", &schema);
        assert!(ant["system"].as_str().unwrap().starts_with("Be brief.\n\n"));
        assert!(ant["system"].as_str().unwrap().contains("<json-schema>{\"type\":\"object\"}</json-schema>"));
        let r = repair_request(Protocol::ChatCompletions, &oai, "{bad", "not JSON");
        assert_eq!(r["messages"].as_array().unwrap().len(), 2);
        assert!(r["messages"][1]["content"].as_str().unwrap().contains(REPAIR_MARKER));
    }

    #[test]
    fn replies_are_validated_and_fences_tolerated() {
        let v = jsonschema::validator_for(&json!({"type": "object", "required": ["a"]})).unwrap();
        assert!(validate_reply(&v, "```json\n{\"a\": 1}\n```").is_ok());
        assert!(validate_reply(&v, "{\"b\": 1}").unwrap_err().contains("a"));
        assert!(validate_reply(&v, "{oops").unwrap_err().starts_with("not JSON"));
    }

    #[test]
    fn prompt_digest_depends_on_roles_and_text() {
        let mut a = json!({"model": "m", "messages": [{"role": "user", "content": "hi"}]});
        let mut b = json!({"model": "m", "messages": [{"role": "system", "content": "hi"}]});
        let da = prompt_digest(Protocol::ChatCompletions, &mut a);
        assert_eq!(da.len(), 64);
        assert_ne!(da, prompt_digest(Protocol::ChatCompletions, &mut b));
    }
}

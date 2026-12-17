// Author: Animesh Kumar Dubey

//! The audit trail: one [`Decision`] per proxied request.
//!
//! The proxy hands each decision to a [`Recorder`], which keeps the newest ones in a
//! memory ring (the admin API's fallback) and passes them to a background task that
//! produces them to Kafka (`guard.decisions`, key = tenant) or, without Kafka, writes
//! them to Postgres directly. The request path never waits for either. The analytics
//! consumer ([`kafka::run_analytics`]) writes the Kafka records to Postgres.

pub mod analytics;
pub mod kafka;
pub mod recorder;

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::LazyLock;

use chrono::{DateTime, Duration as ChronoDuration, DurationRound, Utc};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::guard::Outcome;

pub use recorder::Recorder;

/// The JSON Schema of a `guard.decisions` record, compiled into the binary.
pub const DECISION_SCHEMA: &str = include_str!("../../schemas/guard.decisions.v1.json");

static VALIDATOR: LazyLock<jsonschema::Validator> = LazyLock::new(|| {
    let schema: serde_json::Value = serde_json::from_str(DECISION_SCHEMA).expect("decision schema is JSON");
    jsonschema::validator_for(&schema).expect("decision schema compiles")
});

/// Checks a record against `guard.decisions` v1; the error lists the first problems.
pub fn validate(value: &serde_json::Value) -> Result<(), String> {
    let errors: Vec<String> =
        VALIDATOR.iter_errors(value).take(3).map(|e| format!("{}: {e}", e.instance_path)).collect();
    if errors.is_empty() { Ok(()) } else { Err(errors.join("; ")) }
}

/// One guardrail decision, as produced to Kafka and stored in Postgres.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Decision {
    /// Always 1.
    pub schema_version: u32,
    /// Also returned to the caller as `x-guard-decision-id`.
    pub id: Uuid,
    /// When the request arrived.
    pub ts: DateTime<Utc>,
    /// Tenant.
    pub tenant: String,
    /// First 12 hex characters of the API key's SHA-256 (never the key).
    pub key_id: String,
    /// `chat_completions` or `messages`.
    pub route: String,
    /// Requested model.
    pub model: Option<String>,
    /// Policy applied.
    pub policy_id: String,
    /// Version of the policy file (hash prefix).
    pub policy_version: String,
    /// Allowed, redacted, blocked or error.
    pub outcome: Outcome,
    /// Block or error code.
    pub reason: Option<String>,
    /// Findings in the prompt, by kind.
    #[serde(default)]
    pub input_findings: BTreeMap<String, u32>,
    /// Findings in the reply, by kind.
    #[serde(default)]
    pub output_findings: BTreeMap<String, u32>,
    /// Injection score of the prompt, when scored.
    pub injection_score: Option<f64>,
    /// Denied topics that matched.
    #[serde(default)]
    pub topics: Vec<String>,
    /// Prompt tokens (provider usage, or the estimate).
    pub input_tokens: u64,
    /// Reply tokens.
    pub output_tokens: u64,
    /// True when the counts are the estimator's, not the provider's.
    #[serde(default)]
    pub tokens_estimated: bool,
    /// Cost at the policy file's example rates.
    pub cost_usd: f64,
    /// Upstream id that answered (or was tried last).
    pub upstream: Option<String>,
    /// `openai`, `anthropic` or `stand-in`.
    pub upstream_kind: Option<String>,
    /// A fallback upstream answered.
    #[serde(default)]
    pub fallback: bool,
    /// Upstream attempts.
    #[serde(default)]
    pub attempts: u32,
    /// Total time in the proxy, to the last byte.
    pub latency_ms: u64,
    /// Time waiting for the upstream (to headers for streams).
    pub upstream_ms: Option<u64>,
    /// Streamed reply.
    pub stream: bool,
    /// HTTP status returned to the caller.
    pub status: u16,
    /// SHA-256 of the prompt text (all messages, in order).
    pub prompt_sha256: String,
    /// Proxy instance.
    pub instance: String,
}

/// Filters of the decision log.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
pub struct DecisionQuery {
    /// Tenant.
    pub tenant: Option<String>,
    /// Policy.
    pub policy: Option<String>,
    /// Outcome.
    pub outcome: Option<Outcome>,
    /// Block reason.
    pub reason: Option<String>,
    /// From (inclusive).
    pub since: Option<DateTime<Utc>>,
    /// Until (exclusive).
    pub until: Option<DateTime<Utc>>,
    /// Page size (1..=500, default 50).
    pub limit: Option<usize>,
    /// Rows to skip.
    pub offset: Option<usize>,
}

impl DecisionQuery {
    /// The page size, clamped.
    pub fn page(&self) -> usize {
        self.limit.unwrap_or(50).clamp(1, 500)
    }

    /// Whether a decision passes the filters.
    pub fn matches(&self, d: &Decision) -> bool {
        self.tenant.as_deref().is_none_or(|t| t == d.tenant)
            && self.policy.as_deref().is_none_or(|p| p == d.policy_id)
            && self.outcome.is_none_or(|o| o == d.outcome)
            && self.reason.as_deref().is_none_or(|r| Some(r) == d.reason.as_deref())
            && self.since.is_none_or(|s| d.ts >= s)
            && self.until.is_none_or(|u| d.ts < u)
    }
}

/// A page of decisions, newest first.
#[derive(Debug, Clone, Serialize)]
pub struct DecisionPage {
    /// Rows.
    pub items: Vec<Decision>,
    /// Rows matching the filters.
    pub total: u64,
    /// `postgres` or `memory`.
    pub source: &'static str,
}

/// Counts by outcome.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct OutcomeCounts {
    /// Allowed.
    pub allowed: u64,
    /// Redacted.
    pub redacted: u64,
    /// Blocked.
    pub blocked: u64,
    /// Error.
    pub error: u64,
}

impl OutcomeCounts {
    /// Adds `n` to an outcome.
    pub fn add(&mut self, o: Outcome, n: u64) {
        match o {
            Outcome::Allowed => self.allowed += n,
            Outcome::Redacted => self.redacted += n,
            Outcome::Blocked => self.blocked += n,
            Outcome::Error => self.error += n,
        }
    }

    /// All outcomes.
    pub fn total(&self) -> u64 {
        self.allowed + self.redacted + self.blocked + self.error
    }
}

/// One time bucket.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Bucket {
    /// Start of the bucket.
    pub start: DateTime<Utc>,
    /// Counts.
    #[serde(flatten)]
    pub counts: OutcomeCounts,
}

/// Counts of a policy.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct PolicyCounts {
    /// Policy.
    pub policy_id: String,
    /// Counts.
    #[serde(flatten)]
    pub counts: OutcomeCounts,
}

/// Usage and cost of a tenant.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct TenantCost {
    /// Tenant.
    pub tenant: String,
    /// Requests.
    pub requests: u64,
    /// Prompt tokens.
    pub input_tokens: u64,
    /// Reply tokens.
    pub output_tokens: u64,
    /// Cost at the example rates.
    pub cost_usd: f64,
}

/// Aggregates for the dashboard.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Stats {
    /// From.
    pub since: DateTime<Utc>,
    /// Until.
    pub until: DateTime<Utc>,
    /// Bucket width in seconds.
    pub bucket_secs: i64,
    /// Time series, oldest first, with empty buckets filled.
    pub buckets: Vec<Bucket>,
    /// By policy.
    pub by_policy: Vec<PolicyCounts>,
    /// By tenant.
    pub cost_by_tenant: Vec<TenantCost>,
    /// Block reasons and their counts.
    pub reasons: BTreeMap<String, u64>,
    /// Totals.
    pub totals: OutcomeCounts,
    /// Median and p99 latency in ms over the window.
    pub latency_p50_ms: Option<u64>,
    /// p99 latency.
    pub latency_p99_ms: Option<u64>,
    /// `postgres` or `memory`.
    pub source: &'static str,
}

/// The window and bucket width of a stats query.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StatsWindow {
    /// From.
    pub since: DateTime<Utc>,
    /// Until.
    pub until: DateTime<Utc>,
    /// Bucket width.
    pub bucket: ChronoDuration,
}

impl StatsWindow {
    /// The last `hours` hours, in buckets sized to give at most about 60 points.
    pub fn last_hours(now: DateTime<Utc>, hours: i64) -> Self {
        let hours = hours.clamp(1, 24 * 90);
        let bucket = match hours {
            0..=2 => ChronoDuration::minutes(2),
            3..=6 => ChronoDuration::minutes(5),
            7..=24 => ChronoDuration::minutes(30),
            25..=168 => ChronoDuration::hours(3),
            _ => ChronoDuration::days(1),
        };
        let until = now.duration_trunc(bucket).unwrap_or(now) + bucket;
        Self { since: until - ChronoDuration::hours(hours), until, bucket }
    }

    /// The bucket start of a moment.
    pub fn bucket_of(&self, ts: DateTime<Utc>) -> DateTime<Utc> {
        let secs = self.bucket.num_seconds().max(1);
        let off = (ts - self.since).num_seconds().div_euclid(secs) * secs;
        self.since + ChronoDuration::seconds(off)
    }

    /// Every bucket start in the window.
    pub fn starts(&self) -> Vec<DateTime<Utc>> {
        let mut out = Vec::new();
        let mut t = self.since;
        while t < self.until && out.len() < 2000 {
            out.push(t);
            t += self.bucket;
        }
        out
    }
}

/// Percentile of sorted values (nearest rank).
pub fn percentile(sorted: &[u64], p: f64) -> Option<u64> {
    if sorted.is_empty() {
        return None;
    }
    let rank = ((p / 100.0) * sorted.len() as f64).ceil() as usize;
    Some(sorted[rank.clamp(1, sorted.len()) - 1])
}

/// Builds [`Stats`] from decisions (the memory ring, and tests).
pub fn stats_from<'a>(
    window: StatsWindow,
    decisions: impl Iterator<Item = &'a Decision>,
    source: &'static str,
) -> Stats {
    let mut buckets: BTreeMap<DateTime<Utc>, OutcomeCounts> =
        window.starts().into_iter().map(|s| (s, OutcomeCounts::default())).collect();
    let mut by_policy: BTreeMap<String, OutcomeCounts> = BTreeMap::new();
    let mut tenants: BTreeMap<String, TenantCost> = BTreeMap::new();
    let mut reasons = BTreeMap::new();
    let mut totals = OutcomeCounts::default();
    let mut latencies = Vec::new();
    for d in decisions.filter(|d| d.ts >= window.since && d.ts < window.until) {
        buckets.entry(window.bucket_of(d.ts)).or_default().add(d.outcome, 1);
        by_policy.entry(d.policy_id.clone()).or_default().add(d.outcome, 1);
        let t = tenants.entry(d.tenant.clone()).or_insert_with(|| TenantCost {
            tenant: d.tenant.clone(),
            requests: 0,
            input_tokens: 0,
            output_tokens: 0,
            cost_usd: 0.0,
        });
        t.requests += 1;
        t.input_tokens += d.input_tokens;
        t.output_tokens += d.output_tokens;
        t.cost_usd += d.cost_usd;
        if let Some(r) = &d.reason {
            *reasons.entry(r.clone()).or_insert(0) += 1;
        }
        totals.add(d.outcome, 1);
        latencies.push(d.latency_ms);
    }
    latencies.sort_unstable();
    let mut cost_by_tenant: Vec<TenantCost> = tenants.into_values().collect();
    cost_by_tenant.sort_by(|a, b| b.cost_usd.total_cmp(&a.cost_usd).then(a.tenant.cmp(&b.tenant)));
    Stats {
        since: window.since,
        until: window.until,
        bucket_secs: window.bucket.num_seconds(),
        buckets: buckets.into_iter().map(|(start, counts)| Bucket { start, counts }).collect(),
        by_policy: by_policy.into_iter().map(|(policy_id, counts)| PolicyCounts { policy_id, counts }).collect(),
        cost_by_tenant,
        reasons,
        totals,
        latency_p50_ms: percentile(&latencies, 50.0),
        latency_p99_ms: percentile(&latencies, 99.0),
        source,
    }
}

/// The newest decisions of this process.
#[derive(Debug)]
pub struct MemoryLog {
    cap: usize,
    ring: Mutex<VecDeque<Decision>>,
}

impl MemoryLog {
    /// A ring of `cap` decisions.
    pub fn new(cap: usize) -> Self {
        Self { cap: cap.max(1), ring: Mutex::new(VecDeque::new()) }
    }

    /// Adds one, dropping the oldest when full.
    pub fn push(&self, d: Decision) {
        let mut g = self.ring.lock();
        if g.len() == self.cap {
            g.pop_front();
        }
        g.push_back(d);
    }

    /// Decisions held.
    pub fn len(&self) -> usize {
        self.ring.lock().len()
    }

    /// No decisions held.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// A page, newest first.
    pub fn query(&self, q: &DecisionQuery) -> DecisionPage {
        let g = self.ring.lock();
        let matching: Vec<&Decision> = g.iter().rev().filter(|d| q.matches(d)).collect();
        DecisionPage {
            total: matching.len() as u64,
            items: matching.into_iter().skip(q.offset.unwrap_or(0)).take(q.page()).cloned().collect(),
            source: "memory",
        }
    }

    /// One decision.
    pub fn get(&self, id: Uuid) -> Option<Decision> {
        self.ring.lock().iter().rev().find(|d| d.id == id).cloned()
    }

    /// Aggregates over the ring.
    pub fn stats(&self, window: StatsWindow, tenant: Option<&str>) -> Stats {
        let g = self.ring.lock();
        stats_from(window, g.iter().filter(|d| tenant.is_none_or(|t| t == d.tenant)), "memory")
    }

    /// Tokens used per tenant since a moment (for the budgets view without Redis).
    pub fn tokens_since(&self, since: DateTime<Utc>) -> HashMap<String, u64> {
        let mut out = HashMap::new();
        for d in self.ring.lock().iter().filter(|d| d.ts >= since) {
            *out.entry(d.tenant.clone()).or_insert(0) += d.input_tokens + d.output_tokens;
        }
        out
    }
}

#[cfg(test)]
pub(crate) fn sample(tenant: &str, outcome: Outcome, ts: DateTime<Utc>) -> Decision {
    Decision {
        schema_version: 1,
        id: Uuid::new_v4(),
        ts,
        tenant: tenant.into(),
        key_id: "ab79e33e4e34".into(),
        route: "chat_completions".into(),
        model: Some("gpt-4o-mini".into()),
        policy_id: "standard".into(),
        policy_version: "0123456789ab".into(),
        outcome,
        reason: (outcome == Outcome::Blocked).then(|| "pii_blocked".to_string()),
        input_findings: BTreeMap::from([("email".to_string(), 1)]),
        output_findings: BTreeMap::new(),
        injection_score: Some(0.04),
        topics: vec![],
        input_tokens: 30,
        output_tokens: 12,
        tokens_estimated: false,
        cost_usd: 0.000012,
        upstream: Some("standin".into()),
        upstream_kind: Some("stand-in".into()),
        fallback: false,
        attempts: 1,
        latency_ms: 4,
        upstream_ms: Some(2),
        stream: false,
        status: 200,
        prompt_sha256: "a".repeat(64),
        instance: "test".into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn decisions_match_the_published_schema() {
        let now = Utc::now();
        for o in [Outcome::Allowed, Outcome::Redacted, Outcome::Blocked, Outcome::Error] {
            let v = serde_json::to_value(sample("acme", o, now)).unwrap();
            validate(&v).unwrap();
        }
        let mut v = serde_json::to_value(sample("acme", Outcome::Allowed, now)).unwrap();
        v["outcome"] = "maybe".into();
        assert!(validate(&v).is_err());
        let mut v = serde_json::to_value(sample("acme", Outcome::Allowed, now)).unwrap();
        v["prompt"] = "raw text".into();
        assert!(validate(&v).is_err(), "no field may carry the prompt");
    }

    #[test]
    fn ring_keeps_the_newest_and_filters() {
        let log = MemoryLog::new(3);
        let t0 = Utc.with_ymd_and_hms(2026, 5, 1, 12, 0, 0).unwrap();
        for (i, o) in [Outcome::Allowed, Outcome::Blocked, Outcome::Redacted, Outcome::Blocked].into_iter().enumerate()
        {
            log.push(sample(if i % 2 == 0 { "a" } else { "b" }, o, t0 + ChronoDuration::seconds(i as i64)));
        }
        assert_eq!(log.len(), 3);
        let all = log.query(&DecisionQuery::default());
        assert_eq!(all.total, 3);
        assert!(all.items[0].ts > all.items[1].ts, "newest first");
        let blocked = log.query(&DecisionQuery { outcome: Some(Outcome::Blocked), ..Default::default() });
        assert_eq!(blocked.total, 2);
        let a = log.query(&DecisionQuery { tenant: Some("a".into()), ..Default::default() });
        assert_eq!(a.total, 1);
        assert!(log.get(a.items[0].id).is_some());
    }

    #[test]
    fn stats_fill_buckets_and_sum_cost() {
        let now = Utc.with_ymd_and_hms(2026, 5, 1, 12, 7, 0).unwrap();
        let w = StatsWindow::last_hours(now, 1);
        assert_eq!(w.bucket.num_minutes(), 2);
        assert_eq!(w.starts().len(), 30);
        let ds = [
            sample("a", Outcome::Allowed, now),
            sample("a", Outcome::Blocked, now),
            sample("b", Outcome::Redacted, now - ChronoDuration::minutes(30)),
            sample("b", Outcome::Allowed, now - ChronoDuration::hours(3)),
        ];
        let s = stats_from(w, ds.iter(), "memory");
        assert_eq!(s.totals.total(), 3);
        assert_eq!(s.buckets.len(), 30);
        assert_eq!(s.buckets.iter().map(|b| b.counts.total()).sum::<u64>(), 3);
        assert_eq!(s.cost_by_tenant[0].tenant, "a");
        assert_eq!(s.cost_by_tenant[0].requests, 2);
        assert_eq!(s.reasons.get("pii_blocked"), Some(&1));
        assert_eq!(percentile(&[1, 2, 3, 4], 50.0), Some(2));
        assert_eq!(percentile(&[], 50.0), None);
    }
}

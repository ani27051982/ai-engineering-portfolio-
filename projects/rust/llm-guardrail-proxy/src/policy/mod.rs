// Author: Animesh Kumar Dubey

//! Policies as YAML: upstreams, example prices, denied topics, policies and tenants,
//! validated as a whole when loaded. A file that fails validation is never applied; the
//! running set stays in place (see [`store`]).

pub mod store;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::detect::EntityKind;
use crate::detect::topics::{Topic, TopicSpec};
use crate::protocol::Usage;
use crate::redact::Action;

/// The example policy file, compiled in and used when `POLICY_FILE` is not set.
pub const EXAMPLE_POLICIES: &str = include_str!("../../examples/policies.yaml");

/// A policy file problem.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid policy file: {0}")]
pub struct PolicyError(pub String);

/// Kind of upstream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UpstreamKind {
    /// OpenAI chat completions API (or a compatible server).
    Openai,
    /// Anthropic messages API.
    Anthropic,
    /// The built-in deterministic stand-in, offline.
    Standin,
}

impl UpstreamKind {
    /// Name as in the file.
    pub fn as_str(self) -> &'static str {
        match self {
            UpstreamKind::Openai => "openai",
            UpstreamKind::Anthropic => "anthropic",
            UpstreamKind::Standin => "stand-in",
        }
    }
}

fn d_timeout() -> u64 {
    60_000
}
fn d_connect() -> u64 {
    5_000
}
fn d_first_byte() -> u64 {
    30_000
}
fn d_retries() -> u32 {
    2
}
fn d_true() -> bool {
    true
}
fn d_threshold() -> f64 {
    0.5
}
fn d_max_input() -> usize {
    8_000
}
fn d_max_tokens() -> u32 {
    1_024
}
fn d_block_message() -> String {
    "The response was withheld by policy.".into()
}

/// Circuit breaker settings.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BreakerSpec {
    /// Consecutive failures that open the breaker.
    pub failure_threshold: u32,
    /// How long it stays open before one probe is let through.
    pub open_ms: u64,
}

impl Default for BreakerSpec {
    fn default() -> Self {
        Self { failure_threshold: 5, open_ms: 30_000 }
    }
}

/// An upstream provider.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpstreamSpec {
    /// Id referenced by policies.
    pub id: String,
    /// Protocol.
    pub kind: UpstreamKind,
    /// Base URL (`https://api.openai.com/v1`, `https://api.anthropic.com`).
    #[serde(default)]
    pub base_url: Option<String>,
    /// Environment variable that holds the provider key. When it is named but unset, the
    /// upstream is unavailable and skipped; when no variable is named, no key is sent
    /// (a self-hosted OpenAI-compatible server).
    #[serde(default)]
    pub api_key_env: Option<String>,
    /// Total timeout of a non-streamed call.
    #[serde(default = "d_timeout")]
    pub timeout_ms: u64,
    /// Connect timeout.
    #[serde(default = "d_connect")]
    pub connect_timeout_ms: u64,
    /// Time allowed until the response headers of a streamed call.
    #[serde(default = "d_first_byte")]
    pub first_byte_timeout_ms: u64,
    /// Retries before any byte reached the caller (connect errors, 429, 5xx).
    #[serde(default = "d_retries")]
    pub max_retries: u32,
    /// Circuit breaker.
    #[serde(default)]
    pub breaker: BreakerSpec,
}

/// Example price of a model in USD per million tokens (configuration, not a quote).
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Price {
    /// Input tokens.
    pub input_per_mtok: f64,
    /// Output tokens.
    pub output_per_mtok: f64,
    /// Input tokens written to the provider's prompt cache (default: the input price).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_write_per_mtok: Option<f64>,
    /// Input tokens read from it (default: the input price).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_read_per_mtok: Option<f64>,
}

/// PII handling for one direction.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PiiPolicy {
    /// Action for kinds not listed in `actions`.
    pub default_action: Action,
    /// Per kind (`email`, `card` ...).
    #[serde(default)]
    pub actions: BTreeMap<String, Action>,
}

impl PiiPolicy {
    /// The action for `kind`.
    pub fn action(&self, kind: EntityKind) -> Action {
        self.actions.get(kind.as_str()).copied().unwrap_or(self.default_action)
    }
}

/// Prompt-injection handling.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InjectionPolicy {
    /// Score the user and tool messages.
    #[serde(default = "d_true")]
    pub enabled: bool,
    /// Probability at or above which the action applies.
    #[serde(default = "d_threshold")]
    pub threshold: f64,
    /// `block` or `allow` (record only).
    pub action: Action,
}

/// Checks on the request.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InputPolicy {
    /// Refuse prompts estimated above this many tokens.
    #[serde(default = "d_max_input")]
    pub max_input_tokens: usize,
    /// PII and secrets in every message.
    pub pii: PiiPolicy,
    /// Put the original values back into the reply for the caller.
    #[serde(default = "d_true")]
    pub restore_in_response: bool,
    /// Injection scoring.
    pub injection: InjectionPolicy,
    /// Topic ids that are refused.
    #[serde(default)]
    pub deny_topics: Vec<String>,
}

/// Checks on the reply.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OutputPolicy {
    /// Scan the reply (streamed or not) for PII and secrets.
    #[serde(default = "d_true")]
    pub scan: bool,
    /// Actions on the reply: `allow`, `mask` or `block`.
    pub pii: PiiPolicy,
    /// JSON Schema the reply must satisfy (structured-output routes).
    #[serde(default)]
    pub schema: Option<serde_json::Value>,
    /// One automatic repair call when the reply fails the schema.
    #[serde(default = "d_true")]
    pub schema_repair: bool,
    /// Text that replaces a blocked reply.
    #[serde(default = "d_block_message")]
    pub block_message: String,
}

/// A policy.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolicySpec {
    /// Id referenced by tenants.
    pub id: String,
    /// What it is for.
    #[serde(default)]
    pub description: String,
    /// Upstreams in order of preference; the first that speaks the request's protocol,
    /// is available and has a closed breaker is used, the next ones are fallbacks.
    pub upstreams: Vec<String>,
    /// Allowed model names (empty: any).
    #[serde(default)]
    pub models: Vec<String>,
    /// `max_tokens` assumed for budget reservations when the request has none.
    #[serde(default = "d_max_tokens")]
    pub default_max_tokens: u32,
    /// Request checks.
    pub input: InputPolicy,
    /// Reply checks.
    pub output: OutputPolicy,
}

/// Request rate limit of a tenant.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RateSpec {
    /// Requests per second.
    pub rps: f64,
    /// Bucket size.
    pub burst: u32,
}

/// Token budget of a tenant.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BudgetSpec {
    /// Tokens per UTC day.
    pub daily_tokens: u64,
    /// Tokens per UTC calendar month.
    pub monthly_tokens: u64,
}

/// A tenant: who calls, under which policy, with which limits.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TenantSpec {
    /// Id (the Kafka key of its decisions).
    pub id: String,
    /// Policy id.
    pub policy: String,
    /// Hex SHA-256 digests of the tenant's API keys; the keys themselves are never stored.
    pub api_keys_sha256: Vec<String>,
    /// Rate limit.
    pub rate_limit: RateSpec,
    /// Budget.
    pub budget: BudgetSpec,
    /// Free text.
    #[serde(default)]
    pub description: String,
}

/// The whole file.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolicyFile {
    /// Format version (1).
    pub version: u32,
    /// Providers.
    pub upstreams: Vec<UpstreamSpec>,
    /// Model prices for cost estimates.
    #[serde(default)]
    pub pricing: BTreeMap<String, Price>,
    /// Topics.
    #[serde(default)]
    pub topics: Vec<TopicSpec>,
    /// Policies.
    pub policies: Vec<PolicySpec>,
    /// Tenants.
    pub tenants: Vec<TenantSpec>,
}

/// A policy with its topics and schema compiled.
pub struct CompiledPolicy {
    /// The policy as written.
    pub spec: PolicySpec,
    /// Denied topics.
    pub topics: Vec<Topic>,
    /// Compiled output schema.
    pub schema: Option<jsonschema::Validator>,
}

impl std::fmt::Debug for CompiledPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompiledPolicy").field("id", &self.spec.id).finish()
    }
}

/// A tenant resolved from an API key.
#[derive(Debug, Clone)]
pub struct Resolved {
    /// The tenant.
    pub tenant: Arc<TenantSpec>,
    /// Its policy.
    pub policy: Arc<CompiledPolicy>,
    /// Version of the set it came from.
    pub policy_version: String,
}

/// A validated, compiled policy file.
#[derive(Debug)]
pub struct PolicySet {
    /// First 12 hex characters of the SHA-256 of the file.
    pub version: String,
    /// When it was loaded.
    pub loaded_at: DateTime<Utc>,
    /// Path, or `builtin`.
    pub source: String,
    /// The file as parsed.
    pub file: PolicyFile,
    policies: HashMap<String, Arc<CompiledPolicy>>,
    tenants_by_key: HashMap<String, Arc<TenantSpec>>,
    tenants: HashMap<String, Arc<TenantSpec>>,
}

fn is_id(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 64
        && s.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_')
        && s.starts_with(|c: char| c.is_ascii_lowercase())
}

fn unique<'a>(what: &str, ids: impl IntoIterator<Item = &'a str>) -> Result<HashSet<&'a str>, PolicyError> {
    let mut seen = HashSet::new();
    for id in ids {
        if !is_id(id) {
            return Err(PolicyError(format!("{what} id {id:?} must be lower case letters, digits, - or _")));
        }
        if !seen.insert(id) {
            return Err(PolicyError(format!("duplicate {what} id {id:?}")));
        }
    }
    Ok(seen)
}

/// Hex SHA-256 of an API key, as written in `api_keys_sha256`.
pub fn key_digest(api_key: &str) -> String {
    hex::encode(Sha256::digest(api_key.as_bytes()))
}

fn check_pii(policy: &str, where_: &str, p: &PiiPolicy, allowed: &[Action]) -> Result<(), PolicyError> {
    for (kind, action) in
        std::iter::once(("default_action", &p.default_action)).chain(p.actions.iter().map(|(k, a)| (k.as_str(), a)))
    {
        if kind != "default_action" && EntityKind::parse(kind).is_none() {
            return Err(PolicyError(format!("policy {policy}: {where_}.pii.actions has unknown kind {kind:?}")));
        }
        if !allowed.contains(action) {
            return Err(PolicyError(format!(
                "policy {policy}: {where_}.pii action {} for {kind} is not allowed here",
                action.as_str()
            )));
        }
    }
    Ok(())
}

impl PolicySet {
    /// Parses and validates YAML.
    pub fn from_yaml(yaml: &str, source: &str) -> Result<Self, PolicyError> {
        let file: PolicyFile = serde_yaml::from_str(yaml).map_err(|e| PolicyError(e.to_string()))?;
        let version = hex::encode(&Sha256::digest(yaml.as_bytes())[..6]);
        Self::compile(file, version, source)
    }

    /// Validates and compiles a parsed file.
    pub fn compile(file: PolicyFile, version: String, source: &str) -> Result<Self, PolicyError> {
        if file.version != 1 {
            return Err(PolicyError(format!("version {} is not supported (expected 1)", file.version)));
        }
        let upstream_ids = unique("upstream", file.upstreams.iter().map(|u| u.id.as_str()))?;
        for u in &file.upstreams {
            if let Some(url) = &u.base_url {
                if !(url.starts_with("http://") || url.starts_with("https://")) {
                    return Err(PolicyError(format!("upstream {}: base_url must be http(s)", u.id)));
                }
            }
            if u.timeout_ms == 0 || u.connect_timeout_ms == 0 || u.first_byte_timeout_ms == 0 {
                return Err(PolicyError(format!("upstream {}: timeouts must be positive", u.id)));
            }
            if u.max_retries > 5 || u.breaker.failure_threshold == 0 || u.breaker.open_ms == 0 {
                return Err(PolicyError(format!("upstream {}: max_retries <= 5, breaker settings positive", u.id)));
            }
        }
        for (model, p) in &file.pricing {
            let cache = [p.cache_write_per_mtok, p.cache_read_per_mtok];
            if !(p.input_per_mtok >= 0.0 && p.output_per_mtok >= 0.0 && cache.iter().flatten().all(|c| *c >= 0.0)) {
                return Err(PolicyError(format!("pricing {model}: prices must be non-negative")));
            }
        }
        unique("topic", file.topics.iter().map(|t| t.id.as_str()))?;
        let mut topics = HashMap::new();
        for t in &file.topics {
            topics.insert(t.id.clone(), Topic::compile(t).map_err(PolicyError)?);
        }
        unique("policy", file.policies.iter().map(|p| p.id.as_str()))?;
        let mut policies = HashMap::new();
        for p in &file.policies {
            let id = &p.id;
            if p.upstreams.is_empty() {
                return Err(PolicyError(format!("policy {id}: needs at least one upstream")));
            }
            if let Some(u) = p.upstreams.iter().find(|u| !upstream_ids.contains(u.as_str())) {
                return Err(PolicyError(format!("policy {id}: unknown upstream {u:?}")));
            }
            check_pii(id, "input", &p.input.pii, &[Action::Allow, Action::Redact, Action::Mask, Action::Block])?;
            check_pii(id, "output", &p.output.pii, &[Action::Allow, Action::Mask, Action::Block])?;
            let inj = &p.input.injection;
            if !(0.0..=1.0).contains(&inj.threshold) || !matches!(inj.action, Action::Block | Action::Allow) {
                return Err(PolicyError(format!("policy {id}: injection threshold 0..1, action block or allow")));
            }
            if p.input.max_input_tokens == 0 || p.default_max_tokens == 0 {
                return Err(PolicyError(format!("policy {id}: token limits must be positive")));
            }
            let mut compiled_topics = Vec::new();
            for t in &p.input.deny_topics {
                compiled_topics.push(
                    topics.get(t).cloned().ok_or_else(|| PolicyError(format!("policy {id}: unknown topic {t:?}")))?,
                );
            }
            let schema =
                match &p.output.schema {
                    None => None,
                    Some(s) => Some(jsonschema::validator_for(s).map_err(|e| {
                        PolicyError(format!("policy {id}: output.schema is not a valid JSON Schema: {e}"))
                    })?),
                };
            policies.insert(id.clone(), Arc::new(CompiledPolicy { spec: p.clone(), topics: compiled_topics, schema }));
        }
        unique("tenant", file.tenants.iter().map(|t| t.id.as_str()))?;
        let mut tenants_by_key = HashMap::new();
        let mut tenants = HashMap::new();
        for t in &file.tenants {
            if !policies.contains_key(&t.policy) {
                return Err(PolicyError(format!("tenant {}: unknown policy {:?}", t.id, t.policy)));
            }
            if !(t.rate_limit.rps > 0.0 && t.rate_limit.rps.is_finite()) || t.rate_limit.burst == 0 {
                return Err(PolicyError(format!("tenant {}: rate_limit must be positive", t.id)));
            }
            if t.budget.daily_tokens == 0 || t.budget.monthly_tokens < t.budget.daily_tokens {
                return Err(PolicyError(format!("tenant {}: budget needs 0 < daily_tokens <= monthly_tokens", t.id)));
            }
            let tenant = Arc::new(t.clone());
            for k in &t.api_keys_sha256 {
                if k.len() != 64 || !k.chars().all(|c| c.is_ascii_digit() || ('a'..='f').contains(&c)) {
                    return Err(PolicyError(format!("tenant {}: api_keys_sha256 entries are 64 lower case hex", t.id)));
                }
                if tenants_by_key.insert(k.clone(), tenant.clone()).is_some() {
                    return Err(PolicyError(format!("tenant {}: a key digest is used by two tenants", t.id)));
                }
            }
            tenants.insert(t.id.clone(), tenant);
        }
        Ok(Self { version, loaded_at: Utc::now(), source: source.to_string(), file, policies, tenants_by_key, tenants })
    }

    /// The compiled example file.
    pub fn example() -> Self {
        Self::from_yaml(EXAMPLE_POLICIES, "builtin:examples/policies.yaml").expect("examples/policies.yaml is valid")
    }

    /// Resolves an API key to its tenant and policy.
    pub fn resolve_key(&self, api_key: &str) -> Option<Resolved> {
        let tenant = self.tenants_by_key.get(&key_digest(api_key))?.clone();
        self.resolve_tenant(&tenant.id)
    }

    /// Resolves a tenant id.
    pub fn resolve_tenant(&self, tenant_id: &str) -> Option<Resolved> {
        let tenant = self.tenants.get(tenant_id)?.clone();
        let policy = self.policies.get(&tenant.policy)?.clone();
        Some(Resolved { tenant, policy, policy_version: self.version.clone() })
    }

    /// A policy by id.
    pub fn policy(&self, id: &str) -> Option<Arc<CompiledPolicy>> {
        self.policies.get(id).cloned()
    }

    /// An upstream by id.
    pub fn upstream(&self, id: &str) -> Option<&UpstreamSpec> {
        self.file.upstreams.iter().find(|u| u.id == id)
    }

    /// Example price of a model, if configured.
    pub fn price(&self, model: &str) -> Option<Price> {
        self.file.pricing.get(model).copied()
    }

    /// Tenants, sorted by id.
    pub fn tenants(&self) -> Vec<Arc<TenantSpec>> {
        let mut v: Vec<_> = self.tenants.values().cloned().collect();
        v.sort_by(|a, b| a.id.cmp(&b.id));
        v
    }
}

/// Cost in USD of a call, from the configured example prices (0 when unpriced).
pub fn cost_usd(price: Option<Price>, usage: Usage) -> f64 {
    price.map_or(0.0, |p| {
        let plain = usage.input.saturating_sub(usage.cache_write).saturating_sub(usage.cache_read);
        (plain as f64 * p.input_per_mtok
            + usage.cache_write as f64 * p.cache_write_per_mtok.unwrap_or(p.input_per_mtok)
            + usage.cache_read as f64 * p.cache_read_per_mtok.unwrap_or(p.input_per_mtok)
            + usage.output as f64 * p.output_per_mtok)
            / 1_000_000.0
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_example_file_is_valid_and_its_dev_keys_resolve() {
        let set = PolicySet::example();
        assert_eq!(set.version.len(), 12);
        let r = set.resolve_key("guard-dev-acme-support-0001").expect("dev key of acme-support");
        assert_eq!(r.tenant.id, "acme-support");
        assert_eq!(r.policy.spec.id, "standard");
        assert!(set.resolve_key("guard-dev-unknown").is_none());
        let triage = set.resolve_key("guard-dev-triage-0003").unwrap();
        assert!(triage.policy.schema.is_some());
        assert!(set.upstream("standin").is_some());
    }

    fn mutate(f: impl FnOnce(&mut PolicyFile)) -> Result<PolicySet, PolicyError> {
        let mut file = PolicySet::example().file;
        f(&mut file);
        PolicySet::compile(file, "test".into(), "test")
    }

    #[test]
    fn references_and_values_are_validated() {
        assert!(mutate(|f| f.version = 2).unwrap_err().0.contains("version"));
        assert!(mutate(|f| f.policies[0].upstreams = vec!["nope".into()]).unwrap_err().0.contains("unknown upstream"));
        assert!(
            mutate(|f| f.policies[0].input.deny_topics.push("nope".into())).unwrap_err().0.contains("unknown topic")
        );
        assert!(mutate(|f| f.tenants[0].policy = "nope".into()).unwrap_err().0.contains("unknown policy"));
        assert!(mutate(|f| f.policies[0].input.injection.threshold = 1.5).is_err());
        assert!(
            mutate(|f| { f.policies[0].output.pii.default_action = Action::Redact })
                .unwrap_err()
                .0
                .contains("not allowed")
        );
        assert!(
            mutate(|f| {
                f.policies[0].input.pii.actions.insert("passport".into(), Action::Block);
            })
            .is_err()
        );
        assert!(mutate(|f| f.tenants[0].api_keys_sha256 = vec!["abc".into()]).is_err());
        assert!(mutate(|f| f.tenants[0].budget.monthly_tokens = 1).is_err());
        assert!(mutate(|f| f.policies[0].output.schema = Some(serde_json::json!({"type": 12}))).is_err());
        assert!(mutate(|f| f.upstreams[0].base_url = Some("ftp://x".into())).is_err());
        assert!(
            mutate(|f| {
                let t = f.tenants[0].clone();
                f.tenants.push(t)
            })
            .unwrap_err()
            .0
            .contains("duplicate")
        );
        assert!(
            mutate(|f| {
                let k = f.tenants[0].api_keys_sha256[0].clone();
                f.tenants[1].api_keys_sha256.push(k)
            })
            .is_err()
        );
        assert!(mutate(|f| f.policies[0].id = "Bad Id".into()).is_err());
    }

    #[test]
    fn unknown_fields_and_bad_yaml_are_errors() {
        assert!(PolicySet::from_yaml("version: 1\nupstreams: []\npolicies: []\ntenants: []\nextra: 1\n", "t").is_err());
        assert!(PolicySet::from_yaml(": : :", "t").is_err());
        let empty = PolicySet::from_yaml("version: 1\nupstreams: []\npolicies: []\ntenants: []\n", "t").unwrap();
        assert!(empty.resolve_key("anything").is_none());
    }

    #[test]
    fn cost_uses_example_prices() {
        let p =
            Price { input_per_mtok: 1.0, output_per_mtok: 2.0, cache_write_per_mtok: None, cache_read_per_mtok: None };
        let usage = Usage { input: 1_000_000, output: 500_000, ..Usage::default() };
        assert!((cost_usd(Some(p), usage) - 2.0).abs() < 1e-9);
        assert_eq!(cost_usd(None, usage), 0.0);
        let cached = Usage { cache_write: 200_000, cache_read: 800_000, ..usage };
        assert!((cost_usd(Some(p), cached) - 2.0).abs() < 1e-9, "without cache prices the input price applies");
        let p = Price { cache_write_per_mtok: Some(1.25), cache_read_per_mtok: Some(0.1), ..p };
        assert!((cost_usd(Some(p), cached) - (0.25 + 0.08 + 1.0)).abs() < 1e-9);
        assert_eq!(key_digest("abc").len(), 64);
    }
}

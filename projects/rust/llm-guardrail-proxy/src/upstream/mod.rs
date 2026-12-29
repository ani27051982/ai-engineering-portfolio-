// Author: Animesh Kumar Dubey

//! Upstream providers and the routing between them: retries with backoff for failures
//! that happen before any byte reached the caller, a circuit breaker per upstream, and
//! fallback to the policy's next upstream that speaks the same protocol.

pub mod breaker;
pub mod http;
pub mod standin;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use parking_lot::RwLock;
use serde::Serialize;
use serde_json::Value;
use tracing::warn;

use crate::policy::{PolicySet, UpstreamKind, UpstreamSpec};
use crate::protocol::Protocol;
use breaker::{CircuitBreaker, Clock, SystemClock, backoff};

/// Reads an environment variable (provider keys).
pub type EnvLookup = Arc<dyn Fn(&str) -> Option<String> + Send + Sync>;

/// Bytes of a streamed reply.
pub type ByteStream = BoxStream<'static, Result<Bytes, UpstreamError>>;

/// What an upstream returned.
pub enum UpstreamReply {
    /// A complete JSON body with its status (2xx, or a client error passed through).
    Json {
        /// HTTP status.
        status: u16,
        /// Body.
        body: Value,
    },
    /// An event stream (status 200).
    Stream(ByteStream),
}

impl std::fmt::Debug for UpstreamReply {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            UpstreamReply::Json { status, .. } => write!(f, "Json({status})"),
            UpstreamReply::Stream(_) => f.write_str("Stream"),
        }
    }
}

/// A failed call.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{kind}: {message}")]
pub struct UpstreamError {
    /// `connect`, `timeout`, `status`, `protocol`.
    pub kind: &'static str,
    /// Details (never the request body).
    pub message: String,
    /// HTTP status, when the provider answered.
    pub status: Option<u16>,
    /// Whether another attempt may succeed.
    pub retryable: bool,
    /// The provider's Retry-After, if any.
    pub retry_after: Option<Duration>,
}

impl UpstreamError {
    /// A connection failure (retryable).
    pub fn connect(message: impl Into<String>) -> Self {
        Self { kind: "connect", message: message.into(), status: None, retryable: true, retry_after: None }
    }
    /// A timeout (retryable).
    pub fn timeout(message: impl Into<String>) -> Self {
        Self { kind: "timeout", message: message.into(), status: None, retryable: true, retry_after: None }
    }
    /// An error status; 408, 409, 429, 5xx and 529 are retryable.
    pub fn status(status: u16, message: impl Into<String>, retry_after: Option<Duration>) -> Self {
        let retryable = matches!(status, 408 | 409 | 429 | 500..=599);
        Self { kind: "status", message: message.into(), status: Some(status), retryable, retry_after }
    }
    /// A malformed reply.
    pub fn protocol(message: impl Into<String>) -> Self {
        Self { kind: "protocol", message: message.into(), status: None, retryable: false, retry_after: None }
    }

    /// Whether the provider itself failed: no connection, no answer in time, an answer that
    /// makes no sense, or a 5xx. A 4xx is about one request, this proxy's key or its quota:
    /// one tenant's model or burst must not open the breaker for all the others.
    pub fn is_provider_failure(&self) -> bool {
        self.status.is_none_or(|s| s >= 500)
    }
}

/// One provider.
#[async_trait]
pub trait Upstream: Send + Sync {
    /// The spec it was built from.
    fn spec(&self) -> &UpstreamSpec;
    /// Whether it can be used (its key is configured).
    fn available(&self) -> bool;
    /// Whether it speaks `protocol`.
    fn supports(&self, protocol: Protocol) -> bool;
    /// Sends one request. Client errors (4xx other than 408, 409 and 429) come back as
    /// `Ok(Json { status, .. })` so they can be passed to the caller.
    async fn send(&self, protocol: Protocol, body: &Value, stream: bool) -> Result<UpstreamReply, UpstreamError>;
}

/// An upstream with its breaker.
pub struct Entry {
    /// The provider.
    pub upstream: Arc<dyn Upstream>,
    /// Its breaker.
    pub breaker: CircuitBreaker,
}

/// How a call went.
#[derive(Debug, Clone, Default, Serialize)]
pub struct CallInfo {
    /// The upstream that answered (or the last one tried).
    pub upstream: String,
    /// Its kind (`openai`, `anthropic`, `stand-in`).
    pub kind: &'static str,
    /// Attempts across all upstreams.
    pub attempts: u32,
    /// Whether an upstream other than the first usable one answered.
    pub fallback: bool,
    /// Upstreams skipped because their breaker was open.
    pub skipped_open: Vec<String>,
    /// Time spent in upstream calls, including backoff.
    pub upstream_ms: f64,
}

/// No upstream could answer.
#[derive(Debug, Clone, thiserror::Error)]
#[error("no upstream answered: {last}")]
pub struct RouteError {
    /// What was tried.
    pub info: CallInfo,
    /// The last error.
    pub last: UpstreamError,
    /// Whether the request's time ran out.
    pub out_of_time: bool,
}

/// The time a request has for its calls.
#[derive(Debug, Clone, Copy)]
pub struct TimeLimit {
    total: Duration,
    until: Instant,
}

impl TimeLimit {
    /// `total` from now on.
    pub fn new(total: Duration) -> Self {
        Self { total, until: Instant::now() + total }
    }
}

/// Settings of the retry loop.
#[derive(Debug, Clone, Copy)]
pub struct RetrySettings {
    /// First backoff.
    pub base: Duration,
    /// Largest backoff (also caps Retry-After).
    pub cap: Duration,
}

impl Default for RetrySettings {
    fn default() -> Self {
        Self { base: Duration::from_millis(200), cap: Duration::from_secs(5) }
    }
}

/// The upstreams of the current policy set, rebuilt on reload. Breakers survive a
/// reload when the upstream's spec did not change.
pub struct Registry {
    entries: RwLock<HashMap<String, Arc<Entry>>>,
    env: EnvLookup,
    clock: Arc<dyn Clock>,
    retry: RetrySettings,
}

impl std::fmt::Debug for Registry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Registry").field("upstreams", &self.entries.read().keys().collect::<Vec<_>>()).finish()
    }
}

/// State of one upstream, for the admin API.
#[derive(Debug, Clone, Serialize)]
pub struct UpstreamStatus {
    /// Id.
    pub id: String,
    /// Kind.
    pub kind: &'static str,
    /// Base URL.
    pub base_url: Option<String>,
    /// Whether its key is configured.
    pub available: bool,
    /// Breaker state.
    pub breaker: &'static str,
    /// Consecutive failures.
    pub failures: u32,
}

impl Registry {
    /// A registry that reads provider keys through `env`.
    pub fn new(env: EnvLookup, retry: RetrySettings) -> Self {
        Self { entries: RwLock::new(HashMap::new()), env, clock: Arc::new(SystemClock), retry }
    }

    /// Reads keys from the process environment.
    pub fn from_process_env(retry: RetrySettings) -> Self {
        Self::new(Arc::new(|name| std::env::var(name).ok().filter(|v| !v.is_empty())), retry)
    }

    /// Builds or updates the upstreams from a policy set.
    pub fn sync(&self, set: &PolicySet) {
        let mut entries = self.entries.write();
        let mut next = HashMap::new();
        for spec in &set.file.upstreams {
            if let Some(e) = entries.get(&spec.id) {
                if e.upstream.spec() == spec {
                    next.insert(spec.id.clone(), e.clone());
                    continue;
                }
            }
            let upstream: Arc<dyn Upstream> = match spec.kind {
                UpstreamKind::Standin => Arc::new(standin::StandinUpstream::new(spec.clone())),
                UpstreamKind::Openai | UpstreamKind::Anthropic => {
                    let key = spec.api_key_env.as_deref().map(|name| (self.env)(name));
                    Arc::new(http::HttpUpstream::new(spec.clone(), key))
                }
            };
            let breaker = CircuitBreaker::new(
                spec.breaker.failure_threshold,
                Duration::from_millis(spec.breaker.open_ms),
                self.clock.clone(),
            );
            next.insert(spec.id.clone(), Arc::new(Entry { upstream, breaker }));
        }
        *entries = next;
    }

    /// Replaces an upstream (tests).
    pub fn insert(&self, upstream: Arc<dyn Upstream>) {
        let spec = upstream.spec().clone();
        let breaker = CircuitBreaker::new(
            spec.breaker.failure_threshold,
            Duration::from_millis(spec.breaker.open_ms),
            self.clock.clone(),
        );
        self.entries.write().insert(spec.id.clone(), Arc::new(Entry { upstream, breaker }));
    }

    /// An entry by id.
    pub fn get(&self, id: &str) -> Option<Arc<Entry>> {
        self.entries.read().get(id).cloned()
    }

    /// Status of every upstream, sorted by id.
    pub fn status(&self) -> Vec<UpstreamStatus> {
        let mut v: Vec<UpstreamStatus> = self
            .entries
            .read()
            .values()
            .map(|e| UpstreamStatus {
                id: e.upstream.spec().id.clone(),
                kind: e.upstream.spec().kind.as_str(),
                base_url: e.upstream.spec().base_url.clone(),
                available: e.upstream.available(),
                breaker: e.breaker.state(),
                failures: e.breaker.failures(),
            })
            .collect();
        v.sort_by(|a, b| a.id.cmp(&b.id));
        v
    }

    /// Calls the policy's upstreams in order until one answers, or until the time `limit` is
    /// over. Each upstream gets an equal share of the time that is left, so one that hangs
    /// still leaves time for the next.
    ///
    /// Only failures of the provider itself count for its breaker, see
    /// [`UpstreamError::is_provider_failure`]. A call that this request cut off counts only
    /// if the provider had about as long as it ever gets: its own time limit, or its share
    /// of a whole request.
    pub async fn call(
        &self,
        order: &[String],
        protocol: Protocol,
        body: &Value,
        stream: bool,
        limit: Option<TimeLimit>,
    ) -> Result<(UpstreamReply, CallInfo), Box<RouteError>> {
        let started = Instant::now();
        let mut info = CallInfo::default();
        let mut last = UpstreamError::connect("no upstream of this policy speaks this protocol or is configured");
        let mut first_usable = true;
        let seed = started.elapsed().as_nanos() as u64 ^ (body.to_string().len() as u64).rotate_left(17);
        let entries: Vec<Arc<Entry>> = order
            .iter()
            .filter_map(|id| self.get(id))
            .filter(|e| e.upstream.supports(protocol) && e.upstream.available())
            .collect();
        for (i, entry) in entries.iter().enumerate() {
            let up = &entry.upstream;
            let id = &up.spec().id;
            let Some(mut permit) = entry.breaker.permit() else {
                info.skipped_open.push(id.clone());
                last = UpstreamError::connect(format!("circuit breaker of {id} is open"));
                first_usable = false;
                continue;
            };
            let until = limit.map(|l| {
                let now = Instant::now();
                now + l.until.saturating_duration_since(now) / (entries.len() - i) as u32
            });
            let own_limit = if stream { up.spec().first_byte_timeout_ms } else { up.spec().timeout_ms };
            let share = limit.map_or(Duration::MAX, |l| l.total / entries.len() as u32);
            let long_enough = Duration::from_millis(own_limit).min(share).mul_f64(0.9);
            info.upstream = id.clone();
            info.kind = up.spec().kind.as_str();
            info.fallback = !first_usable;
            first_usable = false;
            let max_attempts = up.spec().max_retries + 1;
            for attempt in 1..=max_attempts {
                info.attempts += 1;
                let send = up.send(protocol, body, stream);
                let asked = Instant::now();
                let mut cut_short = false;
                let result = match until {
                    Some(t) => tokio::time::timeout_at(t.into(), send).await.unwrap_or_else(|_| {
                        cut_short = asked.elapsed() < long_enough;
                        Err(UpstreamError::timeout("no answer within this request's time limit"))
                    }),
                    None => send.await,
                };
                let e = match result {
                    Ok(reply) => {
                        match reply {
                            UpstreamReply::Json { .. } => permit.success(),
                            UpstreamReply::Stream(_) => permit.opened(),
                        }
                        info.upstream_ms = started.elapsed().as_secs_f64() * 1000.0;
                        return Ok((reply, info));
                    }
                    Err(e) => e,
                };
                if e.is_provider_failure() && !cut_short {
                    permit.failure();
                } else {
                    drop(permit);
                }
                warn!(upstream = %id, attempt, error = %e, "upstream call failed");
                let wait = e
                    .retry_after
                    .unwrap_or_else(|| backoff(attempt, self.retry.base, self.retry.cap, seed))
                    .min(self.retry.cap);
                let retry = e.retryable && attempt < max_attempts && until.is_none_or(|t| Instant::now() + wait < t);
                last = e;
                if !retry {
                    break;
                }
                // Not held while waiting: other requests may probe meanwhile.
                tokio::time::sleep(wait).await;
                match entry.breaker.permit() {
                    Some(p) => permit = p,
                    None => break,
                }
            }
        }
        info.upstream_ms = started.elapsed().as_secs_f64() * 1000.0;
        let out_of_time = limit.is_some_and(|l| Instant::now() >= l.until);
        Err(Box::new(RouteError { info, last, out_of_time }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering};

    /// An upstream that fails `fail_first` times with `status`, then answers.
    struct Flaky {
        spec: UpstreamSpec,
        fail_first: u32,
        status: u16,
        calls: AtomicU32,
        hangs: bool,
    }

    #[async_trait]
    impl Upstream for Flaky {
        fn spec(&self) -> &UpstreamSpec {
            &self.spec
        }
        fn available(&self) -> bool {
            true
        }
        fn supports(&self, p: Protocol) -> bool {
            p == Protocol::ChatCompletions
        }
        async fn send(&self, _: Protocol, _: &Value, _: bool) -> Result<UpstreamReply, UpstreamError> {
            let n = self.calls.fetch_add(1, Ordering::SeqCst);
            if self.hangs {
                std::future::pending::<()>().await;
            }
            if n < self.fail_first {
                Err(UpstreamError::status(self.status, "boom", None))
            } else {
                Ok(UpstreamReply::Json { status: 200, body: serde_json::json!({"from": self.spec.id}) })
            }
        }
    }

    fn spec(id: &str, retries: u32, threshold: u32) -> UpstreamSpec {
        let mut s: UpstreamSpec = serde_yaml::from_str(&format!("{{id: {id}, kind: openai}}")).unwrap();
        s.max_retries = retries;
        s.breaker.failure_threshold = threshold;
        s
    }

    fn registry(ups: Vec<Flaky>) -> (Registry, Vec<Arc<Flaky>>) {
        let r = Registry::new(
            Arc::new(|_| None),
            RetrySettings { base: Duration::from_millis(1), cap: Duration::from_millis(5) },
        );
        let mut handles = Vec::new();
        for u in ups {
            let a = Arc::new(u);
            handles.push(a.clone());
            r.insert(a);
        }
        (r, handles)
    }

    fn flaky(id: &str, fail_first: u32, status: u16, retries: u32, threshold: u32) -> Flaky {
        Flaky { spec: spec(id, retries, threshold), fail_first, status, calls: AtomicU32::new(0), hangs: false }
    }

    fn from(reply: &UpstreamReply) -> String {
        match reply {
            UpstreamReply::Json { body, .. } => body["from"].as_str().unwrap().to_string(),
            UpstreamReply::Stream(_) => "stream".into(),
        }
    }

    #[tokio::test]
    async fn retries_transient_errors_then_succeeds() {
        let (r, h) = registry(vec![flaky("a", 2, 503, 2, 10)]);
        let (reply, info) = r.call(&["a".into()], Protocol::ChatCompletions, &Value::Null, false, None).await.unwrap();
        assert_eq!(from(&reply), "a");
        assert_eq!((info.attempts, info.fallback), (3, false));
        assert_eq!(h[0].calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn falls_back_after_retries_are_exhausted() {
        let (r, _) = registry(vec![flaky("a", 99, 502, 1, 10), flaky("b", 0, 200, 0, 10)]);
        let (reply, info) =
            r.call(&["a".into(), "b".into()], Protocol::ChatCompletions, &Value::Null, false, None).await.unwrap();
        assert_eq!(from(&reply), "b");
        assert_eq!((info.attempts, info.fallback, info.upstream.as_str()), (3, true, "b"));
    }

    #[tokio::test]
    async fn non_retryable_errors_are_not_retried() {
        let (r, h) = registry(vec![flaky("a", 99, 401, 3, 10)]);
        let err = r.call(&["a".into()], Protocol::ChatCompletions, &Value::Null, false, None).await.unwrap_err();
        assert_eq!(err.last.status, Some(401));
        assert_eq!(h[0].calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn an_open_breaker_is_skipped_until_it_cools_down() {
        let (r, h) = registry(vec![flaky("a", 99, 500, 0, 2), flaky("b", 0, 200, 0, 10)]);
        let order = ["a".to_string(), "b".to_string()];
        for _ in 0..2 {
            r.call(&order, Protocol::ChatCompletions, &Value::Null, false, None).await.unwrap();
        }
        assert_eq!(r.get("a").unwrap().breaker.state(), "open");
        let (_, info) = r.call(&order, Protocol::ChatCompletions, &Value::Null, false, None).await.unwrap();
        assert_eq!(info.skipped_open, vec!["a".to_string()]);
        assert_eq!(h[0].calls.load(Ordering::SeqCst), 2, "no call while open");
        assert!(r.status().iter().any(|s| s.id == "a" && s.breaker == "open"));
    }

    #[tokio::test]
    async fn a_cancelled_probe_does_not_keep_the_breaker_open() {
        let mut u = flaky("a", 1, 500, 0, 1);
        u.spec.breaker.open_ms = 20;
        let (r, _) = registry(vec![u]);
        let order = ["a".to_string()];
        r.call(&order, Protocol::ChatCompletions, &Value::Null, false, None).await.unwrap_err();
        tokio::time::sleep(Duration::from_millis(30)).await;
        // The probe is cancelled while it waits, as when the client goes away.
        let entry = r.get("a").unwrap();
        drop(entry.breaker.permit().expect("the probe"));
        r.call(&order, Protocol::ChatCompletions, &Value::Null, false, None).await.expect("the next call goes through");
    }

    #[tokio::test]
    async fn an_upstream_that_hangs_leaves_time_for_the_next() {
        let mut a = flaky("a", 0, 200, 2, 10);
        a.hangs = true;
        let (r, _) = registry(vec![a, flaky("b", 0, 200, 0, 10)]);
        let order = ["a".to_string(), "b".to_string()];
        let limit = Some(TimeLimit::new(Duration::from_millis(400)));
        let (reply, info) = r.call(&order, Protocol::ChatCompletions, &Value::Null, false, limit).await.unwrap();
        assert_eq!((from(&reply).as_str(), info.attempts), ("b", 2));
        assert!((150.0..390.0).contains(&info.upstream_ms), "{}", info.upstream_ms);
        let limit = Some(TimeLimit::new(Duration::from_millis(100)));
        let e = r.call(&order[..1], Protocol::ChatCompletions, &Value::Null, false, limit).await.unwrap_err();
        assert!(e.out_of_time && e.last.kind == "timeout");
    }

    #[tokio::test]
    async fn only_failures_of_the_provider_open_its_breaker() {
        for (status, state) in [(401, "closed"), (403, "closed"), (409, "closed"), (429, "closed"), (529, "open")] {
            let (r, _) = registry(vec![flaky("a", 99, status, 0, 2)]);
            for _ in 0..4 {
                let call = r.call(&["a".into()], Protocol::ChatCompletions, &Value::Null, false, None).await;
                assert!(call.is_err());
            }
            assert_eq!(r.get("a").unwrap().breaker.state(), state, "{status}");
        }
    }

    #[tokio::test]
    async fn a_call_cut_off_by_its_own_request_counts_only_after_a_full_share_of_time() {
        // `spent` of the 400 ms are over when the call starts, as before a repair call.
        for (upstreams, spent, failures) in [(1, 0, 1), (2, 0, 1), (1, 250, 0)] {
            let mut a = flaky("a", 0, 200, 0, 10);
            a.hangs = true;
            let (r, _) = registry(vec![a, flaky("b", 0, 200, 0, 10)]);
            let limit = TimeLimit::new(Duration::from_millis(400));
            tokio::time::sleep(Duration::from_millis(spent)).await;
            let order = &["a".to_string(), "b".to_string()][..upstreams];
            let _ = r.call(order, Protocol::ChatCompletions, &Value::Null, false, Some(limit)).await;
            assert_eq!(r.get("a").unwrap().breaker.failures(), failures, "{upstreams} upstreams, {spent} ms spent");
        }
    }

    #[tokio::test]
    async fn unsupported_protocols_and_unknown_ids_are_skipped() {
        let (r, _) = registry(vec![flaky("a", 0, 200, 0, 10)]);
        let err = r.call(&["x".into(), "a".into()], Protocol::Messages, &Value::Null, false, None).await.unwrap_err();
        assert_eq!(err.info.attempts, 0);
    }

    #[test]
    fn status_errors_classify_retryability() {
        assert!(UpstreamError::status(429, "", None).retryable);
        assert!(UpstreamError::status(529, "", None).retryable);
        assert!(!UpstreamError::status(400, "", None).retryable);
        assert!(UpstreamError::timeout("").retryable && !UpstreamError::protocol("").retryable);
    }

    #[test]
    fn sync_builds_from_policies_and_keeps_unchanged_breakers() {
        let r = Registry::new(
            Arc::new(|name| (name == "OPENAI_API_KEY").then(|| "test-key".to_string())),
            RetrySettings::default(),
        );
        let set = PolicySet::example();
        r.sync(&set);
        let st = r.status();
        assert_eq!(st.iter().map(|s| s.id.as_str()).collect::<Vec<_>>(), ["anthropic", "openai", "standin"]);
        assert!(st.iter().find(|s| s.id == "openai").unwrap().available);
        assert!(!st.iter().find(|s| s.id == "anthropic").unwrap().available, "no key, unavailable");
        let before = r.get("openai").unwrap();
        before.breaker.on_failure();
        r.sync(&set);
        assert!(Arc::ptr_eq(&before, &r.get("openai").unwrap()));
    }
}

// Author: Animesh Kumar Dubey

//! Redis: the search and answer cache keyed by collection version, and the per API key
//! rate limit (a token bucket in one Lua script). Without Redis the limit runs in
//! process and nothing is cached. Every Redis call has a short timeout and fails open.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use redis::AsyncCommands;
use redis::aio::ConnectionManager;
use sha2::{Digest, Sha256};
use tracing::{info, warn};

/// Token bucket as a Lua script: refills at `rate` tokens per second up to `burst`,
/// takes `cost`, and answers `{allowed, tokens_left, retry_after_ms}`. Uses the
/// server's clock (`TIME`), so replicas with skewed clocks share one bucket correctly.
pub const TOKEN_BUCKET_LUA: &str = r#"
local rate = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local data = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(data[1])
local ts = tonumber(data[2])
if tokens == nil or ts == nil then
  tokens = burst
  ts = now
end
local elapsed = math.max(0, now - ts)
tokens = math.min(burst, tokens + elapsed * rate / 1000)
local allowed = 0
local retry = 0
if tokens >= cost then
  tokens = tokens - cost
  allowed = 1
else
  retry = math.ceil((cost - tokens) * 1000 / rate)
end
redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', tostring(now))
redis.call('PEXPIRE', KEYS[1], math.ceil(burst * 1000 / rate) + 1000)
return {allowed, math.floor(tokens), retry}
"#;

/// Outcome of a rate limit check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Decision {
    /// The request may proceed.
    pub allowed: bool,
    /// Whole tokens left after this request.
    pub remaining: u64,
    /// When refused, milliseconds until a token is available.
    pub retry_after_ms: u64,
}

/// A stable, non-reversible id for an API key (first 16 hex chars of its SHA-256),
/// used in Redis keys and logs so the key itself is never stored.
pub fn key_id(api_key: &str) -> String {
    hex::encode(&Sha256::digest(api_key.as_bytes())[..8])
}

/// In-process token bucket, used when Redis is not configured.
#[derive(Debug)]
pub struct LocalLimiter {
    rate: f64,
    burst: f64,
    buckets: Mutex<HashMap<String, (f64, Instant)>>,
}

impl LocalLimiter {
    /// `rate` tokens per second, at most `burst` saved up.
    pub fn new(rate: f64, burst: u32) -> Self {
        Self { rate, burst: f64::from(burst.max(1)), buckets: Mutex::new(HashMap::new()) }
    }

    /// Takes one token for `key` at time `now`.
    pub fn check_at(&self, key: &str, now: Instant) -> Decision {
        let mut g = self.buckets.lock();
        let (tokens, ts) = g.entry(key.to_string()).or_insert((self.burst, now));
        let elapsed = now.saturating_duration_since(*ts).as_secs_f64();
        *tokens = (*tokens + elapsed * self.rate).min(self.burst);
        *ts = now;
        if *tokens >= 1.0 {
            *tokens -= 1.0;
            Decision { allowed: true, remaining: *tokens as u64, retry_after_ms: 0 }
        } else {
            let wait = ((1.0 - *tokens) / self.rate * 1000.0).ceil() as u64;
            Decision { allowed: false, remaining: 0, retry_after_ms: wait }
        }
    }

    /// Takes one token for `key` now.
    pub fn check(&self, key: &str) -> Decision {
        self.check_at(key, Instant::now())
    }
}

/// Redis client for the cache and the shared rate limit.
#[derive(Clone)]
pub struct RedisCache {
    /// Empty until the first connection succeeds; the manager reconnects by itself later.
    conn: Arc<OnceLock<ConnectionManager>>,
    prefix: String,
    timeout: Duration,
    script: redis::Script,
}

impl std::fmt::Debug for RedisCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedisCache").field("prefix", &self.prefix).finish()
    }
}

impl RedisCache {
    /// Connects (`redis://` or `rediss://` for TLS; the database index is the URL path).
    pub async fn connect(url: &str, prefix: &str) -> Result<Self, redis::RedisError> {
        Self::connect_with_ca(url, prefix, None).await
    }

    /// Like [`RedisCache::connect`], trusting `ca_pem` (PEM) instead of the bundled
    /// web PKI roots for `rediss://`, as needed for Memorystore's private CA.
    pub async fn connect_with_ca(url: &str, prefix: &str, ca_pem: Option<&[u8]>) -> Result<Self, redis::RedisError> {
        let cache = Self::new(prefix);
        let _ = cache.conn.set(Self::open(Self::client(url, ca_pem)?).await?);
        Ok(cache)
    }

    /// Like [`RedisCache::connect_with_ca`], but an unreachable server is no error: every
    /// call fails (and the callers do without) until a background task has connected.
    pub async fn connect_or_retry(
        url: &str,
        prefix: &str,
        ca_pem: Option<&[u8]>,
        retry_every: Duration,
    ) -> Result<Self, redis::RedisError> {
        let cache = Self::new(prefix);
        let client = Self::client(url, ca_pem)?;
        match Self::open(client.clone()).await {
            Ok(conn) => {
                let _ = cache.conn.set(conn);
            }
            Err(e) => {
                warn!(error = %e, "Redis is not reachable; starting without it and trying again");
                let slot = Arc::downgrade(&cache.conn);
                tokio::spawn(async move {
                    while slot.strong_count() > 0 {
                        tokio::time::sleep(retry_every).await;
                        if let Ok(conn) = Self::open(client.clone()).await {
                            info!("connected to Redis");
                            if let Some(slot) = slot.upgrade() {
                                let _ = slot.set(conn);
                            }
                            return;
                        }
                    }
                });
            }
        }
        Ok(cache)
    }

    fn new(prefix: &str) -> Self {
        Self {
            conn: Arc::default(),
            prefix: prefix.to_string(),
            timeout: Duration::from_millis(500),
            script: redis::Script::new(TOKEN_BUCKET_LUA),
        }
    }

    fn client(url: &str, ca_pem: Option<&[u8]>) -> Result<redis::Client, redis::RedisError> {
        match ca_pem {
            Some(pem) => redis::Client::build_with_tls(
                url,
                redis::TlsCertificates { client_tls: None, root_cert: Some(pem.to_vec()) },
            ),
            None => redis::Client::open(url),
        }
    }

    async fn open(client: redis::Client) -> Result<ConnectionManager, redis::RedisError> {
        let cfg = redis::aio::ConnectionManagerConfig::new()
            .set_connection_timeout(Duration::from_secs(5))
            .set_response_timeout(Duration::from_secs(2))
            .set_number_of_retries(2);
        tokio::time::timeout(Duration::from_secs(10), ConnectionManager::new_with_config(client, cfg))
            .await
            .map_err(|_| redis::RedisError::from((redis::ErrorKind::IoError, "timed out connecting to Redis")))?
    }

    fn conn(&self) -> redis::RedisResult<ConnectionManager> {
        self.conn.get().cloned().ok_or_else(|| (redis::ErrorKind::IoError, "not connected to Redis yet").into())
    }

    /// The configured key prefix (e.g. `vse:`).
    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    /// Full key for a cache entry.
    pub fn cache_key(
        &self,
        kind: &str,
        collection: &str,
        version: u64,
        generation: &str,
        request_hash: &str,
    ) -> String {
        cache_key(&self.prefix, kind, collection, version, generation, request_hash)
    }

    async fn with_timeout<T>(
        &self,
        f: impl std::future::Future<Output = redis::RedisResult<T>>,
    ) -> redis::RedisResult<T> {
        tokio::time::timeout(self.timeout, f)
            .await
            .map_err(|_| redis::RedisError::from((redis::ErrorKind::IoError, "Redis call timed out")))?
    }

    /// PING.
    pub async fn ping(&self) -> redis::RedisResult<()> {
        let mut c = self.conn()?;
        let pong: String = self.with_timeout(redis::cmd("PING").query_async(&mut c)).await?;
        if pong == "PONG" { Ok(()) } else { Err((redis::ErrorKind::ResponseError, "unexpected PING reply").into()) }
    }

    /// GET.
    pub async fn get(&self, key: &str) -> redis::RedisResult<Option<String>> {
        let mut c = self.conn()?;
        self.with_timeout(c.get(key)).await
    }

    /// SET with expiry.
    pub async fn set_ex(&self, key: &str, value: &str, ttl: Duration) -> redis::RedisResult<()> {
        let mut c = self.conn()?;
        self.with_timeout(c.set_ex(key, value, ttl.as_secs().max(1))).await
    }

    /// DEL (used by tests to clean up).
    pub async fn del(&self, keys: &[String]) -> redis::RedisResult<()> {
        if keys.is_empty() {
            return Ok(());
        }
        let mut c = self.conn()?;
        self.with_timeout(c.del(keys)).await
    }

    /// Keys matching a pattern (SCAN; for tests and diagnostics only).
    pub async fn scan(&self, pattern: &str) -> redis::RedisResult<Vec<String>> {
        let mut c = self.conn()?;
        let mut out = Vec::new();
        let mut cursor: u64 = 0;
        loop {
            let (next, keys): (u64, Vec<String>) = redis::cmd("SCAN")
                .arg(cursor)
                .arg("MATCH")
                .arg(pattern)
                .arg("COUNT")
                .arg(500)
                .query_async(&mut c)
                .await?;
            out.extend(keys);
            if next == 0 {
                break;
            }
            cursor = next;
        }
        Ok(out)
    }

    /// Runs the token bucket for an API key id.
    pub async fn rate_limit(&self, key_id: &str, rate: f64, burst: u32) -> redis::RedisResult<Decision> {
        let mut c = self.conn()?;
        let key = format!("{}rl:{}", self.prefix, key_id);
        let mut inv = self.script.key(key);
        inv.arg(rate).arg(burst).arg(1);
        let (allowed, remaining, retry): (i64, i64, i64) = self.with_timeout(inv.invoke_async(&mut c)).await?;
        Ok(Decision { allowed: allowed == 1, remaining: remaining.max(0) as u64, retry_after_ms: retry.max(0) as u64 })
    }
}

/// `{prefix}{kind}:{collection}:v{version}:{generation}:{hash}`. A write bumps the version,
/// so old entries are never read again and expire on their own; `generation` differs
/// between a deleted collection and a new one with its name, whose versions restart at 0.
pub fn cache_key(
    prefix: &str,
    kind: &str,
    collection: &str,
    version: u64,
    generation: &str,
    request_hash: &str,
) -> String {
    format!("{prefix}{kind}:{collection}:v{version}:{generation}:{request_hash}")
}

/// Hex SHA-256 of a request's canonical JSON, the last part of a cache key.
pub fn request_hash(canonical: &serde_json::Value) -> String {
    hex::encode(Sha256::digest(canonical.to_string().as_bytes()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn local_bucket_allows_burst_then_limits_then_refills() {
        let l = LocalLimiter::new(2.0, 3);
        let t0 = Instant::now();
        for i in 0..3 {
            assert!(l.check_at("k", t0).allowed, "request {i}");
        }
        let refused = l.check_at("k", t0);
        assert!(!refused.allowed);
        assert_eq!(refused.retry_after_ms, 500);
        assert!(l.check_at("other", t0).allowed, "buckets are per key");
        assert!(l.check_at("k", t0 + Duration::from_millis(600)).allowed);
        assert!(!l.check_at("k", t0 + Duration::from_millis(700)).allowed);
    }

    #[test]
    fn cache_keys_change_with_version_and_request() {
        let a = request_hash(&json!({"k": 5, "text": "x"}));
        let b = request_hash(&json!({"k": 6, "text": "x"}));
        assert_ne!(a, b);
        let key = |version, generation| cache_key("vse:", "search", "docs", version, generation, &a);
        assert_eq!(key(3, "7-c0"), format!("vse:search:docs:v3:7-c0:{a}"));
        assert_ne!(key(3, "7-c0"), key(4, "7-c0"));
        assert_ne!(key(3, "7-c0"), key(3, "8-c1"), "a re-created collection has its own entries");
    }

    #[test]
    fn key_id_hides_the_key() {
        let id = key_id("secret-key");
        assert_eq!(id.len(), 16);
        assert!(!id.contains("secret"));
        assert_eq!(id, key_id("secret-key"));
    }
}

// Author: Animesh Kumar Dubey

//! Request rate limits and token budgets per tenant.
//!
//! With Redis both are shared by every replica and atomic: the rate limit is a token
//! bucket in one Lua script (refill computed from the Redis server's clock), and a
//! budget check is a reservation script that compares the day's and the month's usage
//! with the limits and increments both, or neither. Before the upstream call the proxy
//! reserves the estimated input tokens plus the request's `max_tokens`; afterwards it
//! settles the difference to the tokens actually used (the provider's usage, or the
//! estimate). Budget periods are UTC days and calendar months. Without Redis, or while
//! Redis is unreachable, the same logic runs in process (per replica) and the fallback
//! is counted in the metrics.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use chrono::{DateTime, Datelike, Utc};
use parking_lot::Mutex;
use redis::aio::ConnectionManager;
use serde::Serialize;
use tracing::warn;

use crate::policy::{BudgetSpec, RateSpec};

/// Token bucket: refills at `rate` per second up to `burst`, takes one. Returns
/// `{allowed, tokens_left, retry_after_ms}`.
pub const RATE_LUA: &str = r#"
local rate = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local data = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(data[1])
local ts = tonumber(data[2])
if tokens == nil or ts == nil then
  tokens = burst
  ts = now
end
tokens = math.min(burst, tokens + math.max(0, now - ts) * rate / 1000)
local allowed = 0
local retry = 0
if tokens >= 1 then
  tokens = tokens - 1
  allowed = 1
else
  retry = math.ceil((1 - tokens) * 1000 / rate)
end
redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', tostring(now))
redis.call('PEXPIRE', KEYS[1], math.ceil(burst * 1000 / rate) + 1000)
return {allowed, math.floor(tokens), retry}
"#;

/// Budget reservation over the day key and the month key: both or neither.
/// Returns `{reserved, exceeded_period (0 none, 1 day, 2 month), day_used, month_used}`.
pub const RESERVE_LUA: &str = r#"
local amount = tonumber(ARGV[1])
local d = tonumber(redis.call('GET', KEYS[1]) or '0')
local m = tonumber(redis.call('GET', KEYS[2]) or '0')
if d + amount > tonumber(ARGV[2]) then return {0, 1, d, m} end
if m + amount > tonumber(ARGV[3]) then return {0, 2, d, m} end
d = redis.call('INCRBY', KEYS[1], amount)
m = redis.call('INCRBY', KEYS[2], amount)
if redis.call('TTL', KEYS[1]) < 0 then redis.call('EXPIRE', KEYS[1], ARGV[4]) end
if redis.call('TTL', KEYS[2]) < 0 then redis.call('EXPIRE', KEYS[2], ARGV[5]) end
return {1, 0, d, m}
"#;

/// Adds `delta` (possibly negative) to both keys, never below zero, keeping their TTL.
pub const SETTLE_LUA: &str = r#"
for i = 1, 2 do
  local v = tonumber(redis.call('GET', KEYS[i]) or '0') + tonumber(ARGV[1])
  if v < 0 then v = 0 end
  if redis.call('EXISTS', KEYS[i]) == 1 then
    redis.call('SET', KEYS[i], v, 'KEEPTTL')
  else
    redis.call('SET', KEYS[i], v, 'EX', ARGV[1 + i])
  end
end
return 1
"#;

/// Outcome of a rate limit check.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct RateDecision {
    /// The request may proceed.
    pub allowed: bool,
    /// Whole requests left in the bucket.
    pub remaining: u64,
    /// When refused, milliseconds until a request is allowed.
    pub retry_after_ms: u64,
}

/// Outcome of a budget reservation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct BudgetDecision {
    /// Reserved.
    pub reserved: bool,
    /// `day` or `month` when refused.
    pub exceeded: Option<&'static str>,
    /// Tokens used today, after the reservation if it was made.
    pub day_used: u64,
    /// Tokens used this month.
    pub month_used: u64,
}

/// A tenant's usage, for the admin API.
#[derive(Debug, Clone, Serialize)]
pub struct Usage {
    /// Tenant.
    pub tenant: String,
    /// UTC day, `YYYY-MM-DD`.
    pub day: String,
    /// `YYYY-MM`.
    pub month: String,
    /// Tokens used today.
    pub day_used: u64,
    /// Daily limit.
    pub day_limit: u64,
    /// Tokens used this month.
    pub month_used: u64,
    /// Monthly limit.
    pub month_limit: u64,
    /// `redis` or `memory`.
    pub backend: &'static str,
}

/// The period keys of a moment: day `YYYYMMDD` and month `YYYYMM`.
pub fn periods(now: DateTime<Utc>) -> (String, String) {
    (now.format("%Y%m%d").to_string(), format!("{:04}{:02}", now.year(), now.month()))
}

#[derive(Debug, Default)]
struct Local {
    buckets: HashMap<String, (f64, Instant)>,
    usage: HashMap<String, u64>,
}

/// Rate limits and budgets, in Redis or in process.
pub struct Limits {
    redis: Option<ConnectionManager>,
    prefix: String,
    local: Mutex<Local>,
    timeout: Duration,
    rate: redis::Script,
    reserve: redis::Script,
    settle: redis::Script,
    fallbacks: std::sync::atomic::AtomicU64,
}

impl std::fmt::Debug for Limits {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Limits").field("backend", &self.backend()).field("prefix", &self.prefix).finish()
    }
}

/// Connects to Redis (`redis://` or `rediss://`; the database index is the URL path),
/// trusting `ca_pem` instead of the public roots when given (Memorystore's private CA).
pub async fn connect_redis(url: &str, ca_pem: Option<&[u8]>) -> Result<ConnectionManager, redis::RedisError> {
    let client = match ca_pem {
        Some(pem) => redis::Client::build_with_tls(
            url,
            redis::TlsCertificates { client_tls: None, root_cert: Some(pem.to_vec()) },
        )?,
        None => redis::Client::open(url)?,
    };
    let cfg = redis::aio::ConnectionManagerConfig::new()
        .set_connection_timeout(Duration::from_secs(5))
        .set_response_timeout(Duration::from_secs(2))
        .set_number_of_retries(2);
    tokio::time::timeout(Duration::from_secs(10), ConnectionManager::new_with_config(client, cfg))
        .await
        .map_err(|_| redis::RedisError::from((redis::ErrorKind::IoError, "timed out connecting to Redis")))?
}

impl Limits {
    /// In-process limits only.
    pub fn local() -> Self {
        Self::with_redis(None, "guard:")
    }

    /// Limits in Redis under `prefix`, falling back to process memory on errors.
    pub fn with_redis(redis: Option<ConnectionManager>, prefix: &str) -> Self {
        Self {
            redis,
            prefix: prefix.to_string(),
            local: Mutex::new(Local::default()),
            timeout: Duration::from_millis(500),
            rate: redis::Script::new(RATE_LUA),
            reserve: redis::Script::new(RESERVE_LUA),
            settle: redis::Script::new(SETTLE_LUA),
            fallbacks: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// `redis` or `memory`.
    pub fn backend(&self) -> &'static str {
        if self.redis.is_some() { "redis" } else { "memory" }
    }

    /// Times Redis failed and the in-process fallback answered.
    pub fn fallbacks(&self) -> u64 {
        self.fallbacks.load(std::sync::atomic::Ordering::Relaxed)
    }

    fn fell_back(&self, what: &str, e: &dyn std::fmt::Display) {
        self.fallbacks.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        warn!(error = %e, what, "redis unavailable; using the in-process limit");
    }

    fn keys(&self, tenant: &str, now: DateTime<Utc>) -> (String, String) {
        let (d, m) = periods(now);
        (format!("{}budget:{tenant}:d:{d}", self.prefix), format!("{}budget:{tenant}:m:{m}", self.prefix))
    }

    /// Takes one request from the tenant's bucket.
    pub async fn check_rate(&self, tenant: &str, spec: &RateSpec) -> RateDecision {
        if let Some(conn) = &self.redis {
            let mut conn = conn.clone();
            let key = format!("{}rl:{tenant}", self.prefix);
            let mut inv = self.rate.key(&key);
            inv.arg(spec.rps).arg(spec.burst);
            let call = inv.invoke_async::<(i64, i64, i64)>(&mut conn);
            match tokio::time::timeout(self.timeout, call).await {
                Ok(Ok((a, left, retry))) => {
                    return RateDecision {
                        allowed: a == 1,
                        remaining: left.max(0) as u64,
                        retry_after_ms: retry.max(0) as u64,
                    };
                }
                Ok(Err(e)) => self.fell_back("rate", &e),
                Err(_) => self.fell_back("rate", &"timeout"),
            }
        }
        self.local_rate(tenant, spec, Instant::now())
    }

    fn local_rate(&self, tenant: &str, spec: &RateSpec, now: Instant) -> RateDecision {
        let burst = f64::from(spec.burst.max(1));
        let mut g = self.local.lock();
        let (tokens, ts) = g.buckets.entry(tenant.to_string()).or_insert((burst, now));
        *tokens = (*tokens + now.saturating_duration_since(*ts).as_secs_f64() * spec.rps).min(burst);
        *ts = now;
        if *tokens >= 1.0 {
            *tokens -= 1.0;
            RateDecision { allowed: true, remaining: *tokens as u64, retry_after_ms: 0 }
        } else {
            RateDecision {
                allowed: false,
                remaining: 0,
                retry_after_ms: ((1.0 - *tokens) / spec.rps * 1000.0).ceil() as u64,
            }
        }
    }

    /// Reserves `amount` tokens of the tenant's day and month, or refuses.
    pub async fn reserve(&self, tenant: &str, spec: &BudgetSpec, amount: u64, now: DateTime<Utc>) -> BudgetDecision {
        let (dk, mk) = self.keys(tenant, now);
        if let Some(conn) = &self.redis {
            let mut conn = conn.clone();
            let mut inv = self.reserve.key(&dk);
            inv.key(&mk).arg(amount).arg(spec.daily_tokens).arg(spec.monthly_tokens).arg(2 * 86_400).arg(35 * 86_400);
            let call = inv.invoke_async::<(i64, i64, i64, i64)>(&mut conn);
            match tokio::time::timeout(self.timeout, call).await {
                Ok(Ok((ok, which, d, m))) => {
                    return BudgetDecision {
                        reserved: ok == 1,
                        exceeded: match which {
                            1 => Some("day"),
                            2 => Some("month"),
                            _ => None,
                        },
                        day_used: d.max(0) as u64,
                        month_used: m.max(0) as u64,
                    };
                }
                Ok(Err(e)) => self.fell_back("reserve", &e),
                Err(_) => self.fell_back("reserve", &"timeout"),
            }
        }
        let mut g = self.local.lock();
        let d = g.usage.get(&dk).copied().unwrap_or(0);
        let m = g.usage.get(&mk).copied().unwrap_or(0);
        if d + amount > spec.daily_tokens {
            return BudgetDecision { reserved: false, exceeded: Some("day"), day_used: d, month_used: m };
        }
        if m + amount > spec.monthly_tokens {
            return BudgetDecision { reserved: false, exceeded: Some("month"), day_used: d, month_used: m };
        }
        g.usage.insert(dk, d + amount);
        g.usage.insert(mk, m + amount);
        BudgetDecision { reserved: true, exceeded: None, day_used: d + amount, month_used: m + amount }
    }

    /// Corrects a reservation made at `reserved_at` by `delta` tokens.
    pub async fn settle(&self, tenant: &str, reserved_at: DateTime<Utc>, delta: i64) {
        if delta == 0 {
            return;
        }
        let (dk, mk) = self.keys(tenant, reserved_at);
        if let Some(conn) = &self.redis {
            let mut conn = conn.clone();
            let mut inv = self.settle.key(&dk);
            inv.key(&mk).arg(delta).arg(2 * 86_400).arg(35 * 86_400);
            let call = inv.invoke_async::<i64>(&mut conn);
            match tokio::time::timeout(self.timeout, call).await {
                Ok(Ok(_)) => return,
                Ok(Err(e)) => self.fell_back("settle", &e),
                Err(_) => self.fell_back("settle", &"timeout"),
            }
        }
        let mut g = self.local.lock();
        for k in [dk, mk] {
            let v = g.usage.entry(k).or_insert(0);
            *v = (*v as i64 + delta).max(0) as u64;
        }
    }

    /// A tenant's usage today and this month.
    pub async fn usage(&self, tenant: &str, spec: &BudgetSpec, now: DateTime<Utc>) -> Usage {
        let (dk, mk) = self.keys(tenant, now);
        let mut values = None;
        if let Some(conn) = &self.redis {
            let mut conn = conn.clone();
            let mut cmd = redis::cmd("MGET");
            cmd.arg(&dk).arg(&mk);
            let call = cmd.query_async::<(Option<u64>, Option<u64>)>(&mut conn);
            match tokio::time::timeout(self.timeout, call).await {
                Ok(Ok((d, m))) => values = Some((d.unwrap_or(0), m.unwrap_or(0))),
                Ok(Err(e)) => self.fell_back("usage", &e),
                Err(_) => self.fell_back("usage", &"timeout"),
            }
        }
        let (day_used, month_used) = values.unwrap_or_else(|| {
            let g = self.local.lock();
            (g.usage.get(&dk).copied().unwrap_or(0), g.usage.get(&mk).copied().unwrap_or(0))
        });
        Usage {
            tenant: tenant.to_string(),
            day: now.format("%Y-%m-%d").to_string(),
            month: now.format("%Y-%m").to_string(),
            day_used,
            day_limit: spec.daily_tokens,
            month_used,
            month_limit: spec.monthly_tokens,
            backend: self.backend(),
        }
    }

    /// Whether Redis answers (for `/readyz`); `None` without Redis.
    pub async fn redis_ok(&self) -> Option<bool> {
        let conn = self.redis.as_ref()?;
        let mut conn = conn.clone();
        let cmd = redis::cmd("PING");
        let ping = cmd.query_async::<String>(&mut conn);
        Some(matches!(tokio::time::timeout(self.timeout, ping).await, Ok(Ok(_))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn local_bucket_refills_over_time() {
        let l = Limits::local();
        let spec = RateSpec { rps: 2.0, burst: 2 };
        let t0 = Instant::now();
        assert!(l.local_rate("t", &spec, t0).allowed);
        assert!(l.local_rate("t", &spec, t0).allowed);
        let refused = l.local_rate("t", &spec, t0);
        assert!(!refused.allowed && refused.retry_after_ms > 0 && refused.retry_after_ms <= 500);
        assert!(l.local_rate("t", &spec, t0 + Duration::from_millis(600)).allowed);
        assert!(l.local_rate("other", &spec, t0).allowed, "buckets are per tenant");
    }

    #[tokio::test]
    async fn budget_reserves_both_periods_or_neither_and_settles() {
        let l = Limits::local();
        let spec = BudgetSpec { daily_tokens: 100, monthly_tokens: 150 };
        let day1 = Utc.with_ymd_and_hms(2026, 3, 1, 10, 0, 0).unwrap();
        let day2 = Utc.with_ymd_and_hms(2026, 3, 2, 10, 0, 0).unwrap();
        assert!(l.reserve("t", &spec, 80, day1).await.reserved);
        let over = l.reserve("t", &spec, 30, day1).await;
        assert_eq!((over.reserved, over.exceeded), (false, Some("day")));
        l.settle("t", day1, -50).await; // used 30 of the 80 reserved
        assert!(l.reserve("t", &spec, 30, day1).await.reserved);
        let u = l.usage("t", &spec, day1).await;
        assert_eq!((u.day_used, u.month_used), (60, 60));
        assert!(l.reserve("t", &spec, 90, day2).await.reserved, "a new day");
        let over = l.reserve("t", &spec, 10, day2).await;
        assert_eq!(over.exceeded, Some("month"));
        assert_eq!(l.usage("t", &spec, day2).await.month_used, 150);
        l.settle("t", day2, -1000).await;
        assert_eq!(l.usage("t", &spec, day2).await.day_used, 0, "never below zero");
    }

    #[test]
    fn period_keys_are_utc_day_and_month() {
        let t = Utc.with_ymd_and_hms(2026, 12, 31, 23, 59, 0).unwrap();
        assert_eq!(periods(t), ("20261231".into(), "202612".into()));
        let l = Limits::local();
        assert_eq!(l.keys("acme", t).0, "guard:budget:acme:d:20261231");
        assert_eq!(l.backend(), "memory");
    }
}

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
//! is counted in the metrics. A lost connection is dropped at once, so requests do not
//! wait for it, and a background task connects again; it also does so when Redis was not
//! there yet at startup.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use chrono::{DateTime, Datelike, Utc};
use parking_lot::{Mutex, RwLock};
use prometheus::IntCounter;
use redis::aio::ConnectionManager;
use serde::Serialize;
use tracing::{info, warn};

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
    /// Where it was reserved, `redis` or `memory`; [`Limits::settle`] needs it.
    pub backend: &'static str,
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
    /// Which of the two counted: `redis`, or `memory` (this replica only).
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

/// Longest wait for one Redis command before the in-process logic answers.
const COMMAND_TIMEOUT: Duration = Duration::from_millis(500);

/// Seconds the day's and the month's budget keys live.
const DAY_TTL: i64 = 2 * 86_400;
const MONTH_TTL: i64 = 35 * 86_400;

/// The shared connection, replaced when it is lost.
struct Shared {
    /// To connect again; without it a connection given by the caller is kept.
    client: Option<redis::Client>,
    conn: RwLock<Option<ConnectionManager>>,
    connecting: AtomicBool,
    settle: redis::Script,
    /// Corrections of reservations in Redis, by day and month key, that wait for a connection.
    unsettled: Mutex<HashMap<(String, String), i64>>,
}

impl Shared {
    /// Applies a correction; `None` without a connection.
    async fn settle(&self, dk: &str, mk: &str, delta: i64) -> Option<redis::RedisResult<i64>> {
        let mut conn = self.conn.read().clone()?;
        let mut inv = self.settle.key(dk);
        inv.key(mk).arg(delta).arg(DAY_TTL).arg(MONTH_TTL);
        Some(timed(inv.invoke_async::<i64>(&mut conn)).await)
    }

    /// Keeps a correction for the next connection.
    fn keep(&self, dk: String, mk: String, delta: i64) {
        *self.unsettled.lock().entry((dk, mk)).or_insert(0) += delta;
    }

    /// Applies the corrections that waited; those the connection does not last for wait on.
    async fn settle_waiting(&self) {
        let waiting = std::mem::take(&mut *self.unsettled.lock());
        for ((dk, mk), delta) in waiting {
            if self.settle(&dk, &mk, delta).await.is_none() {
                self.keep(dk, mk, delta);
            }
        }
    }

    /// Connects in the background until it works or the limits are gone.
    fn reconnect(self: &Arc<Self>) {
        let Some(client) = self.client.clone() else { return };
        if self.connecting.swap(true, Ordering::AcqRel) {
            return;
        }
        let shared: Weak<Self> = Arc::downgrade(self);
        tokio::spawn(async move {
            let mut delay = Duration::from_millis(100);
            loop {
                tokio::time::sleep(delay).await;
                let result = open(client.clone()).await;
                let Some(shared) = shared.upgrade() else { return };
                match result {
                    Ok(conn) => {
                        info!("connected to redis; limits are shared again");
                        // In this order: a command that loses the connection at once must be
                        // able to start the next attempt.
                        shared.connecting.store(false, Ordering::Release);
                        *shared.conn.write() = Some(conn);
                        shared.settle_waiting().await;
                        return;
                    }
                    Err(e) => {
                        tracing::debug!(error = %e, "redis is still unreachable");
                        delay = (delay * 2).min(Duration::from_secs(2));
                    }
                }
            }
        });
    }
}

async fn timed<T>(call: impl Future<Output = redis::RedisResult<T>>) -> redis::RedisResult<T> {
    tokio::time::timeout(COMMAND_TIMEOUT, call).await.unwrap_or_else(|_| Err(timeout_error("no answer from Redis")))
}

fn timeout_error(what: &'static str) -> redis::RedisError {
    redis::RedisError::from(std::io::Error::new(std::io::ErrorKind::TimedOut, what))
}

/// Rate limits and budgets, in Redis or in process.
pub struct Limits {
    redis: Option<Arc<Shared>>,
    prefix: String,
    local: Mutex<Local>,
    rate: redis::Script,
    reserve: redis::Script,
    fallbacks: IntCounter,
}

impl std::fmt::Debug for Limits {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Limits").field("backend", &self.backend()).field("prefix", &self.prefix).finish()
    }
}

/// A client for `redis://` or `rediss://` (the database index is the URL path), trusting
/// `ca_pem` instead of the public roots when given (Memorystore's private CA). Does not
/// connect; fails when the URL or the certificate cannot be read.
pub fn redis_client(url: &str, ca_pem: Option<&[u8]>) -> Result<redis::Client, redis::RedisError> {
    match ca_pem {
        Some(pem) => redis::Client::build_with_tls(
            url,
            redis::TlsCertificates { client_tls: None, root_cert: Some(pem.to_vec()) },
        ),
        None => redis::Client::open(url),
    }
}

/// Connects and checks that Redis answers.
async fn open(client: redis::Client) -> Result<ConnectionManager, redis::RedisError> {
    // The manager's own reconnecting stays short: a connection that does not come back
    // within a command's time limit is replaced by `Shared::reconnect`. The delay's
    // `factor` is a multiplier here, so only the maximum (in milliseconds) bounds it.
    let cfg = redis::aio::ConnectionManagerConfig::new()
        .set_connection_timeout(Duration::from_secs(2))
        .set_response_timeout(Duration::from_secs(2))
        .set_number_of_retries(1)
        .set_max_delay(100);
    let connect = async {
        let mut conn = ConnectionManager::new_with_config(client, cfg).await?;
        redis::cmd("PING").query_async::<String>(&mut conn).await?;
        Ok(conn)
    };
    tokio::time::timeout(Duration::from_secs(5), connect)
        .await
        .unwrap_or_else(|_| Err(timeout_error("timed out connecting to Redis")))
}

/// Connects to Redis, see [`redis_client`].
pub async fn connect_redis(url: &str, ca_pem: Option<&[u8]>) -> Result<ConnectionManager, redis::RedisError> {
    open(redis_client(url, ca_pem)?).await
}

impl Limits {
    /// In-process limits only.
    pub fn local() -> Self {
        Self::with_redis(None, "guard:")
    }

    /// Limits in Redis under `prefix` over a given connection, falling back to process
    /// memory on errors.
    pub fn with_redis(redis: Option<ConnectionManager>, prefix: &str) -> Self {
        Self::build(redis.map(|c| (None, Some(c))), prefix)
    }

    /// Limits in Redis under `prefix`. When Redis does not answer now, the limits start in
    /// process and move to Redis as soon as it does; the same after an outage.
    pub async fn connect(client: redis::Client, prefix: &str) -> Self {
        let conn = match open(client.clone()).await {
            Ok(conn) => Some(conn),
            Err(e) => {
                warn!(error = %e, "redis is unreachable; limits are per replica until it answers");
                None
            }
        };
        let missing = conn.is_none();
        let limits = Self::build(Some((Some(client), conn)), prefix);
        if let (true, Some(shared)) = (missing, &limits.redis) {
            shared.reconnect();
        }
        limits
    }

    fn build(redis: Option<(Option<redis::Client>, Option<ConnectionManager>)>, prefix: &str) -> Self {
        let shared = redis.map(|(client, conn)| {
            Arc::new(Shared {
                client,
                conn: RwLock::new(conn),
                connecting: AtomicBool::new(false),
                settle: redis::Script::new(SETTLE_LUA),
                unsettled: Mutex::new(HashMap::new()),
            })
        });
        Self {
            redis: shared,
            prefix: prefix.to_string(),
            local: Mutex::new(Local::default()),
            rate: redis::Script::new(RATE_LUA),
            reserve: redis::Script::new(RESERVE_LUA),
            fallbacks: IntCounter::new("limit_fallbacks_total", "In-process answers instead of Redis").expect("metric"),
        }
    }

    /// Counts the fallbacks in `counter` (of the metrics registry).
    pub fn counting_in(mut self, counter: IntCounter) -> Self {
        self.fallbacks = counter;
        self
    }

    /// `redis`, or `memory` without Redis or while it is unreachable.
    pub fn backend(&self) -> &'static str {
        if self.connection().is_some() { "redis" } else { "memory" }
    }

    /// Times Redis failed and the in-process fallback answered.
    pub fn fallbacks(&self) -> u64 {
        self.fallbacks.get()
    }

    fn connection(&self) -> Option<ConnectionManager> {
        self.redis.as_ref().and_then(|r| r.conn.read().clone())
    }

    /// Runs a command in Redis. `None` means that the in-process logic has to answer.
    async fn in_redis<T, F, Fut>(&self, what: &str, command: F) -> Option<T>
    where
        F: FnOnce(ConnectionManager) -> Fut,
        Fut: Future<Output = redis::RedisResult<T>>,
    {
        let shared = self.redis.as_ref()?;
        let Some(conn) = self.connection() else {
            self.fallbacks.inc();
            return None;
        };
        match timed(command(conn)).await {
            Ok(v) => Some(v),
            Err(e) => {
                self.failed(shared, what, &e);
                None
            }
        }
    }

    /// Counts a failure and, unless Redis itself refused the command, gives the connection up.
    fn failed(&self, shared: &Arc<Shared>, what: &str, e: &redis::RedisError) {
        self.fallbacks.inc();
        use redis::ErrorKind;
        let lost = e.is_io_error()
            || e.is_timeout()
            || e.is_connection_dropped()
            || matches!(e.kind(), ErrorKind::ReadOnly | ErrorKind::MasterDown | ErrorKind::BusyLoadingError);
        if !lost {
            warn!(error = %e, what, "redis refused the command; using the in-process limit");
        } else if shared.client.is_some() {
            if shared.conn.write().take().is_some() {
                warn!(error = %e, what, "redis connection lost; using in-process limits until it is back");
            }
            shared.reconnect();
        } else {
            warn!(error = %e, what, "redis unavailable; using the in-process limit");
        }
    }

    fn keys(&self, tenant: &str, now: DateTime<Utc>) -> (String, String) {
        let (d, m) = periods(now);
        (format!("{}budget:{tenant}:d:{d}", self.prefix), format!("{}budget:{tenant}:m:{m}", self.prefix))
    }

    /// Takes one request from the tenant's bucket.
    pub async fn check_rate(&self, tenant: &str, spec: &RateSpec) -> RateDecision {
        let key = format!("{}rl:{tenant}", self.prefix);
        let mut inv = self.rate.key(&key);
        inv.arg(spec.rps).arg(spec.burst);
        let run = |mut conn: ConnectionManager| async move { inv.invoke_async::<(i64, i64, i64)>(&mut conn).await };
        if let Some((a, left, retry)) = self.in_redis("rate", run).await {
            return RateDecision {
                allowed: a == 1,
                remaining: left.max(0) as u64,
                retry_after_ms: retry.max(0) as u64,
            };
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
        let mut inv = self.reserve.key(&dk);
        inv.key(&mk).arg(amount).arg(spec.daily_tokens).arg(spec.monthly_tokens).arg(DAY_TTL).arg(MONTH_TTL);
        let run =
            |mut conn: ConnectionManager| async move { inv.invoke_async::<(i64, i64, i64, i64)>(&mut conn).await };
        if let Some((ok, which, d, m)) = self.in_redis("reserve", run).await {
            return BudgetDecision {
                reserved: ok == 1,
                exceeded: match which {
                    1 => Some("day"),
                    2 => Some("month"),
                    _ => None,
                },
                day_used: d.max(0) as u64,
                month_used: m.max(0) as u64,
                backend: "redis",
            };
        }
        let mut g = self.local.lock();
        let d = g.usage.get(&dk).copied().unwrap_or(0);
        let m = g.usage.get(&mk).copied().unwrap_or(0);
        let (day_after, month_after) = (d.saturating_add(amount), m.saturating_add(amount));
        let exceeded = match (day_after > spec.daily_tokens, month_after > spec.monthly_tokens) {
            (true, _) => Some("day"),
            (_, true) => Some("month"),
            _ => None,
        };
        if exceeded.is_some() {
            return BudgetDecision { reserved: false, exceeded, day_used: d, month_used: m, backend: "memory" };
        }
        g.usage.insert(dk, day_after);
        g.usage.insert(mk, month_after);
        BudgetDecision {
            reserved: true,
            exceeded: None,
            day_used: day_after,
            month_used: month_after,
            backend: "memory",
        }
    }

    /// Corrects a reservation made at `reserved_at` by `delta` tokens, in the `backend` that
    /// holds it. (One made in process must not be taken off the shared count when Redis came
    /// back in between.) Without a connection the correction waits for the next one.
    pub async fn settle(&self, tenant: &str, reserved_at: DateTime<Utc>, delta: i64, backend: &str) {
        if delta == 0 {
            return;
        }
        let (dk, mk) = self.keys(tenant, reserved_at);
        if let (Some(shared), "redis") = (&self.redis, backend) {
            match shared.settle(&dk, &mk, delta).await {
                Some(Ok(_)) => {}
                // It may have been applied: repeating it could count too little.
                Some(Err(e)) => self.failed(shared, "settle", &e),
                None => {
                    self.fallbacks.inc();
                    shared.keep(dk, mk, delta);
                    // Redis may have come back just before the correction was in the list.
                    if self.connection().is_some() {
                        shared.settle_waiting().await;
                    }
                }
            }
            return;
        }
        let mut g = self.local.lock();
        for k in [dk, mk] {
            let v = g.usage.entry(k).or_insert(0);
            *v = v.saturating_add_signed(delta);
        }
    }

    /// A tenant's usage today and this month.
    pub async fn usage(&self, tenant: &str, spec: &BudgetSpec, now: DateTime<Utc>) -> Usage {
        let (dk, mk) = self.keys(tenant, now);
        let mut cmd = redis::cmd("MGET");
        cmd.arg(&dk).arg(&mk);
        let run =
            |mut conn: ConnectionManager| async move { cmd.query_async::<(Option<u64>, Option<u64>)>(&mut conn).await };
        let (day_used, month_used, backend) = match self.in_redis("usage", run).await {
            Some((d, m)) => (d.unwrap_or(0), m.unwrap_or(0), "redis"),
            None => {
                let g = self.local.lock();
                (g.usage.get(&dk).copied().unwrap_or(0), g.usage.get(&mk).copied().unwrap_or(0), "memory")
            }
        };
        Usage {
            tenant: tenant.to_string(),
            day: now.format("%Y-%m-%d").to_string(),
            month: now.format("%Y-%m").to_string(),
            day_used,
            day_limit: spec.daily_tokens,
            month_used,
            month_limit: spec.monthly_tokens,
            backend,
        }
    }

    /// Whether Redis answers (for `/readyz`); `None` without Redis.
    pub async fn redis_ok(&self) -> Option<bool> {
        let shared = self.redis.as_ref()?;
        let Some(mut conn) = self.connection() else { return Some(false) };
        let ping = timed(redis::cmd("PING").query_async::<String>(&mut conn)).await;
        if let Err(e) = &ping {
            self.failed(shared, "ping", e);
        }
        Some(ping.is_ok())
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
        l.settle("t", day1, -50, "memory").await; // used 30 of the 80 reserved
        assert!(l.reserve("t", &spec, 30, day1).await.reserved);
        let u = l.usage("t", &spec, day1).await;
        assert_eq!((u.day_used, u.month_used), (60, 60));
        assert!(l.reserve("t", &spec, 90, day2).await.reserved, "a new day");
        let over = l.reserve("t", &spec, 10, day2).await;
        assert_eq!(over.exceeded, Some("month"));
        assert_eq!(l.usage("t", &spec, day2).await.month_used, 150);
        l.settle("t", day2, -1000, "memory").await;
        assert_eq!(l.usage("t", &spec, day2).await.day_used, 0, "never below zero");
    }

    #[tokio::test]
    async fn a_huge_reservation_is_refused_not_wrapped() {
        let l = Limits::local();
        let spec = BudgetSpec { daily_tokens: 100, monthly_tokens: 150 };
        assert!(l.reserve("t", &spec, 10, Utc::now()).await.reserved);
        assert!(!l.reserve("t", &spec, u64::MAX, Utc::now()).await.reserved);
    }

    #[tokio::test]
    async fn without_redis_yet_the_limits_start_in_process_and_say_so() {
        let l = Limits::connect(redis_client("redis://127.0.0.1:9/0", None).unwrap(), "guard:").await;
        assert_eq!((l.backend(), l.redis_ok().await), ("memory", Some(false)));
        let spec = BudgetSpec { daily_tokens: 100, monthly_tokens: 150 };
        let r = l.reserve("t", &spec, 10, Utc::now()).await;
        assert_eq!((r.reserved, r.backend), (true, "memory"));
        assert_eq!(l.usage("t", &spec, Utc::now()).await.backend, "memory");
        assert!(l.fallbacks() >= 2);
    }

    #[tokio::test]
    async fn a_correction_waits_for_redis_and_is_not_lost_without_it() {
        let l = Limits::connect(redis_client("redis://127.0.0.1:9/0", None).unwrap(), "guard:").await;
        let shared = l.redis.clone().unwrap();
        l.settle("t", Utc::now(), -30, "redis").await;
        l.settle("t", Utc::now(), -12, "redis").await;
        shared.settle_waiting().await; // the connection was gone again
        assert_eq!(shared.unsettled.lock().values().copied().collect::<Vec<_>>(), [-42]);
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

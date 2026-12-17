// Author: Animesh Kumar Dubey

//! The analytics consumer's logic, without a broker: decoding a `guard.decisions`
//! record, writing it with retries, and the dead-letter headers.
//! [`super::kafka::run_analytics`] wires it to a Kafka consumer.

use std::time::Duration;

use async_trait::async_trait;

use super::{Decision, validate};
use crate::store::{PgStore, StoreError};

/// Where decisions are written.
#[async_trait]
pub trait DecisionWriter: Send + Sync {
    /// Writes one; `Ok(false)` when it was already stored.
    async fn write(&self, d: &Decision) -> Result<bool, StoreError>;
}

#[async_trait]
impl DecisionWriter for PgStore {
    async fn write(&self, d: &Decision) -> Result<bool, StoreError> {
        self.insert_decision(d).await
    }
}

/// Exponential backoff for transient database failures.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RetryPolicy {
    /// Attempts in total, including the first.
    pub max_attempts: u32,
    /// Delay before the second attempt.
    pub base_delay: Duration,
    /// Largest delay.
    pub max_delay: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self { max_attempts: 5, base_delay: Duration::from_millis(200), max_delay: Duration::from_secs(5) }
    }
}

impl RetryPolicy {
    /// Delay after failed attempt `attempt` (1-based): base * 2^(attempt-1), capped.
    pub fn delay(&self, attempt: u32) -> Duration {
        let factor = 2u32.saturating_pow(attempt.saturating_sub(1).min(20));
        self.base_delay.saturating_mul(factor).min(self.max_delay)
    }
}

/// Decodes and validates one record; the key must be the decision's tenant.
pub fn decode(key: Option<&[u8]>, payload: Option<&[u8]>) -> Result<Decision, String> {
    let payload = payload.filter(|p| !p.is_empty()).ok_or("record has no payload")?;
    let value: serde_json::Value = serde_json::from_slice(payload).map_err(|e| format!("payload is not JSON: {e}"))?;
    validate(&value).map_err(|e| format!("payload does not match guard.decisions v1: {e}"))?;
    let d: Decision = serde_json::from_value(value).map_err(|e| format!("payload does not decode: {e}"))?;
    let got = key.map(|k| String::from_utf8_lossy(k).into_owned());
    if got.as_deref() != Some(d.tenant.as_str()) {
        return Err(format!("record key {got:?} is not the tenant {:?}", d.tenant));
    }
    Ok(d)
}

/// What happened to one record.
#[derive(Debug, Clone, PartialEq)]
pub enum Handled {
    /// Stored (`inserted` false for a redelivery already in the table).
    Stored {
        /// New row.
        inserted: bool,
        /// Attempts taken.
        attempts: u32,
    },
    /// Must go to the dead-letter topic before the offset is committed.
    DeadLetter(DeadLetter),
}

/// Why a record was dead-lettered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeadLetter {
    /// `poison`, `rejected` or `retries_exhausted`.
    pub reason: &'static str,
    /// Error text.
    pub message: String,
    /// Attempts made.
    pub attempts: u32,
}

/// Decodes a record and writes it, retrying transient failures. `sleep` is injected so
/// tests do not wait.
pub async fn handle<W, S, F>(
    writer: &W,
    key: Option<&[u8]>,
    payload: Option<&[u8]>,
    policy: RetryPolicy,
    mut sleep: S,
) -> Handled
where
    W: DecisionWriter + ?Sized,
    S: FnMut(Duration) -> F,
    F: std::future::Future<Output = ()>,
{
    let d = match decode(key, payload) {
        Ok(d) => d,
        Err(message) => return Handled::DeadLetter(DeadLetter { reason: "poison", message, attempts: 1 }),
    };
    let mut attempt = 0;
    loop {
        attempt += 1;
        match writer.write(&d).await {
            Ok(inserted) => return Handled::Stored { inserted, attempts: attempt },
            Err(e) if e.retryable && attempt < policy.max_attempts => {
                tracing::warn!(attempt, error = %e, "decision write failed; retrying");
                sleep(policy.delay(attempt)).await;
            }
            Err(e) => {
                return Handled::DeadLetter(DeadLetter {
                    reason: if e.retryable { "retries_exhausted" } else { "rejected" },
                    message: e.message,
                    attempts: attempt,
                });
            }
        }
    }
}

/// Where a failed record came from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordOrigin {
    /// Topic.
    pub topic: String,
    /// Partition.
    pub partition: i32,
    /// Offset.
    pub offset: i64,
    /// Consumer group.
    pub group: String,
}

/// Headers put on a dead-lettered record (key and payload are copied unchanged).
pub fn dlt_headers(dl: &DeadLetter, origin: &RecordOrigin, failed_at: &str) -> Vec<(&'static str, String)> {
    let mut message = dl.message.clone();
    if message.len() > 1000 {
        let mut cut = 1000;
        while !message.is_char_boundary(cut) {
            cut -= 1;
        }
        message.truncate(cut);
    }
    vec![
        ("dlt-reason", dl.reason.to_string()),
        ("dlt-error-message", message),
        ("dlt-attempts", dl.attempts.to_string()),
        ("dlt-original-topic", origin.topic.clone()),
        ("dlt-original-partition", origin.partition.to_string()),
        ("dlt-original-offset", origin.offset.to_string()),
        ("dlt-consumer-group", origin.group.clone()),
        ("dlt-failed-at", failed_at.to_string()),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::decisions::sample;
    use crate::guard::Outcome;
    use std::sync::atomic::{AtomicU32, Ordering};

    struct Flaky {
        fail_first: u32,
        retryable: bool,
        calls: AtomicU32,
    }

    #[async_trait]
    impl DecisionWriter for Flaky {
        async fn write(&self, _d: &Decision) -> Result<bool, StoreError> {
            let n = self.calls.fetch_add(1, Ordering::SeqCst);
            if n < self.fail_first {
                Err(StoreError { message: "connection reset".into(), retryable: self.retryable })
            } else {
                Ok(true)
            }
        }
    }

    fn record() -> Vec<u8> {
        serde_json::to_vec(&sample("acme", Outcome::Redacted, chrono::Utc::now())).unwrap()
    }

    async fn no_sleep(_: Duration) {}

    #[tokio::test]
    async fn transient_failures_are_retried_then_stored() {
        let w = Flaky { fail_first: 2, retryable: true, calls: AtomicU32::new(0) };
        let r = handle(&w, Some(b"acme"), Some(&record()), RetryPolicy::default(), no_sleep).await;
        assert_eq!(r, Handled::Stored { inserted: true, attempts: 3 });
    }

    #[tokio::test]
    async fn exhausted_and_rejected_and_poison_go_to_the_dlt() {
        let policy = RetryPolicy { max_attempts: 3, ..Default::default() };
        let w = Flaky { fail_first: 99, retryable: true, calls: AtomicU32::new(0) };
        let Handled::DeadLetter(dl) = handle(&w, Some(b"acme"), Some(&record()), policy, no_sleep).await else {
            panic!("expected a dead letter")
        };
        assert_eq!((dl.reason, dl.attempts), ("retries_exhausted", 3));
        let w = Flaky { fail_first: 99, retryable: false, calls: AtomicU32::new(0) };
        let Handled::DeadLetter(dl) = handle(&w, Some(b"acme"), Some(&record()), policy, no_sleep).await else {
            panic!("expected a dead letter")
        };
        assert_eq!((dl.reason, dl.attempts), ("rejected", 1));
        for (key, payload) in [
            (Some(&b"acme"[..]), Some(&b"{not json"[..])),
            (Some(&b"other"[..]), Some(&record()[..])),
            (Some(&b"acme"[..]), None),
        ] {
            let Handled::DeadLetter(dl) = handle(&w, key, payload, policy, no_sleep).await else { panic!() };
            assert_eq!(dl.reason, "poison");
        }
    }

    #[test]
    fn dlt_headers_carry_the_origin_and_a_bounded_message() {
        let dl = DeadLetter { reason: "poison", message: "é".repeat(800), attempts: 1 };
        let origin = RecordOrigin { topic: "guard.decisions".into(), partition: 2, offset: 41, group: "g".into() };
        let h = dlt_headers(&dl, &origin, "2026-01-01T00:00:00Z");
        let get = |k: &str| h.iter().find(|(n, _)| *n == k).map(|(_, v)| v.clone()).unwrap();
        assert_eq!(get("dlt-original-offset"), "41");
        assert!(get("dlt-error-message").len() <= 1000);
        assert_eq!(RetryPolicy::default().delay(10), Duration::from_secs(5));
    }
}

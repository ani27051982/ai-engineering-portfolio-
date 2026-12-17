// Author: Animesh Kumar Dubey

//! Kafka ingestion logic that does not need a broker: decoding and validating a
//! `vectors.upsert` record, the retry policy, applying a record with retries, and the
//! dead-letter headers. [`crate::events::kafka`] wires it to a consumer.

use std::future::Future;
use std::time::Duration;

use crate::engine::{Engine, EngineError, WriteResponse};
use crate::events::{VectorUpsertMessage, validate_upsert};

/// Exponential backoff for transient failures (store or model unavailable).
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
    /// Delay after failed attempt number `attempt` (1-based): base * 2^(attempt-1), capped.
    pub fn delay(&self, attempt: u32) -> Duration {
        let factor = 2u32.saturating_pow(attempt.saturating_sub(1).min(20));
        self.base_delay.saturating_mul(factor).min(self.max_delay)
    }
}

/// Why a record could not be decoded. Such records are never retried.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DecodeError {
    /// No payload (a tombstone record).
    #[error("record has no payload")]
    EmptyPayload,
    /// Not JSON.
    #[error("payload is not JSON: {0}")]
    NotJson(String),
    /// JSON that does not match `vectors.upsert` v1.
    #[error("payload does not match vectors.upsert v1: {0}")]
    Schema(String),
    /// The record key is not `collection/id` of the payload.
    #[error("record key {got:?} does not match payload, expected {expected:?}")]
    KeyMismatch {
        /// Key on the record.
        got: Option<String>,
        /// `collection/id` from the payload.
        expected: String,
    },
}

/// The record key the schema requires: `collection/id`.
pub fn record_key(collection: &str, id: &str) -> String {
    format!("{collection}/{id}")
}

/// Decodes and validates one record.
pub fn decode(key: Option<&[u8]>, payload: Option<&[u8]>) -> Result<VectorUpsertMessage, DecodeError> {
    let payload = payload.filter(|p| !p.is_empty()).ok_or(DecodeError::EmptyPayload)?;
    let value: serde_json::Value = serde_json::from_slice(payload).map_err(|e| DecodeError::NotJson(e.to_string()))?;
    validate_upsert(&value).map_err(DecodeError::Schema)?;
    let msg: VectorUpsertMessage = serde_json::from_value(value).map_err(|e| DecodeError::Schema(e.to_string()))?;
    let expected = record_key(&msg.collection, &msg.id);
    let got = key.map(|k| String::from_utf8_lossy(k).into_owned());
    if got.as_deref() != Some(expected.as_str()) {
        return Err(DecodeError::KeyMismatch { got, expected });
    }
    Ok(msg)
}

/// Result of handling one record.
#[derive(Debug)]
pub enum IngestOutcome {
    /// Written (or found unchanged); the offset can be committed.
    Applied {
        /// The write.
        response: WriteResponse,
        /// Attempts it took.
        attempts: u32,
    },
    /// Must go to the dead-letter topic before the offset is committed.
    DeadLetter(DeadLetter),
}

/// Why a record was dead-lettered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeadLetter {
    /// `poison` (undecodable), `rejected` (valid but refused by the engine) or
    /// `retries_exhausted`.
    pub reason: &'static str,
    /// Error kind.
    pub error_type: String,
    /// Error text.
    pub message: String,
    /// Attempts made.
    pub attempts: u32,
}

/// Runs `op` until it succeeds, fails with a non-retryable error, or the attempts run
/// out. `sleep` is injected so tests do not wait.
pub async fn retry<T, Op, Fut, Sleep, SleepFut>(
    policy: RetryPolicy,
    mut op: Op,
    mut sleep: Sleep,
) -> (Result<T, EngineError>, u32)
where
    Op: FnMut() -> Fut,
    Fut: Future<Output = Result<T, EngineError>>,
    Sleep: FnMut(Duration) -> SleepFut,
    SleepFut: Future<Output = ()>,
{
    let mut attempt = 0;
    loop {
        attempt += 1;
        match op().await {
            Ok(v) => return (Ok(v), attempt),
            Err(e) if e.is_retryable() && attempt < policy.max_attempts => {
                tracing::warn!(attempt, error = %e, "ingest write failed; retrying");
                sleep(policy.delay(attempt)).await;
            }
            Err(e) => return (Err(e), attempt),
        }
    }
}

/// Decodes a record and applies it to the engine with retries.
pub async fn handle_record(
    engine: &Engine,
    key: Option<&[u8]>,
    payload: Option<&[u8]>,
    policy: RetryPolicy,
) -> IngestOutcome {
    let msg = match decode(key, payload) {
        Ok(m) => m,
        Err(e) => {
            return IngestOutcome::DeadLetter(DeadLetter {
                reason: "poison",
                error_type: "decode".into(),
                message: e.to_string(),
                attempts: 1,
            });
        }
    };
    let (result, attempts) = retry(policy, || engine.apply_ingest(&msg), tokio::time::sleep).await;
    match result {
        Ok(response) => IngestOutcome::Applied { response, attempts },
        Err(e) => IngestOutcome::DeadLetter(DeadLetter {
            reason: if e.is_retryable() { "retries_exhausted" } else { "rejected" },
            error_type: e.kind().to_string(),
            message: e.to_string(),
            attempts,
        }),
    }
}

/// Where the failed record came from.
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

/// Headers put on a dead-lettered record (its key and payload are copied unchanged).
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
        ("dlt-error-type", dl.error_type.clone()),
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
    use crate::models::ModelError;
    use crate::store::StoreError;
    use std::cell::Cell;

    #[test]
    fn backoff_doubles_and_caps() {
        let p = RetryPolicy {
            max_attempts: 6,
            base_delay: Duration::from_millis(100),
            max_delay: Duration::from_millis(500),
        };
        let d: Vec<u128> = (1..=5).map(|a| p.delay(a).as_millis()).collect();
        assert_eq!(d, vec![100, 200, 400, 500, 500]);
        assert_eq!(p.delay(1000), Duration::from_millis(500));
    }

    #[test]
    fn decode_accepts_valid_records() {
        let payload = br#"{"op":"upsert","collection":"docs","id":"a1","text":"Hello there."}"#;
        let m = decode(Some(b"docs/a1"), Some(payload)).unwrap();
        assert_eq!(m.id, "a1");
        assert_eq!(m.text.as_deref(), Some("Hello there."));
    }

    #[test]
    fn decode_rejects_poison() {
        assert_eq!(decode(Some(b"docs/a"), None), Err(DecodeError::EmptyPayload));
        assert!(matches!(decode(Some(b"docs/a"), Some(b"{not json")), Err(DecodeError::NotJson(_))));
        assert!(matches!(
            decode(Some(b"docs/a"), Some(br#"{"op":"upsert","collection":"docs","id":"a"}"#)),
            Err(DecodeError::Schema(_))
        ));
        let ok = br#"{"op":"delete","collection":"docs","id":"a"}"#;
        assert!(matches!(decode(Some(b"docs/b"), Some(ok)), Err(DecodeError::KeyMismatch { .. })));
        assert!(matches!(decode(None, Some(ok)), Err(DecodeError::KeyMismatch { .. })));
    }

    #[tokio::test]
    async fn retry_stops_on_success_and_on_permanent_errors() {
        let policy =
            RetryPolicy { max_attempts: 4, base_delay: Duration::from_millis(1), max_delay: Duration::from_millis(1) };
        let calls = Cell::new(0);
        let (r, attempts) = retry(
            policy,
            || {
                calls.set(calls.get() + 1);
                let n = calls.get();
                async move { if n < 3 { Err(EngineError::Store(StoreError::Database("down".into()))) } else { Ok(n) } }
            },
            |_| async {},
        )
        .await;
        assert_eq!((r.unwrap(), attempts), (3, 3));

        let (r, attempts) =
            retry(policy, || async { Err::<(), _>(EngineError::Invalid("bad".into())) }, |_| async {}).await;
        assert!(r.is_err());
        assert_eq!(attempts, 1);

        let (r, attempts) = retry(
            policy,
            || async { Err::<(), _>(EngineError::Model(ModelError::Transport("timeout".into()))) },
            |_| async {},
        )
        .await;
        assert!(r.unwrap_err().is_retryable());
        assert_eq!(attempts, 4);
    }

    #[test]
    fn dead_letter_headers_carry_origin_and_truncate() {
        let dl = DeadLetter { reason: "poison", error_type: "decode".into(), message: "é".repeat(800), attempts: 1 };
        let origin =
            RecordOrigin { topic: "vse.vectors.upsert".into(), partition: 2, offset: 41, group: "vse-ingest".into() };
        let h = dlt_headers(&dl, &origin, "2026-01-01T00:00:00Z");
        let get = |k: &str| h.iter().find(|(n, _)| *n == k).map(|(_, v)| v.clone()).unwrap();
        assert_eq!(get("dlt-reason"), "poison");
        assert_eq!(get("dlt-original-partition"), "2");
        assert_eq!(get("dlt-original-offset"), "41");
        assert!(get("dlt-error-message").len() <= 1000);
        assert_eq!(h.len(), 9);
    }
}

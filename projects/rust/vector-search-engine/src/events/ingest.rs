// Author: Animesh Kumar Dubey

//! Kafka ingestion logic that does not need a broker: decoding and validating a
//! `vectors.upsert` record, the retry policy, applying a record with retries, and the
//! dead-letter headers. [`crate::events::kafka`] wires it to a consumer.

use std::collections::HashMap;
use std::future::Future;
use std::time::Duration;

use crate::engine::{Engine, EngineError, FailureCause, WriteResponse};
use crate::events::{VectorUpsertMessage, validate_upsert};
use crate::store::StoreError;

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
    /// The store or the model provider is away: nothing is wrong with the record, so it
    /// must be handled again later and its offset not be committed.
    Unavailable {
        /// The last error.
        message: String,
        /// Set when the record itself may be the cause: what to dead-letter it with if this
        /// goes on (see [`Doubts`]).
        suspect: Option<DeadLetter>,
    },
}

/// Rounds of five attempts after which a record that the model provider keeps refusing, while
/// it answers other requests, is dead-lettered: 5 to 15 minutes, far more than a rate limit
/// that is counted by the minute.
const MAX_DOUBTS: u32 = 100;

/// Counts, for the record each partition waits on, the rounds in which it was the suspect, so
/// that a text above the provider's limit cannot block its partition for ever.
#[derive(Debug, Default)]
pub struct Doubts(HashMap<i32, (i64, u32)>);

impl Doubts {
    /// Passes an outcome on, or turns it into a dead letter when the record had its chances.
    pub fn settle(&mut self, partition: i32, offset: i64, outcome: IngestOutcome) -> IngestOutcome {
        let IngestOutcome::Unavailable { message, suspect: Some(dl) } = outcome else { return outcome };
        let entry = self.0.entry(partition).or_default();
        *entry = if entry.0 == offset { (offset, entry.1 + 1) } else { (offset, 1) };
        if entry.1 < MAX_DOUBTS {
            return IngestOutcome::Unavailable { message, suspect: Some(dl) };
        }
        self.0.remove(&partition);
        IngestOutcome::DeadLetter(dl)
    }
}

/// Why a record was dead-lettered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeadLetter {
    /// `poison` (undecodable), `rejected` (valid but refused by the engine) or
    /// `retries_exhausted` (kept failing while the store and the model provider answered).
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

/// Longest time one attempt may take. Five of them, with the waits between them, stay
/// below the consumer's `max.poll.interval.ms`.
const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(150);

async fn attempt(engine: &Engine, msg: &VectorUpsertMessage) -> Result<WriteResponse, EngineError> {
    tokio::time::timeout(ATTEMPT_TIMEOUT, engine.apply_ingest(msg)).await.unwrap_or_else(|_| {
        let text = format!("the write did not finish within {} s", ATTEMPT_TIMEOUT.as_secs());
        Err(StoreError::Database(text).into())
    })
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
    let (result, attempts) = retry(policy, || attempt(engine, &msg), tokio::time::sleep).await;
    match result {
        Ok(response) => IngestOutcome::Applied { response, attempts },
        Err(e) => {
            let message = e.to_string();
            let dead_letter = DeadLetter {
                reason: if e.is_retryable() { "retries_exhausted" } else { "rejected" },
                error_type: e.kind().to_string(),
                message: message.clone(),
                attempts,
            };
            match engine.cause_of(&e).await {
                FailureCause::Outage => IngestOutcome::Unavailable { message, suspect: None },
                FailureCause::Unclear => IngestOutcome::Unavailable { message, suspect: Some(dead_letter) },
                FailureCause::Write => IngestOutcome::DeadLetter(dead_letter),
            }
        }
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
    use crate::embed::{Embedder, HashingEmbedder};
    use crate::engine::{CreateCollection, EngineSettings};
    use crate::events::NoopEvents;
    use crate::llm::ExtractiveAnswerer;
    use crate::metrics::Metrics;
    use crate::models::ModelError;
    use crate::store::MemoryStore;
    use std::cell::Cell;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU32, Ordering};

    const FAST: RetryPolicy =
        RetryPolicy { max_attempts: 5, base_delay: Duration::from_millis(1), max_delay: Duration::from_millis(1) };

    /// Fails with a status for the next `left` calls; then every text but "broken" works.
    struct FlakyEmbedder(HashingEmbedder, u16, AtomicU32);

    #[async_trait::async_trait]
    impl Embedder for FlakyEmbedder {
        fn name(&self) -> &str {
            self.0.name()
        }
        fn dim(&self) -> usize {
            self.0.dim()
        }
        async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>, ModelError> {
            let left = self.2.load(Ordering::SeqCst);
            self.2.store(left.saturating_sub(1), Ordering::SeqCst);
            if left > 0 || texts.iter().any(|t| t.contains("broken")) {
                return Err(ModelError::Status { status: self.1, message: "no".into() });
            }
            self.0.embed(texts).await
        }
    }

    async fn engine_with(status: u16, failures: u32) -> (Engine, Arc<MemoryStore>) {
        let store = Arc::new(MemoryStore::new());
        let engine = Engine::new(
            store.clone(),
            Arc::new(FlakyEmbedder(HashingEmbedder::new(32), status, AtomicU32::new(failures))),
            Arc::new(ExtractiveAnswerer),
            Arc::new(NoopEvents),
            None,
            Metrics::new(),
            EngineSettings::default(),
        );
        engine.create_collection(CreateCollection { name: "kb".into(), ..Default::default() }).await.unwrap();
        (engine, store)
    }

    async fn handle(engine: &Engine, text: &str) -> IngestOutcome {
        let payload = serde_json::json!({"op": "upsert", "collection": "kb", "id": "a", "text": text}).to_string();
        handle_record(engine, Some(b"kb/a"), Some(payload.as_bytes()), FAST).await
    }

    /// Handles the record again after every outage, as the consumer does.
    async fn handle_until_settled(engine: &Engine, text: &str) -> (IngestOutcome, u32) {
        for round in 0.. {
            match handle(engine, text).await {
                IngestOutcome::Unavailable { .. } if round < 50 => {}
                settled => return (settled, round),
            }
        }
        unreachable!()
    }

    #[tokio::test]
    async fn a_store_outage_never_dead_letters_a_good_record() {
        let (engine, store) = engine_with(500, 0).await;
        store.fail_next_writes(20);
        let (outcome, waits) = handle_until_settled(&engine, "Good text.").await;
        assert!(matches!(outcome, IngestOutcome::Applied { .. }), "{outcome:?}");
        assert_eq!(waits, 4, "20 failures are four times five attempts");
        assert_eq!(engine.collection("kb").unwrap().info().documents, 1);
    }

    #[tokio::test]
    async fn a_model_outage_or_rate_limit_never_dead_letters_a_good_record() {
        for status in [401, 429, 503] {
            let (engine, _) = engine_with(status, 14).await;
            let (outcome, waits) = handle_until_settled(&engine, "Good text.").await;
            assert!(matches!(outcome, IngestOutcome::Applied { .. }), "{status} {outcome:?}");
            assert!(waits >= 2, "{status}: {waits}");
        }
    }

    #[tokio::test]
    async fn a_record_that_keeps_failing_alone_does_not_block_its_partition() {
        let reason = |o: IngestOutcome| match o {
            IngestOutcome::DeadLetter(d) => (d.reason, d.attempts),
            other => panic!("{other:?}"),
        };
        // The provider answers other texts, the store answers a ping.
        let (engine, store) = engine_with(500, 0).await;
        assert_eq!(reason(handle(&engine, "broken text").await), ("retries_exhausted", 5));
        store.fail_next_writes_with(5, StoreError::Database);
        assert_eq!(reason(handle(&engine, "Good text.").await), ("retries_exhausted", 5));
        // Data the store refuses for good is not retried.
        store.fail_next_writes_with(1, StoreError::Rejected);
        assert_eq!(reason(handle(&engine, "Good text.").await), ("rejected", 1));
        assert_eq!(reason(handle(&engine, "a\0b").await), ("rejected", 1));
        let (engine, _) = engine_with(400, 0).await;
        assert_eq!(reason(handle(&engine, "broken text").await), ("rejected", 1));
    }

    /// Accepts short inputs only, as a provider whose limit per minute is below one document.
    struct LimitedEmbedder(HashingEmbedder);

    #[async_trait::async_trait]
    impl Embedder for LimitedEmbedder {
        fn name(&self) -> &str {
            self.0.name()
        }
        fn dim(&self) -> usize {
            self.0.dim()
        }
        async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>, ModelError> {
            if texts.iter().any(|t| t.contains("long")) {
                return Err(ModelError::Status { status: 429, message: "requested 90000, limit 40000".into() });
            }
            self.0.embed(texts).await
        }
    }

    #[tokio::test]
    async fn a_text_above_the_providers_limit_waits_long_but_not_for_ever() {
        let engine = Engine::new(
            Arc::new(MemoryStore::new()),
            Arc::new(LimitedEmbedder(HashingEmbedder::new(32))),
            Arc::new(ExtractiveAnswerer),
            Arc::new(NoopEvents),
            None,
            Metrics::new(),
            EngineSettings::default(),
        );
        engine.create_collection(CreateCollection { name: "kb".into(), ..Default::default() }).await.unwrap();
        let mut doubts = Doubts::default();
        for round in 1..MAX_DOUBTS {
            let outcome = doubts.settle(0, 7, handle(&engine, "A long text.").await);
            assert!(matches!(outcome, IngestOutcome::Unavailable { .. }), "round {round}: {outcome:?}");
        }
        // Outages and other partitions neither count nor start the count again.
        let away = IngestOutcome::Unavailable { message: "away".into(), suspect: None };
        assert!(matches!(doubts.settle(0, 7, away), IngestOutcome::Unavailable { .. }));
        let other = doubts.settle(1, 7, handle(&engine, "A long text.").await);
        assert!(matches!(other, IngestOutcome::Unavailable { .. }));
        match doubts.settle(0, 7, handle(&engine, "A long text.").await) {
            IngestOutcome::DeadLetter(d) => {
                assert_eq!((d.reason, d.error_type.as_str()), ("retries_exhausted", "model"))
            }
            other => panic!("{other:?}"),
        }
        // The next record starts from the beginning.
        let next = doubts.settle(0, 8, handle(&engine, "A long text.").await);
        assert!(matches!(next, IngestOutcome::Unavailable { .. }));
    }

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

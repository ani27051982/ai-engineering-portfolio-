// Author: Animesh Kumar Dubey

//! Hands decisions off the request path: the memory ring is updated at once, and a
//! bounded channel feeds one background task that produces to Kafka or writes to
//! Postgres. Many deliveries are under way at the same time, so the rate does not depend
//! on how long one acknowledgement takes; Kafka keeps the order of a tenant's decisions,
//! because they are handed to the producer in order. While the sink is down the task
//! retries and the channel fills; a full channel drops the decision from the sink (it
//! stays in the ring) and counts it, so a slow broker never slows requests down.

use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use futures::stream::FuturesUnordered;
use tokio::sync::mpsc;
use tracing::warn;

use super::analytics::RetryPolicy;
use super::kafka::{DecisionProducer, SendError};
use super::{Decision, MemoryLog};
use crate::metrics::Metrics;
use crate::store::PgStore;

/// Where the background task sends decisions.
#[derive(Debug, Clone)]
pub enum Sink {
    /// Produce to `guard.decisions`; the analytics consumer writes Postgres.
    Kafka(Arc<DecisionProducer>),
    /// No Kafka: write Postgres directly.
    Postgres(PgStore),
    /// Memory only.
    None,
}

impl Sink {
    /// `kafka`, `postgres` or `memory`.
    pub fn kind(&self) -> &'static str {
        match self {
            Sink::Kafka(_) => "kafka",
            Sink::Postgres(_) => "postgres",
            Sink::None => "memory",
        }
    }

    /// Deliveries under way at the same time.
    fn parallel(&self) -> usize {
        match self {
            Sink::Kafka(_) => 500,
            _ => 4, // half of the default connection pool
        }
    }

    /// Delivers one decision, retrying as long as the sink may recover. For Kafka the
    /// decision is queued in the producer before this returns, in the order of the calls.
    fn deliver(&self, d: Decision, metrics: Arc<Metrics>) -> impl Future<Output = ()> + Send + use<> {
        let sink = self.clone();
        let mut queued = match &sink {
            Sink::Kafka(p) => Some(p.enqueue(&d)),
            _ => None,
        };
        async move {
            let retry = RetryPolicy::default();
            let mut attempt = 0;
            loop {
                attempt += 1;
                let result = match &sink {
                    Sink::Kafka(p) => match queued.take().unwrap_or_else(|| p.enqueue(&d)) {
                        Ok(delivery) => DecisionProducer::delivered(delivery).await,
                        Err(e) => Err(e),
                    },
                    Sink::Postgres(s) => match s.insert_decision(&d).await {
                        Ok(_) => Ok(()),
                        Err(e) => Err(SendError { message: e.message, retryable: e.retryable }),
                    },
                    Sink::None => Ok(()),
                };
                match result {
                    Ok(()) => {
                        metrics.decisions.with_label_values(&[sink.kind()]).inc();
                        return;
                    }
                    Err(e) if e.retryable => {
                        warn!(error = %e.message, attempt, "decision sink failed; retrying");
                        tokio::time::sleep(retry.delay(attempt)).await;
                    }
                    Err(e) => {
                        metrics.decisions.with_label_values(&["failed"]).inc();
                        warn!(error = %e.message, id = %d.id, "decision refused by the sink (kept in memory)");
                        return;
                    }
                }
            }
        }
    }
}

/// Records decisions.
#[derive(Debug, Clone)]
pub struct Recorder {
    memory: Arc<MemoryLog>,
    tx: Option<mpsc::Sender<Decision>>,
    sink_kind: &'static str,
    metrics: Arc<Metrics>,
}

impl Recorder {
    /// Starts the background task (when there is a sink). The task ends after every
    /// sender is dropped and the queue is drained.
    pub fn start(
        memory: Arc<MemoryLog>,
        sink: Sink,
        metrics: Arc<Metrics>,
        capacity: usize,
    ) -> (Self, Option<tokio::task::JoinHandle<()>>) {
        let sink_kind = sink.kind();
        if matches!(sink, Sink::None) {
            return (Self { memory, tx: None, sink_kind, metrics }, None);
        }
        let (tx, mut rx) = mpsc::channel::<Decision>(capacity.max(16));
        let m = metrics.clone();
        let handle = tokio::spawn(async move {
            let mut under_way = FuturesUnordered::new();
            loop {
                tokio::select! {
                    d = rx.recv(), if under_way.len() < sink.parallel() => match d {
                        Some(d) => under_way.push(sink.deliver(d, m.clone())),
                        None => break,
                    },
                    Some(()) = under_way.next() => {}
                }
            }
            while under_way.next().await.is_some() {}
            if let Sink::Kafka(p) = &sink {
                p.flush(Duration::from_secs(5));
            }
        });
        (Self { memory, tx: Some(tx), sink_kind, metrics }, Some(handle))
    }

    /// In memory only (tests, bench).
    pub fn memory_only(memory: Arc<MemoryLog>, metrics: Arc<Metrics>) -> Self {
        Self { memory, tx: None, sink_kind: "memory", metrics }
    }

    /// Records one decision without waiting.
    pub fn record(&self, d: Decision) {
        if let Some(tx) = &self.tx {
            if tx.try_send(d.clone()).is_err() {
                self.metrics.decisions.with_label_values(&["dropped"]).inc();
            }
        } else {
            self.metrics.decisions.with_label_values(&["memory"]).inc();
        }
        self.memory.push(d);
    }

    /// The memory ring.
    pub fn memory(&self) -> &Arc<MemoryLog> {
        &self.memory
    }

    /// `kafka`, `postgres` or `memory`.
    pub fn sink_kind(&self) -> &'static str {
        self.sink_kind
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::decisions::sample;
    use crate::guard::Outcome;

    #[test]
    fn memory_only_records_into_the_ring() {
        let m = Arc::new(Metrics::new());
        let r = Recorder::memory_only(Arc::new(MemoryLog::new(10)), m.clone());
        r.record(sample("a", Outcome::Allowed, chrono::Utc::now()));
        assert_eq!(r.memory().len(), 1);
        assert_eq!(r.sink_kind(), "memory");
        assert!(m.render().contains("guard_decisions_total{result=\"memory\"} 1"));
    }
}

// Author: Animesh Kumar Dubey

//! Kafka wiring: the idempotent producer of `guard.decisions`, topic creation through
//! the admin API, and the analytics consumer (commit after the write, dead letters).

use std::sync::Arc;
use std::time::Duration;

use rdkafka::Message;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer, StreamConsumer};
use rdkafka::error::KafkaError;
use rdkafka::message::{Header, Headers, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use rdkafka::types::RDKafkaErrorCode;
use rdkafka::util::Timeout;
use tokio::sync::watch;
use tracing::{debug, error, info, warn};

use super::Decision;
use super::analytics::{self, DecisionWriter, Handled, RecordOrigin, RetryPolicy};
use crate::config::KafkaSettings;
use crate::metrics::Metrics;

/// Client configuration with the connection and security properties.
pub fn client_config(settings: &KafkaSettings) -> ClientConfig {
    let mut cfg = ClientConfig::new();
    for (k, v) in settings.client_properties() {
        cfg.set(k, v);
    }
    cfg
}

/// An idempotent producer (`acks=all`, no duplicates or reordering on retry).
pub fn producer(settings: &KafkaSettings) -> Result<FutureProducer, KafkaError> {
    client_config(settings)
        .set("enable.idempotence", "true")
        .set("acks", "all")
        .set("compression.type", "lz4")
        .set("linger.ms", "5")
        .set("message.timeout.ms", "30000")
        .create()
}

/// Produces decisions to `guard.decisions`, keyed by tenant so a tenant's decisions
/// stay in order on one partition.
pub struct DecisionProducer {
    producer: FutureProducer,
    topic: String,
}

impl std::fmt::Debug for DecisionProducer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DecisionProducer").field("topic", &self.topic).finish()
    }
}

impl DecisionProducer {
    /// Creates the producer (librdkafka connects lazily).
    pub fn new(settings: &KafkaSettings) -> Result<Self, KafkaError> {
        Ok(Self { producer: producer(settings)?, topic: settings.decisions_topic() })
    }

    /// Topic written to.
    pub fn topic(&self) -> &str {
        &self.topic
    }

    /// Produces one decision and waits for the acknowledgement.
    pub async fn send(&self, d: &Decision) -> Result<(), String> {
        let payload = serde_json::to_vec(d).map_err(|e| e.to_string())?;
        let headers = OwnedHeaders::new()
            .insert(Header { key: "event-type", value: Some("guard.decision") })
            .insert(Header { key: "schema-version", value: Some("1") })
            .insert(Header { key: "outcome", value: Some(d.outcome.as_str()) });
        let record = FutureRecord::to(&self.topic).key(&d.tenant).payload(&payload).headers(headers);
        self.producer
            .send(record, Timeout::After(Duration::from_secs(10)))
            .await
            .map(|_| ())
            .map_err(|(e, _)| e.to_string())
    }

    /// Waits for queued records (on shutdown).
    pub fn flush(&self, timeout: Duration) {
        if let Err(e) = self.producer.flush(Timeout::After(timeout)) {
            warn!(error = %e, "producer flush did not complete");
        }
    }
}

/// A topic to make sure of.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicSpec {
    /// Name.
    pub name: String,
    /// Partitions.
    pub partitions: i32,
    /// Replication factor.
    pub replication: i32,
}

/// `guard.decisions` and its dead-letter topic.
pub fn service_topics(settings: &KafkaSettings) -> Vec<TopicSpec> {
    vec![
        TopicSpec {
            name: settings.decisions_topic(),
            partitions: settings.partitions,
            replication: settings.replication,
        },
        TopicSpec { name: settings.dlt_topic(), partitions: 1, replication: settings.replication },
    ]
}

/// Creates missing topics and waits until every partition has a leader.
pub async fn ensure_topics(settings: &KafkaSettings, topics: &[TopicSpec], timeout: Duration) -> Result<(), String> {
    let admin: AdminClient<DefaultClientContext> = client_config(settings).create().map_err(|e| e.to_string())?;
    let new: Vec<NewTopic<'_>> =
        topics.iter().map(|t| NewTopic::new(&t.name, t.partitions, TopicReplication::Fixed(t.replication))).collect();
    let opts = AdminOptions::new().operation_timeout(Some(Timeout::After(timeout)));
    for result in admin.create_topics(&new, &opts).await.map_err(|e| e.to_string())? {
        match result {
            Ok(name) => info!(topic = %name, "topic created"),
            Err((name, RDKafkaErrorCode::TopicAlreadyExists)) => debug!(topic = %name, "topic exists"),
            Err((name, code)) => return Err(format!("creating topic {name}: {code}")),
        }
    }
    let cfg = client_config(settings);
    let names: Vec<(String, usize)> = topics.iter().map(|t| (t.name.clone(), t.partitions as usize)).collect();
    tokio::task::spawn_blocking(move || -> Result<(), String> {
        let consumer: BaseConsumer = cfg.create().map_err(|e| e.to_string())?;
        let deadline = std::time::Instant::now() + timeout;
        for (name, min_partitions) in names {
            loop {
                let ready = consumer
                    .fetch_metadata(Some(&name), Duration::from_secs(5))
                    .ok()
                    .and_then(|md| {
                        md.topics().first().map(|t| {
                            t.error().is_none()
                                && t.partitions().len() >= min_partitions
                                && t.partitions().iter().all(|p| p.leader() >= 0 && p.error().is_none())
                        })
                    })
                    .unwrap_or(false);
                if ready {
                    break;
                }
                if std::time::Instant::now() > deadline {
                    return Err(format!("topic {name} has no leader for every partition"));
                }
                std::thread::sleep(Duration::from_millis(200));
            }
        }
        Ok(())
    })
    .await
    .map_err(|e| e.to_string())?
}

/// Options of the analytics consumer.
#[derive(Debug, Clone)]
pub struct AnalyticsOptions {
    /// Consumer group.
    pub group: String,
    /// Topic to read.
    pub topic: String,
    /// Dead-letter topic.
    pub dlt_topic: String,
    /// Retries of transient write failures.
    pub retry: RetryPolicy,
    /// Where to start without committed offsets.
    pub auto_offset_reset: String,
}

impl AnalyticsOptions {
    /// Defaults from the settings.
    pub fn from_settings(settings: &KafkaSettings) -> Self {
        Self {
            group: settings.analytics_group.clone(),
            topic: settings.decisions_topic(),
            dlt_topic: settings.dlt_topic(),
            retry: RetryPolicy::default(),
            auto_offset_reset: "earliest".into(),
        }
    }
}

/// Counts of what the consumer did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AnalyticsStats {
    /// New rows.
    pub stored: u64,
    /// Redeliveries already stored.
    pub duplicates: u64,
    /// Records sent to the dead-letter topic.
    pub dead_lettered: u64,
}

/// Reads `guard.decisions`, writes each record to Postgres (decision row plus daily
/// aggregate in one transaction), sends records that cannot be written to the
/// dead-letter topic with `dlt-*` headers, and commits each offset only after the
/// write or the dead letter succeeded. Returns when `shutdown` turns true.
pub async fn run_analytics(
    writer: Arc<dyn DecisionWriter>,
    settings: KafkaSettings,
    opts: AnalyticsOptions,
    metrics: Option<Arc<Metrics>>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<AnalyticsStats, String> {
    let consumer: StreamConsumer = client_config(&settings)
        .set("group.id", &opts.group)
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("auto.offset.reset", &opts.auto_offset_reset)
        .set("session.timeout.ms", "10000")
        .set("max.poll.interval.ms", "300000")
        .create()
        .map_err(|e| e.to_string())?;
    consumer.subscribe(&[&opts.topic]).map_err(|e| e.to_string())?;
    let dlt = producer(&settings).map_err(|e| e.to_string())?;
    let mut stats = AnalyticsStats::default();
    let count = |label: &str| {
        if let Some(m) = &metrics {
            m.analytics_records.with_label_values(&[label]).inc();
        }
    };
    info!(topic = %opts.topic, group = %opts.group, "analytics consumer started");
    loop {
        let msg = tokio::select! {
            _ = shutdown.changed() => break,
            m = consumer.recv() => m,
        };
        let msg = match msg {
            Ok(m) => m,
            Err(e) => {
                warn!(error = %e, "analytics consumer error");
                tokio::time::sleep(Duration::from_millis(500)).await;
                continue;
            }
        };
        match analytics::handle(writer.as_ref(), msg.key(), msg.payload(), opts.retry, tokio::time::sleep).await {
            Handled::Stored { inserted, attempts } => {
                if inserted {
                    stats.stored += 1;
                    count("stored");
                } else {
                    stats.duplicates += 1;
                    count("duplicate");
                }
                if attempts > 1 {
                    count("retried");
                }
            }
            Handled::DeadLetter(dl) => {
                let origin = RecordOrigin {
                    topic: msg.topic().to_string(),
                    partition: msg.partition(),
                    offset: msg.offset(),
                    group: opts.group.clone(),
                };
                let failed_at = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
                let mut headers = OwnedHeaders::new();
                if let Some(original) = msg.headers() {
                    for h in original.iter() {
                        headers = headers.insert(Header { key: h.key, value: h.value });
                    }
                }
                for (k, v) in analytics::dlt_headers(&dl, &origin, &failed_at) {
                    headers = headers.insert(Header { key: k, value: Some(v.as_bytes()) });
                }
                let mut record: FutureRecord<'_, [u8], [u8]> = FutureRecord::to(&opts.dlt_topic).headers(headers);
                if let Some(k) = msg.key() {
                    record = record.key(k);
                }
                if let Some(p) = msg.payload() {
                    record = record.payload(p);
                }
                // No commit unless the dead letter is durable: the record is read again
                // after a restart or a rebalance.
                if let Err((e, _)) = dlt.send(record, Timeout::After(Duration::from_secs(30))).await {
                    error!(error = %e, offset = msg.offset(), "dead letter failed; not committing");
                    return Err(format!("dead-letter produce failed: {e}"));
                }
                stats.dead_lettered += 1;
                count(dl.reason);
                warn!(reason = dl.reason, error = %dl.message, partition = msg.partition(), offset = msg.offset(),
                      "record sent to the dead-letter topic");
            }
        }
        if let Err(e) = consumer.commit_message(&msg, CommitMode::Sync) {
            warn!(error = %e, "offset commit failed; the record may be written again (writes are idempotent)");
        }
    }
    info!(
        stored = stats.stored,
        duplicates = stats.duplicates,
        dead_lettered = stats.dead_lettered,
        "analytics consumer stopped"
    );
    Ok(stats)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use std::collections::HashMap;

    fn settings(extra: &[(&str, &str)]) -> KafkaSettings {
        let mut m: HashMap<String, String> = [("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")]
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        for (k, v) in extra {
            m.insert(k.to_string(), v.to_string());
        }
        Config::from_source(&m).unwrap().kafka.unwrap()
    }

    #[test]
    fn topics_follow_the_prefix() {
        let s = settings(&[("KAFKA_TOPIC_PREFIX", "t1.")]);
        let names: Vec<String> = service_topics(&s).into_iter().map(|t| t.name).collect();
        assert_eq!(names, ["t1.decisions", "t1.decisions.dlt"]);
        assert_eq!(AnalyticsOptions::from_settings(&s).group, "guard-analytics");
    }

    #[test]
    fn clients_are_created_without_a_broker() {
        let s = settings(&[]);
        assert!(DecisionProducer::new(&s).is_ok());
        let bad = settings(&[("KAFKA_EXTRA_PROPERTIES", "no.such.property=1")]);
        assert!(producer(&bad).is_err());
    }
}

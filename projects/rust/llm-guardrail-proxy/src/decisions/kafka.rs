// Author: Animesh Kumar Dubey

//! Kafka wiring: the idempotent producer of `guard.decisions`, topic creation through
//! the admin API, and the analytics consumer (commit after the write, dead letters).

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use rdkafka::Message;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer, ConsumerContext, StreamConsumer};
use rdkafka::error::KafkaError;
use rdkafka::message::{Header, Headers, OwnedHeaders};
use rdkafka::producer::future_producer::DeliveryFuture;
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

/// Configuration of an idempotent producer (`acks=all`, no duplicates or reordering on
/// retry). Compression and timing are defaults that `KAFKA_EXTRA_PROPERTIES` can change:
/// Azure Event Hubs, for one, takes only gzip.
pub fn producer_config(settings: &KafkaSettings) -> ClientConfig {
    let mut cfg = ClientConfig::new();
    cfg.set("compression.type", "lz4").set("linger.ms", "5").set("message.timeout.ms", "30000");
    for (k, v) in settings.client_properties() {
        cfg.set(k, v);
    }
    cfg.set("enable.idempotence", "true").set("acks", "all");
    cfg
}

/// The producer, see [`producer_config`].
pub fn producer(settings: &KafkaSettings) -> Result<FutureProducer, KafkaError> {
    producer_config(settings).create()
}

/// Why a decision was not produced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SendError {
    /// Text.
    pub message: String,
    /// Whether the broker may take it later. False for a record it can never take.
    pub retryable: bool,
}

impl From<KafkaError> for SendError {
    fn from(e: KafkaError) -> Self {
        let refused = [
            RDKafkaErrorCode::MessageSizeTooLarge,
            RDKafkaErrorCode::InvalidMessage,
            RDKafkaErrorCode::InvalidMessageSize,
            RDKafkaErrorCode::InvalidRecord,
        ];
        let retryable = !e.rdkafka_error_code().is_some_and(|c| refused.contains(&c));
        Self { message: e.to_string(), retryable }
    }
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

    /// Validates a decision against the topic's schema and hands it to the producer, which
    /// keeps the order of the calls. The result comes with [`Self::delivered`].
    pub fn enqueue(&self, d: &Decision) -> Result<DeliveryFuture, SendError> {
        let refused = |message: String| SendError { message, retryable: false };
        let value = serde_json::to_value(d).map_err(|e| refused(e.to_string()))?;
        super::validate(&value).map_err(|e| refused(format!("does not match guard.decisions v1: {e}")))?;
        let payload = value.to_string();
        let headers = OwnedHeaders::new()
            .insert(Header { key: "event-type", value: Some("guard.decision") })
            .insert(Header { key: "schema-version", value: Some("1") })
            .insert(Header { key: "outcome", value: Some(d.outcome.as_str()) });
        let record = FutureRecord::to(&self.topic).key(&d.tenant).payload(&payload).headers(headers);
        self.producer.send_result(record).map_err(|(e, _)| e.into())
    }

    /// Waits for the acknowledgement.
    pub async fn delivered(delivery: DeliveryFuture) -> Result<(), SendError> {
        match delivery.await {
            Ok(Ok(_)) => Ok(()),
            Ok(Err((e, _))) => Err(e.into()),
            Err(_) => Err(SendError { message: "the producer was closed".into(), retryable: false }),
        }
    }

    /// Produces one decision and waits for the acknowledgement.
    pub async fn send(&self, d: &Decision) -> Result<(), SendError> {
        Self::delivered(self.enqueue(d)?).await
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
    /// Delays between attempts while Postgres is unavailable.
    pub retry: RetryPolicy,
    /// Longest time without a poll before the group takes the partitions away.
    pub max_poll_interval: Duration,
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
            max_poll_interval: Duration::from_secs(300),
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

/// Longest time a consumer may take to leave its group and close.
const CLOSE_LIMIT: Duration = Duration::from_secs(5);

/// Leaves the group and closes the consumer, or gives up after `limit`.
///
/// librdkafka 2.16 can wait for ever here: a rebalance that is still in the queue is served while
/// closing, and a request made for it (`rd_kafka_assign`) in the moment in which the group ends is
/// dropped without an answer. So the consumer is closed on a thread of its own, which cannot hold
/// up the end of the process. Nothing is lost: offsets are committed after each record, not here.
pub async fn close<C: ConsumerContext + 'static>(consumer: StreamConsumer<C>, limit: Duration) {
    let (done, closed) = tokio::sync::oneshot::channel::<()>();
    std::thread::spawn(move || {
        drop(consumer);
        let _ = done.send(());
    });
    if tokio::time::timeout(limit, closed).await.is_err() {
        warn!(?limit, "the Kafka consumer did not close in time; stopping without it");
    }
}

/// Reads `guard.decisions`, writes each record to Postgres (decision row plus daily
/// aggregate in one transaction), sends records that cannot be written to the
/// dead-letter topic with `dlt-*` headers, and commits each offset only after the
/// write or the dead letter succeeded. While Postgres is unavailable it waits at the
/// record it has, stays in its group and commits nothing. Returns when `shutdown` turns
/// true.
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
        .set("session.timeout.ms", opts.max_poll_interval.as_millis().min(10_000).to_string())
        .set("max.poll.interval.ms", opts.max_poll_interval.as_millis().to_string())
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
    // Records that arrived while the write of an earlier one was waiting.
    let mut waiting = VecDeque::new();
    let end = loop {
        let msg = match waiting.pop_front() {
            Some(m) => Ok(m),
            None => tokio::select! {
                _ = shutdown.changed() => break Ok(()),
                m = consumer.recv() => m,
            },
        };
        let msg = match msg {
            Ok(m) => m,
            Err(e) => {
                warn!(error = %e, "analytics consumer error");
                tokio::time::sleep(Duration::from_millis(500)).await;
                continue;
            }
        };
        let handled = {
            let work = analytics::handle(writer.as_ref(), msg.key(), msg.payload(), opts.retry, tokio::time::sleep);
            tokio::pin!(work);
            let mut paused = false;
            let handled = loop {
                tokio::select! {
                    h = &mut work => break Some(h),
                    _ = shutdown.changed() => break None,
                    _ = tokio::time::sleep(opts.max_poll_interval / 10) => {
                        // The write takes long: show the group that this member is alive, without
                        // reading on. Repeated, because a rebalance hands out unpaused partitions.
                        match consumer.assignment().and_then(|a| consumer.pause(&a)) {
                            Ok(()) => paused = true,
                            Err(e) => warn!(error = %e, "could not pause the partitions"),
                        }
                        if let Ok(Ok(m)) = tokio::time::timeout(Duration::from_millis(100), consumer.recv()).await {
                            waiting.push_back(m);
                        }
                    }
                }
            };
            if paused {
                if let Err(e) = consumer.assignment().and_then(|a| consumer.resume(&a)) {
                    warn!(error = %e, "could not resume the partitions");
                }
            }
            handled
        };
        // Shutting down in the middle of an outage: not committed, read again after the start.
        let Some(handled) = handled else { break Ok(()) };
        match handled {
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
                let send = async |headers: OwnedHeaders, payload: Option<&[u8]>| {
                    let mut record: FutureRecord<'_, [u8], [u8]> = FutureRecord::to(&opts.dlt_topic).headers(headers);
                    if let Some(k) = msg.key() {
                        record = record.key(k);
                    }
                    if let Some(p) = payload {
                        record = record.payload(p);
                    }
                    dlt.send(record, Timeout::After(Duration::from_secs(30))).await.map_err(|(e, _)| e)
                };
                // No commit unless the dead letter is durable: the record is read again
                // after a restart or a rebalance.
                let mut sent = send(headers.clone(), msg.payload()).await;
                if sent.as_ref().is_err_and(|e| !SendError::from(e.clone()).retryable) {
                    // With the headers the record is over the broker's limit. Where it came from
                    // must still be known, and the partition must go on.
                    let headers = headers.insert(Header { key: "dlt-payload-omitted", value: Some("too large") });
                    sent = send(headers, None).await;
                }
                if let Err(e) = sent {
                    error!(error = %e, offset = msg.offset(), "dead letter failed; not committing");
                    break Err(format!("dead-letter produce failed: {e}"));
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
    };
    drop(waiting);
    // At once, before the producer, whose end takes a while: an assignment that arrives in that
    // time is served by nobody, and closing on it is what can hang.
    close(consumer, CLOSE_LIMIT).await;
    end?;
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
    fn extra_properties_choose_the_compression() {
        let compression = |extra: &[(&str, &str)]| {
            producer_config(&settings(extra)).get("compression.type").map(str::to_string).unwrap()
        };
        assert_eq!(compression(&[]), "lz4");
        let event_hubs = settings(&[("KAFKA_EXTRA_PROPERTIES", "compression.type=gzip;acks=0")]);
        let cfg = producer_config(&event_hubs);
        assert_eq!((cfg.get("compression.type"), cfg.get("acks")), (Some("gzip"), Some("all")));
        assert!(producer(&event_hubs).is_ok(), "librdkafka is built with gzip");
    }

    #[tokio::test]
    async fn a_decision_outside_the_schema_is_not_produced() {
        let p = DecisionProducer::new(&settings(&[])).unwrap();
        let mut d = crate::decisions::sample("acme", crate::guard::Outcome::Allowed, chrono::Utc::now());
        d.model = Some("m".repeat(300));
        let e = p.enqueue(&d).err().expect("refused");
        assert!(!e.retryable && e.message.contains("/model"), "{e:?}");
    }

    #[test]
    fn clients_are_created_without_a_broker() {
        let s = settings(&[]);
        assert!(DecisionProducer::new(&s).is_ok());
        let bad = settings(&[("KAFKA_EXTRA_PROPERTIES", "no.such.property=1")]);
        assert!(producer(&bad).is_err());
    }
}

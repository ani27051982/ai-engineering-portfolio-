// Author: Animesh Kumar Dubey

//! Kafka wiring (librdkafka through `rdkafka`): the idempotent producer behind
//! [`KafkaEvents`], the ingestion consumer (commit after write, dead letters), the
//! replica sync consumer, and topic creation through the admin API.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer, StreamConsumer};
use rdkafka::error::KafkaError;
use rdkafka::message::{BorrowedMessage, Header, Headers, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::types::RDKafkaErrorCode;
use rdkafka::util::Timeout;
use rdkafka::{Message, Offset};
use tokio::sync::watch;
use tracing::{debug, info, warn};

use crate::config::KafkaSettings;
use crate::engine::Engine;
use crate::events::ingest::{self, DeadLetter, IngestOutcome, RecordOrigin, RetryPolicy};
use crate::events::{CollectionChanged, EventSink};

/// Client configuration with the connection and security properties.
pub fn client_config(settings: &KafkaSettings) -> ClientConfig {
    let mut cfg = ClientConfig::new();
    for (k, v) in settings.client_properties() {
        cfg.set(k, v);
    }
    cfg
}

/// Sets each default unless `KAFKA_EXTRA_PROPERTIES` names the property.
fn with_defaults(settings: &KafkaSettings, defaults: &[(&str, &str)]) -> ClientConfig {
    let mut cfg = client_config(settings);
    for (k, v) in defaults {
        if cfg.get(k).is_none() {
            cfg.set(*k, *v);
        }
    }
    cfg
}

/// Properties of [`producer`]. Compression can be changed with `KAFKA_EXTRA_PROPERTIES`
/// (Azure Event Hubs takes only gzip or none). The size limit lies above the broker's usual
/// one, so that every record a consumer could read can also be dead-lettered.
fn producer_config(settings: &KafkaSettings) -> ClientConfig {
    let mut cfg = with_defaults(
        settings,
        &[
            ("compression.type", "lz4"),
            ("linger.ms", "5"),
            ("message.timeout.ms", "30000"),
            ("message.max.bytes", "10000000"),
        ],
    );
    cfg.set("enable.idempotence", "true").set("acks", "all");
    cfg
}

/// An idempotent producer: `enable.idempotence=true` implies `acks=all` and at most
/// five in-flight requests, so retries neither duplicate nor reorder records.
pub fn producer(settings: &KafkaSettings) -> Result<FutureProducer, KafkaError> {
    producer_config(settings).create()
}

/// Publishes `collection.changed` to Kafka, keyed by collection so every change of a
/// collection lands on one partition in order.
pub struct KafkaEvents {
    producer: FutureProducer,
    topic: String,
}

impl std::fmt::Debug for KafkaEvents {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaEvents").field("topic", &self.topic).finish()
    }
}

impl KafkaEvents {
    /// Creates the producer.
    pub fn new(settings: &KafkaSettings) -> Result<Self, KafkaError> {
        Ok(Self { producer: producer(settings)?, topic: settings.changed_topic() })
    }

    /// Waits for queued records to be delivered (on shutdown).
    pub fn flush(&self, timeout: Duration) {
        if let Err(e) = rdkafka::producer::Producer::flush(&self.producer, Timeout::After(timeout)) {
            warn!(error = %e, "producer flush did not complete");
        }
    }
}

#[async_trait]
impl EventSink for KafkaEvents {
    async fn publish(&self, event: &CollectionChanged) -> Result<(), String> {
        let payload = serde_json::to_vec(event).map_err(|e| e.to_string())?;
        let headers = OwnedHeaders::new()
            .insert(Header { key: "event-type", value: Some("collection.changed") })
            .insert(Header { key: "schema-version", value: Some("1") })
            .insert(Header { key: "origin", value: Some(event.origin.as_str()) });
        let record = FutureRecord::to(&self.topic).key(&event.collection).payload(&payload).headers(headers);
        self.producer
            .send(record, Timeout::After(Duration::from_secs(10)))
            .await
            .map(|_| ())
            .map_err(|(e, _)| e.to_string())
    }

    fn kind(&self) -> &'static str {
        "kafka"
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

/// The three topics of the service.
pub fn service_topics(settings: &KafkaSettings) -> Vec<TopicSpec> {
    vec![
        TopicSpec { name: settings.upsert_topic(), partitions: settings.partitions, replication: settings.replication },
        TopicSpec { name: settings.dlt_topic(), partitions: 1, replication: settings.replication },
        TopicSpec {
            name: settings.changed_topic(),
            partitions: settings.partitions,
            replication: settings.replication,
        },
    ]
}

/// Creates the topics that do not exist and waits until every partition has a leader.
pub async fn ensure_topics(settings: &KafkaSettings, topics: &[TopicSpec], timeout: Duration) -> Result<(), String> {
    let admin: AdminClient<DefaultClientContext> = client_config(settings).create().map_err(|e| e.to_string())?;
    let new: Vec<NewTopic<'_>> =
        topics.iter().map(|t| NewTopic::new(&t.name, t.partitions, TopicReplication::Fixed(t.replication))).collect();
    let opts = AdminOptions::new()
        .operation_timeout(Some(Timeout::After(timeout)))
        .request_timeout(Some(Timeout::After(timeout)));
    let mut names: Vec<(String, usize)> = topics.iter().map(|t| (t.name.clone(), t.partitions as usize)).collect();
    for result in admin.create_topics(&new, &opts).await.map_err(|e| e.to_string())? {
        match result {
            Ok(name) => info!(topic = %name, "topic created"),
            Err((name, RDKafkaErrorCode::TopicAlreadyExists)) => {
                debug!(topic = %name, "topic exists");
                // However many partitions it has: whoever created it decided that.
                names.iter_mut().filter(|(n, _)| *n == name).for_each(|(_, partitions)| *partitions = 1);
            }
            Err((name, code)) => return Err(format!("creating topic {name}: {code}")),
        }
    }
    let cfg = client_config(settings);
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

/// Options of the ingestion consumer.
#[derive(Debug, Clone)]
pub struct IngestOptions {
    /// Consumer group.
    pub group: String,
    /// Topic to read.
    pub topic: String,
    /// Dead-letter topic.
    pub dlt_topic: String,
    /// Retry policy for transient failures.
    pub retry: RetryPolicy,
    /// Where to start without committed offsets.
    pub auto_offset_reset: String,
}

impl IngestOptions {
    /// Defaults from the service settings.
    pub fn from_settings(settings: &KafkaSettings) -> Self {
        Self {
            group: settings.ingest_group.clone(),
            topic: settings.upsert_topic(),
            dlt_topic: settings.dlt_topic(),
            retry: RetryPolicy::default(),
            auto_offset_reset: "earliest".into(),
        }
    }
}

/// Counts of what the ingestion consumer did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IngestStats {
    /// Records applied (including unchanged).
    pub applied: u64,
    /// Records sent to the dead-letter topic.
    pub dead_lettered: u64,
}

/// Payload bytes kept of a record that is too large for the dead-letter topic.
const CUT_PAYLOAD: usize = 100_000;

fn too_large(e: &KafkaError) -> bool {
    use RDKafkaErrorCode::{InvalidMessageSize, MessageSizeTooLarge};
    e.rdkafka_error_code().is_some_and(|c| c == MessageSizeTooLarge || c == InvalidMessageSize)
}

/// Writes a failed record to the dead-letter topic: key, payload and headers as they were,
/// plus the `dlt-` headers. With those a record at the broker's size limit no longer fits;
/// it then goes without its own headers and with the start of its payload, and can be
/// read in full at its original offset.
async fn dead_letter(
    dlt: &FutureProducer,
    topic: &str,
    msg: &BorrowedMessage<'_>,
    dl: &DeadLetter,
    group: &str,
) -> Result<(), KafkaError> {
    let origin = RecordOrigin {
        topic: msg.topic().to_string(),
        partition: msg.partition(),
        offset: msg.offset(),
        group: group.to_string(),
    };
    let failed_at = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    let own = ingest::dlt_headers(dl, &origin, &failed_at);
    let mut headers = OwnedHeaders::new();
    if let Some(original) = msg.headers() {
        for h in original.iter() {
            headers = headers.insert(Header { key: h.key, value: h.value });
        }
    }
    let send = async |headers: OwnedHeaders, key: Option<&[u8]>, payload: Option<&[u8]>| {
        let headers = own.iter().fold(headers, |all, (k, v)| all.insert(Header { key: k, value: Some(v.as_bytes()) }));
        let mut record: FutureRecord<'_, [u8], [u8]> = FutureRecord::to(topic).headers(headers);
        record.key = key;
        record.payload = payload;
        dlt.send(record, Timeout::After(Duration::from_secs(30))).await.map(|_| ()).map_err(|(e, _)| e)
    };
    match send(headers, msg.key(), msg.payload()).await {
        Err(e) if too_large(&e) => {
            let size = msg.payload_len().to_string();
            let cut = OwnedHeaders::new().insert(Header { key: "dlt-payload-cut-from-bytes", value: Some(&size) });
            let start = |b: &'_ [u8]| b.len().min(CUT_PAYLOAD);
            send(cut, msg.key().map(|k| &k[..start(k)]), msg.payload().map(|p| &p[..start(p)])).await
        }
        sent => sent,
    }
}

/// Reads `vectors.upsert`, applies each record to the engine (store first, then the
/// index), sends records that cannot be applied to the dead-letter topic, and commits
/// each offset only after the write or the dead letter succeeded. Records of one
/// partition are handled in order. While the store, the model provider or the dead-letter
/// topic is away the consumer goes back to the record and tries it again after a wait, for as
/// long as it takes. Returns when `shutdown` turns true, or with an error when the
/// consumer has to be started again.
pub async fn run_ingest(
    engine: Arc<Engine>,
    settings: KafkaSettings,
    opts: IngestOptions,
    mut shutdown: watch::Receiver<bool>,
) -> Result<IngestStats, String> {
    let consumer: StreamConsumer = with_defaults(
        &settings,
        &[
            ("session.timeout.ms", "10000"),
            // longer than the five attempts at one record can take (see `ingest`)
            ("max.poll.interval.ms", "900000"),
            ("topic.metadata.refresh.interval.ms", "30000"),
        ],
    )
    .set("group.id", &opts.group)
    .set("enable.auto.commit", "false")
    .set("enable.auto.offset.store", "false")
    .set("auto.offset.reset", &opts.auto_offset_reset)
    .create()
    .map_err(|e| e.to_string())?;
    consumer.subscribe(&[&opts.topic]).map_err(|e| e.to_string())?;
    let dlt = producer(&settings).map_err(|e| e.to_string())?;
    let metrics = engine.metrics().clone();
    let mut stats = IngestStats::default();
    let mut waits = 0;
    let mut doubts = ingest::Doubts::default();
    info!(topic = %opts.topic, group = %opts.group, "ingestion consumer started");
    while !*shutdown.borrow() {
        let msg = tokio::select! {
            _ = shutdown.changed() => break,
            m = consumer.recv() => m,
        };
        let msg = match msg {
            Ok(m) => m,
            Err(e) => {
                warn!(error = %e, "ingestion consumer error");
                tokio::time::sleep(Duration::from_millis(500)).await;
                continue;
            }
        };
        let outcome = ingest::handle_record(&engine, msg.key(), msg.payload(), opts.retry).await;
        let unavailable = match doubts.settle(msg.partition(), msg.offset(), outcome) {
            IngestOutcome::Applied { response, attempts } => {
                let label =
                    if response.upserted.is_empty() && response.deleted.is_empty() { "unchanged" } else { "applied" };
                metrics.ingest_records.with_label_values(&[label]).inc();
                if attempts > 1 {
                    metrics.ingest_records.with_label_values(&["retried"]).inc();
                }
                stats.applied += 1;
                debug!(collection = %response.collection, version = response.version, "ingested");
                None
            }
            IngestOutcome::DeadLetter(dl) => match dead_letter(&dlt, &opts.dlt_topic, &msg, &dl, &opts.group).await {
                Ok(()) => {
                    let label = if dl.reason == "poison" { "poison" } else { "dead_lettered" };
                    metrics.ingest_records.with_label_values(&[label]).inc();
                    stats.dead_lettered += 1;
                    warn!(reason = dl.reason, error = %dl.message, partition = msg.partition(), offset = msg.offset(),
                          "record sent to the dead-letter topic");
                    None
                }
                // The offset is not committed unless the dead letter is durable.
                Err(e) => Some(format!("the dead-letter topic did not take the record: {e}")),
            },
            IngestOutcome::Unavailable { message, .. } => Some(message),
        };
        if let Some(reason) = unavailable {
            waits += 1;
            let wait = opts.retry.delay(waits);
            metrics.ingest_records.with_label_values(&["waiting"]).inc();
            warn!(error = %reason, partition = msg.partition(), offset = msg.offset(), waits,
                  "ingestion waits; the record will be handled again");
            // Going back, instead of waiting in place, keeps the consumer polling and in its
            // group. Without going back the next commit would skip the record.
            consumer
                .seek(msg.topic(), msg.partition(), Offset::Offset(msg.offset()), Duration::from_secs(10))
                .map_err(|e| format!("could not go back to offset {}: {e}", msg.offset()))?;
            tokio::select! {
                _ = shutdown.changed() => break,
                () = tokio::time::sleep(wait) => {}
            }
            continue;
        }
        waits = 0;
        if let Err(e) = consumer.commit_message(&msg, CommitMode::Sync) {
            warn!(error = %e, "offset commit failed; the record may be applied again (writes are idempotent)");
        }
    }
    info!(applied = stats.applied, dead_lettered = stats.dead_lettered, "ingestion consumer stopped");
    Ok(stats)
}

/// Reads `collection.changed` from other replicas and applies their changes to this
/// process's index. Each replica uses its own group and starts at the end of the log;
/// what it misses is caught by the periodic reconcile.
pub async fn run_sync(
    engine: Arc<Engine>,
    settings: KafkaSettings,
    group: String,
    mut shutdown: watch::Receiver<bool>,
) -> Result<(), String> {
    let consumer: StreamConsumer = with_defaults(&settings, &[("topic.metadata.refresh.interval.ms", "30000")])
        .set("group.id", &group)
        .set("enable.auto.commit", "true")
        .set("auto.offset.reset", "latest")
        .create()
        .map_err(|e| e.to_string())?;
    consumer.subscribe(&[&settings.changed_topic()]).map_err(|e| e.to_string())?;
    info!(group = %group, "sync consumer started");
    while !*shutdown.borrow() {
        let msg = tokio::select! {
            _ = shutdown.changed() => break,
            m = consumer.recv() => m,
        };
        let msg = match msg {
            Ok(m) => m,
            Err(e) => {
                warn!(error = %e, "sync consumer error");
                tokio::time::sleep(Duration::from_millis(500)).await;
                continue;
            }
        };
        let Some(payload) = msg.payload() else { continue };
        let ev: CollectionChanged = match serde_json::from_slice(payload) {
            Ok(ev) => ev,
            Err(e) => {
                warn!(error = %e, "ignoring an unreadable collection.changed event");
                continue;
            }
        };
        match engine.apply_remote_change(&ev).await {
            Ok(kind) => debug!(collection = %ev.collection, version = ev.version, kind, "remote change"),
            Err(e) => warn!(collection = %ev.collection, error = %e, "remote change failed; reconcile will retry"),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use std::collections::HashMap;

    fn settings(extra: &[(&str, &str)]) -> KafkaSettings {
        let mut m: HashMap<String, String> = [("VSE_ALLOW_ANONYMOUS", "true"), ("KAFKA_BROKERS", "localhost:9092")]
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
        let s = settings(&[("KAFKA_TOPIC_PREFIX", "test-1.")]);
        let names: Vec<String> = service_topics(&s).into_iter().map(|t| t.name).collect();
        assert_eq!(names, ["test-1.vectors.upsert", "test-1.vectors.upsert.dlt", "test-1.collection.changed"]);
        assert_eq!(service_topics(&s)[1].partitions, 1);
    }

    #[test]
    fn clients_are_created_without_a_broker() {
        // librdkafka connects lazily, so creating clients validates the properties only.
        let s = settings(&[]);
        assert!(producer(&s).is_ok());
        assert!(KafkaEvents::new(&s).is_ok());
        let bad = settings(&[("KAFKA_EXTRA_PROPERTIES", "no.such.property=1")]);
        assert!(producer(&bad).is_err());
    }

    #[test]
    fn extra_properties_replace_defaults_but_not_the_delivery_guarantees() {
        let get = |s: &KafkaSettings, k: &str| producer_config(s).get(k).map(str::to_string);
        let s = settings(&[]);
        assert_eq!(get(&s, "compression.type").as_deref(), Some("lz4"));
        assert!(get(&s, "message.max.bytes").unwrap().parse::<u32>().unwrap() > 1_048_588);
        let s = settings(&[("KAFKA_EXTRA_PROPERTIES", "compression.type=gzip;acks=1;enable.idempotence=false")]);
        assert_eq!(get(&s, "compression.type").as_deref(), Some("gzip"));
        assert_eq!(get(&s, "acks").as_deref(), Some("all"));
        assert_eq!(get(&s, "enable.idempotence").as_deref(), Some("true"));
        assert!(producer(&s).is_ok(), "gzip is compiled in");
    }

    #[test]
    fn tls_and_sasl_clients_are_created_with_the_probed_trust_store() {
        let s = settings(&[
            ("KAFKA_SECURITY_PROTOCOL", "SASL_SSL"),
            ("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512"),
            ("KAFKA_SASL_USERNAME", "user"),
            ("KAFKA_SASL_PASSWORD", "not-a-real-password"),
        ]);
        assert!(producer(&s).is_ok());
        let tls = settings(&[("KAFKA_SECURITY_PROTOCOL", "SSL")]);
        assert!(producer(&tls).is_ok());
    }
}

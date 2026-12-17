// Author: Animesh Kumar Dubey

//! Shared helpers for the integration tests (`cargo test --features integration`).
//! Every test works in its own Postgres schema, Redis key prefix and Kafka topics, and
//! removes them at the end.
#![allow(dead_code)]

use std::sync::Arc;

use vse::cache::RedisCache;
use vse::config::{Config, KafkaSettings};
use vse::embed::HashingEmbedder;
use vse::engine::{Engine, EngineSettings};
use vse::events::EventSink;
use vse::llm::ExtractiveAnswerer;
use vse::metrics::Metrics;
use vse::store::PgStore;
use vse::store::postgres::PgOptions;

/// Postgres URL of the test database.
pub fn database_url() -> String {
    std::env::var("TEST_DATABASE_URL")
        .unwrap_or_else(|_| "postgresql://portfolio:portfolio@localhost:5432/vectorsearch".into())
}

/// Redis URL (DB 9).
pub fn redis_url() -> String {
    std::env::var("TEST_REDIS_URL").unwrap_or_else(|_| "redis://localhost:6379/9".into())
}

/// Kafka bootstrap servers.
pub fn kafka_brokers() -> String {
    std::env::var("TEST_KAFKA_BROKERS").unwrap_or_else(|_| "localhost:9092".into())
}

/// A short unique suffix.
pub fn unique() -> String {
    uuid::Uuid::new_v4().simple().to_string()[..10].to_string()
}

/// A migrated store in a fresh schema.
pub struct TestDb {
    /// The store.
    pub store: Arc<PgStore>,
    /// Schema name.
    pub schema: String,
}

impl TestDb {
    /// Creates `vse_test_<random>` and migrates it.
    pub async fn new() -> Self {
        let schema = format!("vse_test_{}", unique());
        let admin =
            PgStore::connect(&PgOptions { url: database_url(), schema: None, pool_max: 1, ca_file: None }).unwrap();
        admin.pool().get().await.unwrap().batch_execute(&format!("CREATE SCHEMA {schema}")).await.unwrap();
        let store = PgStore::connect(&PgOptions {
            url: database_url(),
            schema: Some(schema.clone()),
            pool_max: 4,
            ca_file: None,
        })
        .unwrap();
        store.migrate().await.unwrap();
        Self { store: Arc::new(store), schema }
    }

    /// Opens a second store on the same schema (another "replica").
    pub fn reopen(&self) -> Arc<PgStore> {
        Arc::new(
            PgStore::connect(&PgOptions {
                url: database_url(),
                schema: Some(self.schema.clone()),
                pool_max: 4,
                ca_file: None,
            })
            .unwrap(),
        )
    }

    /// Drops the schema.
    pub async fn drop(self) {
        let admin =
            PgStore::connect(&PgOptions { url: database_url(), schema: None, pool_max: 1, ca_file: None }).unwrap();
        admin.pool().get().await.unwrap().batch_execute(&format!("DROP SCHEMA {} CASCADE", self.schema)).await.unwrap();
    }
}

/// An engine with the offline stand-ins.
pub fn engine(
    store: Arc<dyn vse::store::Store>,
    events: Arc<dyn EventSink>,
    cache: Option<RedisCache>,
    instance: &str,
) -> Arc<Engine> {
    Arc::new(Engine::new(
        store,
        Arc::new(HashingEmbedder::new(128)),
        Arc::new(ExtractiveAnswerer),
        events,
        cache,
        Metrics::new(),
        EngineSettings { instance_id: instance.into(), ..EngineSettings::default() },
    ))
}

/// Kafka settings with a unique topic prefix.
pub fn kafka_settings() -> KafkaSettings {
    let prefix = format!("vse.test-{}.", unique());
    let env: std::collections::HashMap<String, String> = [
        ("VSE_ALLOW_ANONYMOUS", "true".to_string()),
        ("KAFKA_BROKERS", kafka_brokers()),
        ("KAFKA_TOPIC_PREFIX", prefix),
        ("KAFKA_INGEST_GROUP", format!("vse-ingest-test-{}", unique())),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v))
    .collect();
    Config::from_source(&env).unwrap().kafka.unwrap()
}

/// Deletes the topics of a test.
pub async fn delete_topics(settings: &KafkaSettings) {
    use rdkafka::admin::{AdminClient, AdminOptions};
    use rdkafka::client::DefaultClientContext;
    let admin: AdminClient<DefaultClientContext> = vse::events::kafka::client_config(settings).create().unwrap();
    let names = [settings.upsert_topic(), settings.dlt_topic(), settings.changed_topic()];
    let refs: Vec<&str> = names.iter().map(String::as_str).collect();
    let _ = admin.delete_topics(&refs, &AdminOptions::new()).await;
}

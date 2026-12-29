// Author: Animesh Kumar Dubey

//! Prometheus metrics, exported on `GET /metrics`.

use prometheus::{Encoder, HistogramOpts, HistogramVec, IntCounterVec, IntGaugeVec, Opts, Registry, TextEncoder};

/// Every metric the service exports, registered in one registry.
#[derive(Clone)]
pub struct Metrics {
    registry: Registry,
    /// HTTP requests by route, method and status.
    pub http_requests: IntCounterVec,
    /// HTTP latency by route.
    pub http_latency: HistogramVec,
    /// Index searches by collection and strategy (hnsw, brute_force, empty).
    pub searches: IntCounterVec,
    /// Index search latency (seconds) by collection.
    pub search_latency: HistogramVec,
    /// Distance evaluations per search.
    pub search_distance_computations: HistogramVec,
    /// Live vectors per collection.
    pub index_vectors: IntGaugeVec,
    /// Tombstoned nodes per collection.
    pub index_tombstones: IntGaugeVec,
    /// Collection version per collection.
    pub collection_version: IntGaugeVec,
    /// Cache lookups by kind (search, ask) and result (hit, miss, error).
    pub cache: IntCounterVec,
    /// Answers by outcome (answered, refused_support, refused_generator, error).
    pub answers: IntCounterVec,
    /// Model calls by kind (embed, generate) and result (ok, error).
    pub model_calls: IntCounterVec,
    /// Rate limit decisions by result (allowed, limited, error).
    pub rate_limit: IntCounterVec,
    /// Kafka ingestion records by outcome (applied, unchanged, retried, waiting,
    /// dead_lettered, poison).
    pub ingest_records: IntCounterVec,
    /// Kafka consumers that ended with an error and were started again, by consumer.
    pub consumer_restarts: IntCounterVec,
    /// Published collection events by result (ok, error).
    pub events_published: IntCounterVec,
    /// Remote changes applied by kind (incremental, reload, skipped).
    pub sync_applied: IntCounterVec,
    /// Index compactions by collection.
    pub compactions: IntCounterVec,
}

impl Metrics {
    /// Creates and registers every metric.
    pub fn new() -> Self {
        let registry = Registry::new_custom(Some("vse".into()), None).expect("static prefix is valid");
        let counter = |name: &str, help: &str, labels: &[&str]| {
            let c = IntCounterVec::new(Opts::new(name, help), labels).expect("static metric definition");
            registry.register(Box::new(c.clone())).expect("metric registered once");
            c
        };
        let gauge = |name: &str, help: &str, labels: &[&str]| {
            let g = IntGaugeVec::new(Opts::new(name, help), labels).expect("static metric definition");
            registry.register(Box::new(g.clone())).expect("metric registered once");
            g
        };
        let histogram = |name: &str, help: &str, labels: &[&str], buckets: Vec<f64>| {
            let h = HistogramVec::new(HistogramOpts::new(name, help).buckets(buckets), labels)
                .expect("static metric definition");
            registry.register(Box::new(h.clone())).expect("metric registered once");
            h
        };
        let latency =
            vec![0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0];
        Self {
            http_requests: counter("http_requests_total", "HTTP requests", &["route", "method", "status"]),
            http_latency: histogram("http_request_duration_seconds", "HTTP latency", &["route"], latency.clone()),
            searches: counter("searches_total", "Index searches", &["collection", "strategy"]),
            search_latency: histogram("search_duration_seconds", "Index search latency", &["collection"], latency),
            search_distance_computations: histogram(
                "search_distance_computations",
                "Distance evaluations per search",
                &["collection"],
                vec![10.0, 50.0, 100.0, 250.0, 500.0, 1000.0, 2500.0, 5000.0, 10000.0, 50000.0],
            ),
            index_vectors: gauge("index_vectors", "Live vectors in the index", &["collection"]),
            index_tombstones: gauge("index_tombstones", "Tombstoned nodes in the index", &["collection"]),
            collection_version: gauge("collection_version", "Collection write version", &["collection"]),
            cache: counter("cache_lookups_total", "Redis cache lookups", &["kind", "result"]),
            answers: counter("answers_total", "RAG answers", &["outcome"]),
            model_calls: counter("model_calls_total", "Embedding and generation calls", &["kind", "result"]),
            rate_limit: counter("rate_limit_decisions_total", "Rate limit decisions", &["result"]),
            ingest_records: counter("ingest_records_total", "Kafka ingestion records", &["outcome"]),
            consumer_restarts: counter("consumer_restarts_total", "Kafka consumers started again", &["consumer"]),
            events_published: counter("events_published_total", "collection.changed events", &["result"]),
            sync_applied: counter("sync_changes_total", "Changes from other replicas", &["kind"]),
            compactions: counter("compactions_total", "Index compactions", &["collection"]),
            registry,
        }
    }

    /// Prometheus text exposition of every metric.
    pub fn render(&self) -> String {
        let mut buf = Vec::new();
        let encoder = TextEncoder::new();
        if encoder.encode(&self.registry.gather(), &mut buf).is_err() {
            return String::new();
        }
        String::from_utf8(buf).unwrap_or_default()
    }
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_registered_metrics_with_prefix() {
        let m = Metrics::new();
        m.searches.with_label_values(&["docs", "hnsw"]).inc();
        m.index_vectors.with_label_values(&["docs"]).set(42);
        let text = m.render();
        assert!(text.contains("vse_searches_total{collection=\"docs\",strategy=\"hnsw\"} 1"));
        assert!(text.contains("vse_index_vectors{collection=\"docs\"} 42"));
    }
}

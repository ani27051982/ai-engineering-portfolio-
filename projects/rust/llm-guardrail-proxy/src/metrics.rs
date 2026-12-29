// Author: Animesh Kumar Dubey

//! Prometheus metrics, served at `/metrics`.

use prometheus::{
    Encoder, HistogramOpts, HistogramVec, IntCounter, IntCounterVec, IntGauge, IntGaugeVec, Opts, Registry, TextEncoder,
};

/// Every metric of the service.
#[derive(Debug, Clone)]
pub struct Metrics {
    registry: Registry,
    /// Requests by route, tenant, policy and outcome.
    pub requests: IntCounterVec,
    /// Blocks by route and reason.
    pub blocks: IntCounterVec,
    /// Findings by side (`input`/`output`), kind and action.
    pub findings: IntCounterVec,
    /// Total time in the proxy, by route and stream.
    pub latency: HistogramVec,
    /// Time added by the proxy (total minus upstream), by route.
    pub overhead: HistogramVec,
    /// Upstream calls by upstream and result.
    pub upstream_calls: IntCounterVec,
    /// Breaker state by upstream (0 closed, 1 half-open, 2 open).
    pub breaker_state: IntGaugeVec,
    /// Fallbacks taken.
    pub fallbacks: IntCounter,
    /// Rate limit and budget operations answered in process because Redis failed.
    pub limit_fallbacks: IntCounter,
    /// Unreadable events of provider streams, dropped.
    pub dropped_events: IntCounter,
    /// Tokens by tenant and direction.
    pub tokens: IntCounterVec,
    /// Rate limit and budget refusals by tenant and kind.
    pub limited: IntCounterVec,
    /// Decisions by sink result (`kafka`, `postgres`, `dropped`, `failed`).
    pub decisions: IntCounterVec,
    /// Analytics consumer records by result.
    pub analytics_records: IntCounterVec,
    /// Policy reloads by result.
    pub policy_reloads: IntCounterVec,
    /// Unix time of the loaded policy file.
    pub policy_loaded: IntGauge,
    /// Streams in flight.
    pub streams_open: IntGauge,
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

impl Metrics {
    /// Registers every metric in a fresh registry.
    pub fn new() -> Self {
        let registry = Registry::new_custom(Some("guard".into()), None).expect("registry");
        let counter = |name: &str, help: &str, labels: &[&str]| {
            let c = IntCounterVec::new(Opts::new(name, help), labels).expect("metric");
            registry.register(Box::new(c.clone())).expect("register");
            c
        };
        let ms_buckets =
            vec![0.5, 1.0, 2.0, 5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 500.0, 1000.0, 2500.0, 5000.0, 15000.0, 60000.0];
        let hist = |name: &str, help: &str, labels: &[&str], buckets: Vec<f64>| {
            let h = HistogramVec::new(HistogramOpts::new(name, help).buckets(buckets), labels).expect("metric");
            registry.register(Box::new(h.clone())).expect("register");
            h
        };
        let requests = counter("requests_total", "Proxied requests", &["route", "tenant", "policy", "outcome"]);
        let blocks = counter("blocks_total", "Blocked requests and replies", &["route", "reason"]);
        let findings = counter("findings_total", "Detector findings", &["side", "kind", "action"]);
        let latency =
            hist("request_duration_ms", "Time in the proxy to the last byte", &["route", "stream"], ms_buckets);
        let overhead = hist(
            "overhead_ms",
            "Time added by the proxy (total minus time waiting for the upstream)",
            &["route"],
            vec![0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 10.0, 25.0, 50.0, 100.0],
        );
        let upstream_calls = counter("upstream_calls_total", "Upstream attempts", &["upstream", "result"]);
        let breaker_state =
            IntGaugeVec::new(Opts::new("breaker_state", "0 closed, 1 half-open, 2 open"), &["upstream"])
                .expect("metric");
        registry.register(Box::new(breaker_state.clone())).expect("register");
        let single = |name: &str, help: &str| {
            let c = IntCounter::new(name, help).expect("metric");
            registry.register(Box::new(c.clone())).expect("register");
            c
        };
        let fallbacks = single("fallbacks_total", "Requests answered by a fallback upstream");
        let limit_fallbacks = single(
            "limit_fallbacks_total",
            "Rate limit and budget operations answered in process because Redis failed",
        );
        let dropped_events = single("stream_events_dropped_total", "Unreadable events of provider streams");
        let tokens = counter("tokens_total", "Tokens by direction", &["tenant", "direction"]);
        let limited = counter("limited_total", "Rate limit and budget refusals", &["tenant", "kind"]);
        let decisions = counter("decisions_total", "Decisions by sink result", &["result"]);
        let analytics_records = counter("analytics_records_total", "Analytics consumer records", &["result"]);
        let policy_reloads = counter("policy_reloads_total", "Policy reloads", &["result"]);
        let policy_loaded =
            IntGauge::new("policy_loaded_timestamp_seconds", "When the policy file was loaded").expect("metric");
        registry.register(Box::new(policy_loaded.clone())).expect("register");
        let streams_open = IntGauge::new("streams_open", "Streams in flight").expect("metric");
        registry.register(Box::new(streams_open.clone())).expect("register");
        Self {
            registry,
            requests,
            blocks,
            findings,
            latency,
            overhead,
            upstream_calls,
            breaker_state,
            fallbacks,
            limit_fallbacks,
            dropped_events,
            tokens,
            limited,
            decisions,
            analytics_records,
            policy_reloads,
            policy_loaded,
            streams_open,
        }
    }

    /// Text exposition format.
    pub fn render(&self) -> String {
        let mut buf = Vec::new();
        let _ = TextEncoder::new().encode(&self.registry.gather(), &mut buf);
        String::from_utf8(buf).unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_with_the_prefix() {
        let m = Metrics::new();
        m.requests.with_label_values(&["chat_completions", "acme", "standard", "allowed"]).inc();
        m.overhead.with_label_values(&["chat_completions"]).observe(0.3);
        let text = m.render();
        assert!(text.contains("guard_requests_total{outcome=\"allowed\""));
        assert!(text.contains("guard_overhead_ms_bucket"));
    }
}

// Author: Animesh Kumar Dubey

// Package metrics defines the Prometheus metrics of the API and the pipeline
// on a private registry (no global state, so tests can create as many as they
// like).
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

// Metrics holds every collector.
type Metrics struct {
	Registry *prometheus.Registry

	HTTPDuration   *prometheus.HistogramVec
	RateLimited    prometheus.Counter
	Freshness      prometheus.Histogram
	StageDuration  *prometheus.HistogramVec
	Records        *prometheus.CounterVec
	Enrichment     *prometheus.CounterVec
	EnrichAttempts *prometheus.CounterVec
	EmbedCache     *prometheus.CounterVec
	EmbedTexts     prometheus.Counter
	BucketWait     prometheus.Histogram
	Retries        *prometheus.CounterVec
	DeadLetters    *prometheus.CounterVec
	InFlight       prometheus.Gauge
	Commits        *prometheus.CounterVec
	LLMTokens      *prometheus.CounterVec
}

var latencyBuckets = []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30}

// New creates and registers the collectors, plus the Go runtime and process collectors.
func New() *Metrics {
	m := &Metrics{
		Registry: prometheus.NewRegistry(),
		HTTPDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "emb_http_request_duration_seconds", Help: "HTTP request latency by route, method and status code.",
			Buckets: latencyBuckets,
		}, []string{"route", "method", "code"}),
		RateLimited: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "emb_rate_limited_total", Help: "API requests refused by the per-tenant rate limit.",
		}),
		Freshness: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "emb_event_to_searchable_seconds", Help: "Time from the change in the source system (source.ts_ms) to the index write.",
			Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60, 120, 300},
		}),
		StageDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "emb_stage_duration_seconds", Help: "Latency of pipeline stage calls (enrich, embed, write).",
			Buckets: latencyBuckets,
		}, []string{"stage"}),
		Records: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "emb_pipeline_records_total", Help: "Records leaving the pipeline by outcome.",
		}, []string{"outcome"}),
		Enrichment: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "emb_enrichments_total", Help: "Enrichments by source (llm, standin, fallback).",
		}, []string{"source"}),
		EnrichAttempts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "emb_enrichment_attempts_total", Help: "Calls to the enrichment model by outcome (ok, error, invalid).",
		}, []string{"outcome"}),
		EmbedCache: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "emb_embedding_cache_total", Help: "Embedding cache lookups by result (hit, miss).",
		}, []string{"result"}),
		EmbedTexts: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "emb_embedded_texts_total", Help: "Texts sent to the embedding provider.",
		}),
		BucketWait: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "emb_embed_rate_limit_wait_seconds", Help: "Time spent waiting for the provider token bucket.",
			Buckets: latencyBuckets,
		}),
		Retries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "emb_retries_total", Help: "Retried calls by stage.",
		}, []string{"stage"}),
		DeadLetters: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "emb_dead_letters_total", Help: "Records sent to the dead-letter topic by reason.",
		}, []string{"reason"}),
		InFlight: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "emb_records_in_flight", Help: "Records polled but not yet committed.",
		}),
		Commits: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "emb_offset_commits_total", Help: "Offset commits by result (ok, error).",
		}, []string{"result"}),
		LLMTokens: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "emb_llm_tokens_total", Help: "Tokens sent to and received from chat models.",
		}, []string{"model", "kind"}),
	}
	m.Registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		m.HTTPDuration, m.RateLimited, m.Freshness, m.StageDuration, m.Records, m.Enrichment, m.EnrichAttempts,
		m.EmbedCache, m.EmbedTexts, m.BucketWait, m.Retries, m.DeadLetters, m.InFlight, m.Commits, m.LLMTokens)
	return m
}

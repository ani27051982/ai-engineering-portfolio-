// Author: Animesh Kumar Dubey

// Package metrics defines the Prometheus metrics of the API and the worker on a
// private registry (no global state, so tests can create as many as they like).
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

// Metrics holds every collector.
type Metrics struct {
	Registry *prometheus.Registry

	HTTPDuration      *prometheus.HistogramVec
	RetrievalDuration *prometheus.HistogramVec
	StageDuration     *prometheus.HistogramVec
	TimeToFirstToken  prometheus.Histogram
	CacheLookups      *prometheus.CounterVec
	Tokens            *prometheus.CounterVec
	Answers           *prometheus.CounterVec
	DroppedSentences  prometheus.Counter
	InjectionFlags    prometheus.Counter
	RateLimited       prometheus.Counter
	Ingested          *prometheus.CounterVec
	WorkerRecords     *prometheus.CounterVec
}

var latencyBuckets = []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30}

// New creates and registers the collectors, plus the Go runtime and process collectors.
func New() *Metrics {
	m := &Metrics{
		Registry: prometheus.NewRegistry(),
		HTTPDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "rag_http_request_duration_seconds", Help: "HTTP request latency by route, method and status code.",
			Buckets: latencyBuckets,
		}, []string{"route", "method", "code"}),
		RetrievalDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "rag_retrieval_duration_seconds", Help: "Retrieval latency (embedding, search, fusion) by mode.",
			Buckets: latencyBuckets,
		}, []string{"mode"}),
		StageDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "rag_stage_duration_seconds", Help: "Latency of pipeline stages (embed, keyword, vector, rewrite, generate, index).",
			Buckets: latencyBuckets,
		}, []string{"stage"}),
		TimeToFirstToken: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "rag_time_to_first_token_seconds", Help: "Time from request to the first released answer token.",
			Buckets: latencyBuckets,
		}),
		CacheLookups: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "rag_cache_lookups_total", Help: "Semantic cache lookups by result (hit, miss, error).",
		}, []string{"result"}),
		Tokens: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "rag_llm_tokens_total", Help: "Tokens sent to and received from the generator (estimated for the stand-in).",
		}, []string{"generator", "kind"}),
		Answers: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "rag_answers_total", Help: "Answers by outcome (answered, refused) and refusal reason.",
		}, []string{"outcome", "reason"}),
		DroppedSentences: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "rag_dropped_sentences_total", Help: "Answer sentences dropped by the citation check.",
		}),
		InjectionFlags: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "rag_injection_flags_total", Help: "Retrieved chunks flagged by the prompt injection scan.",
		}),
		RateLimited: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "rag_rate_limited_total", Help: "Requests rejected by the per tenant rate limit.",
		}),
		Ingested: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "rag_documents_submitted_total", Help: "Document submissions by ingest mode and outcome.",
		}, []string{"mode", "outcome"}),
		WorkerRecords: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "rag_worker_records_total", Help: "Kafka records handled by the indexing worker by outcome.",
		}, []string{"outcome"}),
	}
	m.Registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		m.HTTPDuration, m.RetrievalDuration, m.StageDuration, m.TimeToFirstToken, m.CacheLookups, m.Tokens,
		m.Answers, m.DroppedSentences, m.InjectionFlags, m.RateLimited, m.Ingested, m.WorkerRecords,
	)
	return m
}

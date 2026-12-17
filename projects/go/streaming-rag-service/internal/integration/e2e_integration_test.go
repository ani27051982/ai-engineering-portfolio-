//go:build integration

// Author: Animesh Kumar Dubey

// Package integration runs the service as production wires it (app.New) against
// real PostgreSQL + pgvector, Redis and Kafka, each test isolated in its own
// schema, key prefix, topics and consumer group.
package integration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/api"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/app"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/config"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/corpus"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/eval"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/events"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/rag"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/testenv"
)

const apiKey = "integration-key-0001"

type env map[string]string

func (e env) get(k string) string { return e[k] }

// newApp builds the application from environment-style settings.
func newApp(t *testing.T, e env, opts app.Options) *app.App {
	t.Helper()
	cfg, err := config.Load(e.get)
	if err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	if os.Getenv("IT_VERBOSE") != "" {
		log = slog.New(slog.NewTextHandler(os.Stderr, nil))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	a, err := app.New(ctx, cfg, log, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(a.Close)
	return a
}

func baseEnv(t *testing.T) env {
	_, prefix := testenv.Redis(t)
	return env{
		"DATABASE_URL": testenv.DatabaseURL(), "DB_SCHEMA": testenv.Schema(t),
		"REDIS_URL": testenv.RedisURL(), "REDIS_KEY_PREFIX": prefix,
		"RAG_API_KEYS": apiKey + "=acme", "LOG_LEVEL": "error",
	}
}

func handler(a *app.App) http.Handler {
	return (&api.Server{Svc: a.Svc, Limiter: a.Limiter, Metrics: a.Metrics, Log: a.Log, APIKeys: a.Cfg.APIKeys,
		Ready: a.ReadyChecks(), AskTimeout: 10 * time.Second, Info: a.Info()}).Handler()
}

func call(t *testing.T, h http.Handler, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("X-API-Key", apiKey)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func docJSON(id, title, text string) string {
	b, _ := json.Marshal(rag.DocumentInput{ID: id, Title: title, Text: text, Metadata: map[string]string{"team": "people"}})
	return string(b)
}

var (
	travelDoc = docJSON("travel", "Travel policy", "# Travel policy\n\n## Booking\n\nFlights must be booked through the travel desk at least 14 days before departure.\n\n## Hotels\n\nThe nightly hotel limit is 180 euros in most cities.\n")
	leaveDoc  = docJSON("leave", "Leave policy", "# Leave policy\n\n## Allowance\n\nEmployees get 27 days of paid annual leave per calendar year.\n\n## Carry over\n\nUp to five unused days carry over to the next year.\n")
)

func TestEndToEndKafkaIngestionAndStreamingAnswers(t *testing.T) {
	e := baseEnv(t)
	k := testenv.Kafka(t)
	e["INGEST_MODE"] = "kafka"
	e["KAFKA_BOOTSTRAP_SERVERS"] = strings.Join(k.Brokers, ",")
	e["KAFKA_TOPIC_PREFIX"] = k.TopicPrefix
	e["KAFKA_CONSUMER_GROUP"] = k.ConsumerGroup
	a := newApp(t, e, app.Options{ClientSuffix: "it-api"})
	if a.PG == nil || a.Redis == nil || a.Producer == nil {
		t.Fatalf("wiring: pg %v redis %v kafka %v", a.PG != nil, a.Redis != nil, a.Producer != nil)
	}
	w := newApp(t, e, app.Options{Producer: true, NoCache: true, ClientSuffix: "it-worker"})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.RunWorker(ctx, nil) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("worker: %v", err)
		}
	})

	h := handler(a)
	rec := call(t, h, "GET", "/readyz", "")
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"kafka":"ok"`) || !strings.Contains(rec.Body.String(), `"redis":"ok"`) {
		t.Fatalf("readyz: %d %s", rec.Code, rec.Body)
	}
	for _, d := range []string{travelDoc, leaveDoc} {
		rec := call(t, h, "POST", "/v1/documents", d)
		if rec.Code != 202 || !strings.HasPrefix(rec.Header().Get("Location"), "/v1/documents/") {
			t.Fatalf("submit: %d %s", rec.Code, rec.Body)
		}
	}
	testenv.Eventually(t, 30*time.Second, "the worker to index both documents", func() bool {
		var st struct {
			ByStatus map[string]int `json:"by_status"`
		}
		_ = json.Unmarshal(call(t, h, "GET", "/v1/stats", "").Body.Bytes(), &st)
		return st.ByStatus["indexed"] == 2
	})
	// Resubmitting identical content publishes nothing.
	if rec := call(t, h, "POST", "/v1/documents", travelDoc); rec.Code != 200 {
		t.Fatalf("unchanged resubmit: %d %s", rec.Code, rec.Body)
	}

	// Streaming answer from PostgreSQL hybrid retrieval.
	ts := httptest.NewServer(h)
	defer ts.Close()
	req, _ := http.NewRequest("POST", ts.URL+"/v1/ask/stream", strings.NewReader(`{"question":"How many days of paid annual leave do employees get?"}`))
	req.Header.Set("X-API-Key", apiKey)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	s := string(body)
	order := []string{"event: retrieval", "event: token", "event: citations", "event: done"}
	pos := 0
	for _, ev := range order {
		i := strings.Index(s[pos:], ev)
		if i < 0 {
			t.Fatalf("missing %q in order:\n%s", ev, s)
		}
		pos += i
	}
	if !strings.Contains(s, "27 days") || !strings.Contains(s, `"doc_id":"leave"`) {
		t.Fatalf("stream:\n%s", s)
	}

	// JSON answers are cached in Redis per tenant and revision.
	q := `{"question":"What is the nightly hotel limit?"}`
	if rec := call(t, h, "POST", "/v1/ask", q); rec.Header().Get("X-Cache") != "miss" || !strings.Contains(rec.Body.String(), "180 euros") {
		t.Fatalf("first ask: %v %s", rec.Header(), rec.Body)
	}
	if rec := call(t, h, "POST", "/v1/ask", q); rec.Header().Get("X-Cache") != "hit" {
		t.Fatalf("second ask: %v", rec.Header())
	}
	keys, err := a.Redis.Keys(context.Background(), e["REDIS_KEY_PREFIX"]+"cache:acme:*").Result()
	if err != nil || len(keys) == 0 {
		t.Fatalf("cache keys: %v %v", keys, err)
	}

	// The worker published one document.indexed per document, valid against its schema.
	cl, err := kgo.NewClient(kgo.SeedBrokers(k.Brokers...), kgo.ConsumeTopics(k.IndexedTopic()), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	var indexed []*kgo.Record
	pctx, pcancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer pcancel()
	for len(indexed) < 2 && pctx.Err() == nil {
		cl.PollFetches(pctx).EachRecord(func(r *kgo.Record) { indexed = append(indexed, r) })
	}
	if len(indexed) != 2 {
		t.Fatalf("document.indexed records: %d", len(indexed))
	}
	for _, r := range indexed {
		if err := a.Svc.Validator.Validate(events.TypeIndexed, "1", r.Value); err != nil {
			t.Fatal(err)
		}
	}

	// Deleting a document bumps the revision, so the cached answer is not reused.
	if rec := call(t, h, "DELETE", "/v1/documents/travel", ""); rec.Code != 200 {
		t.Fatalf("delete: %d", rec.Code)
	}
	if rec := call(t, h, "POST", "/v1/ask", q); rec.Header().Get("X-Cache") != "miss" || !strings.Contains(rec.Body.String(), `"refused":true`) {
		t.Fatalf("after delete: %v %s", rec.Header(), rec.Body)
	}
}

func TestSyncModeRateLimitSharedThroughRedis(t *testing.T) {
	e := baseEnv(t)
	e["RATE_LIMIT_BURST"] = "3"
	e["RATE_LIMIT_RPS"] = "0.01"
	// Two replicas of the API share one bucket per tenant.
	h1, h2 := handler(newApp(t, e, app.Options{})), handler(newApp(t, e, app.Options{}))
	if rec := call(t, h1, "POST", "/v1/documents", travelDoc); rec.Code != 201 {
		t.Fatalf("sync submit: %d %s", rec.Code, rec.Body)
	}
	codes := []int{
		call(t, h2, "POST", "/v1/search", `{"query":"hotel"}`).Code,
		call(t, h1, "POST", "/v1/search", `{"query":"hotel"}`).Code,
		call(t, h2, "POST", "/v1/search", `{"query":"hotel"}`).Code,
	}
	if fmt.Sprint(codes) != "[200 200 429]" {
		t.Fatalf("codes %v", codes)
	}
}

func TestStorePersistsAcrossRestarts(t *testing.T) {
	e := baseEnv(t)
	a := newApp(t, e, app.Options{})
	if rec := call(t, handler(a), "POST", "/v1/documents", leaveDoc); rec.Code != 201 {
		t.Fatalf("submit: %d", rec.Code)
	}
	a.Close()
	b := newApp(t, e, app.Options{})
	rec := call(t, handler(b), "POST", "/v1/ask", `{"question":"How many unused leave days carry over?","no_cache":true}`)
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), "five unused days") {
		t.Fatalf("after restart: %d %s", rec.Code, rec.Body)
	}
}

// TestEvalOnPostgres scores the shipped question set with pgvector HNSW and
// tsvector retrieval, against floors below the numbers measured for README.md.
func TestEvalOnPostgres(t *testing.T) {
	e := baseEnv(t)
	e["CACHE_ENABLED"] = "false"
	a := newApp(t, e, app.Options{NoCache: true})
	ctx := context.Background()
	docs, err := corpus.Load(os.DirFS("../../data/corpus"), ".")
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range docs {
		if _, err := a.Svc.Submit(ctx, "eval", rag.DocumentInput{ID: d.ID, Title: d.Title, Text: d.Text, Source: d.Source, Metadata: d.Metadata}, ""); err != nil {
			t.Fatal(err)
		}
	}
	ds, err := eval.LoadDataset("../../data/eval/questions.json")
	if err != nil {
		t.Fatal(err)
	}
	r := &eval.Runner{Svc: a.Svc, Tenant: "eval", K: 10}
	for _, c := range eval.DefaultConfigs() {
		s, err := r.Retrieval(ctx, ds, c)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("%-10s R@1 %.3f R@5 %.3f R@10 %.3f MRR %.3f nDCG %.3f p50 %dus", s.Name, s.RecallAt1, s.RecallAt5, s.RecallAt10, s.MRR, s.NDCG10, s.P50Micros)
		if s.RecallAt5 < 0.85 || s.RecallAt10 < 0.9 {
			t.Errorf("%s below floor: %+v", s.Name, s)
		}
	}
	as, err := r.Answers(ctx, ds, "hybrid")
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("answers: rate %.3f refusal accuracy %.3f citation validity %.3f", as.AnswerRate, as.RefusalAccuracy, as.CitationValidity)
	if as.CitationValidity < 0.99 || as.RefusalAccuracy < 0.85 || as.AnswerRate < 0.8 {
		t.Errorf("answers below floor: %+v", as)
	}
}

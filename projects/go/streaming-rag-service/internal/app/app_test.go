// Tests for app wiring: URL credential redaction, in-memory setup, the Redis
// CA certificate and the provider factories.
//
// Author: Animesh Kumar Dubey

package app

import (
	"context"
	"io"
	"log/slog"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/config"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/embed"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/events"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/llm"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/rag"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/store/memstore"
)

func TestRedactURL(t *testing.T) {
	cases := map[string]string{
		"postgres://portfolio:secret@db:5432/ragsearch?sslmode=require": "postgres://portfolio:***@db:5432/ragsearch?sslmode=require",
		"rediss://:token@cache:6380/0":                                  "rediss://:***@cache:6380/0",
		"redis://localhost:6379/8":                                      "redis://localhost:6379/8",
		"not a url":                                                     "not a url",
	}
	for in, want := range cases {
		if got := RedactURL(in); got != want {
			t.Errorf("%q: %q", in, got)
		}
	}
}

func TestNewInMemoryWiring(t *testing.T) {
	cfg, err := config.Load(getter{"RAG_API_KEYS": "app-test-key-1=demo", "QUERY_REWRITE": "standin",
		"GLOSSARY_FILE": "../../data/glossary.json"}.get)
	if err != nil {
		t.Fatal(err)
	}
	a, err := New(context.Background(), cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	info := a.Info()
	want := map[string]string{"store": "memory", "cache": "memory", "limiter": "memory", "ingest_mode": "sync",
		"embedder": "hashing-stand-in-384", "generator": "extractive-stand-in", "rewriter": "glossary-stand-in"}
	for k, v := range want {
		if info[k] != v {
			t.Errorf("info[%s] = %q, want %q", k, info[k], v)
		}
	}
	if a.Producer != nil || a.Redis != nil || a.PG != nil || a.Mem == nil {
		t.Fatal("unexpected dependencies in memory mode")
	}
	checks := a.ReadyChecks()
	if len(checks) != 1 || checks["store"](context.Background()) != nil {
		t.Fatalf("ready checks %v", checks)
	}
	if err := a.RunWorker(context.Background(), nil); err == nil {
		t.Fatal("worker without Kafka started")
	}
}

type getter map[string]string

func (g getter) get(k string) string { return g[k] }

func TestRedisCACert(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	if _, err := config.Load(getter{"REDIS_URL": "redis://cache:6379/0", "REDIS_CA_CERT": "x"}.get); err == nil {
		t.Fatal("CA certificate accepted without TLS")
	}
	cfg, err := config.Load(getter{"REDIS_URL": "rediss://cache.invalid:6378/0", "REDIS_CA_CERT": "not a certificate"}.get)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := OpenRedis(context.Background(), cfg, log); err == nil {
		t.Fatal("invalid PEM accepted")
	}
}

func TestProviderFactories(t *testing.T) {
	cfg := config.Config{EmbeddingDim: 32, HTTPTimeout: time.Second}
	if e, ok := NewEmbedder(cfg).(*embed.Hashing); !ok || e.Dim() != 32 {
		t.Fatalf("default embedder: %T", NewEmbedder(cfg))
	}
	cfg.EmbeddingsProvider = "openai"
	cfg.OpenAIEmbedModel = "text-embedding-3-small"
	if e, ok := NewEmbedder(cfg).(*embed.OpenAI); !ok || e.Model != "text-embedding-3-small" || e.D != 32 {
		t.Fatalf("openai embedder: %#v", NewEmbedder(cfg))
	}

	if _, ok := NewGenerator(cfg).(*llm.Extractive); !ok {
		t.Fatalf("default generator: %T", NewGenerator(cfg))
	}
	cfg.LLMProvider = "openai"
	if _, ok := NewGenerator(cfg).(*llm.OpenAI); !ok {
		t.Fatalf("openai generator: %T", NewGenerator(cfg))
	}
	cfg.LLMProvider = "anthropic"
	anthropic := NewGenerator(cfg)
	if _, ok := anthropic.(*llm.Anthropic); !ok {
		t.Fatalf("anthropic generator: %T", anthropic)
	}

	if r, err := NewRewriter(cfg, anthropic); r != nil || err != nil {
		t.Fatalf("rewrite off: %v %v", r, err)
	}
	cfg.QueryRewrite = "llm"
	if r, err := NewRewriter(cfg, anthropic); err != nil || r == nil {
		t.Fatalf("llm rewriter: %v %v", r, err)
	}
	if _, err := NewRewriter(cfg, &llm.Extractive{}); err == nil || !strings.Contains(err.Error(), "QUERY_REWRITE=llm needs") {
		t.Fatalf("llm rewriter on the stand-in: %v", err)
	}
	cfg.QueryRewrite = "standin"
	cfg.GlossaryFile = filepath.Join(t.TempDir(), "missing.json")
	if _, err := NewRewriter(cfg, anthropic); err == nil {
		t.Fatal("a missing glossary file must be an error")
	}
}

// silentListener accepts connections and never answers, like a host behind a
// network that drops packets.
func silentListener(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			t.Cleanup(func() { c.Close() })
		}
	}()
	return ln.Addr().String()
}

func TestASilentRedisDoesNotHoldRequests(t *testing.T) {
	cfg, err := config.Load(getter{"REDIS_URL": "redis://" + silentListener(t) + "/0"}.get)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	a, err := New(ctx, cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if _, err := a.Svc.Submit(ctx, "demo", rag.DocumentInput{ID: "d", Title: "Travel", Text: "The nightly hotel limit is 180 euros."}, ""); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if _, err := a.Limiter.Allow(ctx, "demo", 1); err == nil {
		t.Fatal("a silent Redis answered")
	}
	resp, err := a.Svc.Ask(ctx, "demo", rag.AskRequest{Question: "What is the nightly hotel limit?"}, nil)
	if err != nil || resp.Refused {
		t.Fatalf("%+v %v", resp, err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("a question took %s", d)
	}
	pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := a.ReadyChecks()["redis"](pctx); err == nil || pctx.Err() != nil {
		t.Fatalf("redis check: %v", err)
	}
}

func TestTheAPIStartsWithoutKafkaAndTheWorkerDoesNot(t *testing.T) {
	old := topicsTimeout
	topicsTimeout = 100 * time.Millisecond
	defer func() { topicsTimeout = old }()
	cfg, err := config.Load(getter{"KAFKA_BOOTSTRAP_SERVERS": silentListener(t), "INGEST_MODE": "kafka", "KAFKA_CREATE_TOPICS": "true"}.get)
	if err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	a, err := New(context.Background(), cfg, log, Options{})
	if err != nil {
		t.Fatalf("the API needs Kafka to start: %v", err)
	}
	a.Close() // ends the background attempts
	if w, err := New(context.Background(), cfg, log, Options{Producer: true}); err == nil {
		w.Close()
		t.Fatal("the worker started without its topics")
	}
}

func TestEveryStopsWhenAsked(t *testing.T) {
	n := 0
	every(context.Background(), time.Millisecond, func() bool { n++; return n < 3 })
	if n != 3 {
		t.Fatalf("%d calls", n)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	every(ctx, time.Hour, func() bool { t.Fatal("called after the end"); return false })
}

func TestQueuedDocumentsAreNotPublishedAgainDuringABacklog(t *testing.T) {
	ctx := context.Background()
	cfg, err := config.Load(getter{}.get)
	if err != nil {
		t.Fatal(err)
	}
	a, err := New(ctx, cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	bus := events.NewMemoryBus()
	a.Svc.Publisher, a.Svc.Topic, a.Svc.Opts.IngestMode = bus.Producer(), "submitted", "kafka"
	mem := a.Store.(*memstore.Store)
	mem.Now = func() time.Time { return time.Now().Add(-time.Hour) }
	if _, err := a.Svc.Submit(ctx, "demo", rag.DocumentInput{ID: "d", Title: "Travel", Text: "The nightly hotel limit is 180 euros."}, ""); err != nil {
		t.Fatal(err)
	}
	mem.Now = time.Now
	for _, behind := range []time.Time{{}, time.Now().Add(-20 * time.Minute)} {
		if a.requeue(ctx, behind); len(bus.Records("submitted")) != 1 {
			t.Fatalf("a worker that has got to %v made its backlog longer", behind)
		}
	}
	if a.requeue(ctx, time.Now()); len(bus.Records("submitted")) != 2 {
		t.Fatal("an idle worker did not publish the lost event again")
	}
}

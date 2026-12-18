// Tests for app wiring: URL credential redaction, in-memory setup, the Redis
// CA certificate and the provider factories.
//
// Author: Animesh Kumar Dubey

package app

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/config"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/embed"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/llm"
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

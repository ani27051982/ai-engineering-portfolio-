// Unit tests for wiring the app: model providers, snapshots, Redis settings
// and the pipeline configuration, without external services.
//
// Author: Animesh Kumar Dubey

package app

import (
	"context"
	"encoding/json"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/config"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/domain"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/enrich"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/llm"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/query"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/store/memstore"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/store/storetest"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/stream"
)

func cfgFrom(t *testing.T, env map[string]string) config.Config {
	t.Helper()
	cfg, err := config.Load(func(k string) string { return env[k] })
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func tokens(t *testing.T, a *App, model, dir string) float64 {
	t.Helper()
	var m dto.Metric
	if err := a.Metrics.LLMTokens.WithLabelValues(model, dir).Write(&m); err != nil {
		t.Fatal(err)
	}
	return m.GetCounter().GetValue()
}

var quiet = slog.New(slog.DiscardHandler)

// fakeModels answers OpenAI chat completions and Anthropic messages.
func fakeModels(t *testing.T) *httptest.Server {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/chat/completions":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{"message": map[string]any{"content": `{"ok":true}`}, "finish_reason": "stop"}},
				"usage":   map[string]int{"prompt_tokens": 11, "completion_tokens": 3}})
		case "/v1/messages":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"content": []map[string]any{{"type": "text", "text": `{"ok":true}`}}, "stop_reason": "end_turn",
				"usage": map[string]int{"input_tokens": 7, "output_tokens": 2}})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestBuildWithModelProvidersCountsTokens(t *testing.T) {
	srv := fakeModels(t)
	cfg := cfgFrom(t, map[string]string{
		"ENRICH_PROVIDER": "openai", "LLM_PROVIDER": "anthropic", "EMBEDDINGS_PROVIDER": "openai",
		"OPENAI_API_KEY": "sk-test", "OPENAI_BASE_URL": srv.URL, "ANTHROPIC_API_KEY": "ak-test", "ANTHROPIC_BASE_URL": srv.URL,
		"EMBEDDING_DIM": "16",
	})
	a, err := Build(context.Background(), cfg, quiet, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if a.EnrichModel != "openai:"+cfg.OpenAIModel || a.AnswerModel != "anthropic:"+cfg.AnthropicModel {
		t.Fatalf("models %s %s", a.EnrichModel, a.AnswerModel)
	}
	if !strings.HasPrefix(a.Embedder.Name(), "openai") {
		t.Fatalf("embedder %s", a.Embedder.Name())
	}
	enricher := a.Enricher.Primary.(*enrich.LLM).Chat
	answerer := a.Answerer.(*query.LLMAnswerer).Chat
	for _, c := range []struct {
		chat     llm.Chat
		in, out  float64
		provider string
	}{{enricher, 11, 3, a.EnrichModel}, {answerer, 7, 2, a.AnswerModel}} {
		resp, err := c.chat.Complete(context.Background(), llm.Request{System: "s", User: "u", MaxTokens: 10})
		if err != nil || resp.Text != `{"ok":true}` {
			t.Fatalf("%s: %v %+v", c.provider, err, resp)
		}
		if got := tokens(t, a, c.provider, "input"); got != c.in {
			t.Fatalf("%s input tokens %v", c.provider, got)
		}
		if got := tokens(t, a, c.provider, "output"); got != c.out {
			t.Fatalf("%s output tokens %v", c.provider, got)
		}
	}
	// A failed call counts nothing.
	bad := cfg
	bad.OpenAIBaseURL = srv.URL + "/missing"
	b, err := Build(context.Background(), bad, quiet, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if _, err := b.Enricher.Primary.(*enrich.LLM).Chat.Complete(context.Background(), llm.Request{User: "u"}); err == nil {
		t.Fatal("missing endpoint should fail")
	}
}

func TestBuildLoadsTheSnapshotAndChecksTheEmbedder(t *testing.T) {
	dir := t.TempDir()
	snap := filepath.Join(dir, "index.json")
	cfg := cfgFrom(t, map[string]string{"EMB_SNAPSHOT_FILE": snap})

	// A missing snapshot starts an empty index.
	a, err := Build(context.Background(), cfg, quiet, Options{})
	if err != nil {
		t.Fatal(err)
	}
	m := a.Store.(*memstore.Store)
	rec := storetest.Rec(t, "demo", "TCK-000001", domain.KindTicket, 1, "Charged twice", "Charged twice for one renewal.",
		"billing", "neutral", time.Date(2026, 11, 2, 8, 0, 0, 0, time.UTC))
	if _, err := m.Apply(context.Background(), rec); err != nil {
		t.Fatal(err)
	}
	if err := m.Save(snap); err != nil {
		t.Fatal(err)
	}
	a.Close()

	if a, err = Build(context.Background(), cfg, quiet, Options{}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Store.Get(context.Background(), "demo", "TCK-000001"); err != nil {
		t.Fatalf("snapshot not loaded: %v", err)
	}
	a.Close()

	// The snapshot was built with another embedder.
	other := cfg
	other.EmbeddingDim = a.Embedder.Dim() / 2
	if _, err := Build(context.Background(), other, quiet, Options{}); err == nil || !strings.Contains(err.Error(), "start from an empty index") {
		t.Fatalf("embedder mismatch: %v", err)
	}
	_ = os.WriteFile(snap, []byte("{broken"), 0o644)
	if _, err := Build(context.Background(), cfg, quiet, Options{}); err == nil || !strings.Contains(err.Error(), "load snapshot") {
		t.Fatalf("broken snapshot: %v", err)
	}
}

func TestOpenRedisErrors(t *testing.T) {
	dir := t.TempDir()
	notPEM := filepath.Join(dir, "ca.pem")
	_ = os.WriteFile(notPEM, []byte("hello"), 0o600)
	if _, err := OpenRedis("http://nope", ""); err == nil || !strings.Contains(err.Error(), "REDIS_URL") {
		t.Fatalf("bad url: %v", err)
	}
	if _, err := OpenRedis("rediss://127.0.0.1:1/0", filepath.Join(dir, "missing.pem")); err == nil || !strings.Contains(err.Error(), "REDIS_CA_CERT") {
		t.Fatalf("missing ca: %v", err)
	}
	if _, err := OpenRedis("rediss://127.0.0.1:1/0", notPEM); err == nil || !strings.Contains(err.Error(), "no certificate") {
		t.Fatalf("bad ca: %v", err)
	}
}

func TestBuildStartsWithoutRedis(t *testing.T) {
	ctx := context.Background()
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := ln.Addr().String()
	ln.Close()
	cfg := cfgFrom(t, map[string]string{"REDIS_URL": "redis://" + addr + "/0"})
	a, err := Build(ctx, cfg, quiet, Options{})
	if err != nil {
		t.Fatalf("an unreachable Redis stopped the start: %v", err)
	}
	defer a.Close()
	if a.Redis == nil || a.Limiter.Kind() != "redis" {
		t.Fatal("Redis must be used again as soon as it answers")
	}
	if a, err := Build(ctx, cfg, quiet, Options{NoRedis: true}); err != nil || a.Redis != nil {
		t.Fatalf("NoRedis: %v", err)
	}
}

func TestPipelineConfigAndNewPipeline(t *testing.T) {
	cfg := cfgFrom(t, map[string]string{"PIPELINE_LANES": "3", "SINK_BATCH": "7", "KAFKA_TOPIC_PREFIX": "x."})
	a, err := Build(context.Background(), cfg, quiet, Options{Store: memstore.New()})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	pc := a.PipelineConfig("group-1")
	if pc.Group != "group-1" || pc.Lanes != 3 || pc.SinkBatch != 7 || pc.DLTTopic != cfg.Kafka.DLTTopic() || pc.UpdatedTopic != cfg.Kafka.UpdatedTopic() {
		t.Fatalf("%+v", pc)
	}
	log := stream.NewMemLog(1)
	if p := a.NewPipeline(pc, log.Consumer("group-1", cfg.Kafka.EventsTopic()), log.Producer(), nil); p == nil {
		t.Fatal("no pipeline")
	}
}

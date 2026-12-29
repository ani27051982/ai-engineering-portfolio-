// Author: Animesh Kumar Dubey

// Package app wires the configuration into running components: the store, the
// Redis-backed helpers (or their in-process stand-ins), the model adapters and
// the query service. The CLI commands and the tests build on it.
package app

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/bucket"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/chunk"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/config"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/dedup"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/embcache"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/embed"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/enrich"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/httpx"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/llm"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/metrics"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/pipeline"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/query"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/ratelimit"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/retry"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/schema"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/stats"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/store"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/store/memstore"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/store/pgstore"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/stream"
)

// App holds the wired components.
type App struct {
	Cfg       config.Config
	Log       *slog.Logger
	Metrics   *metrics.Metrics
	Validator *schema.Validator

	Store   store.Store
	Redis   redis.UniversalClient // nil without REDIS_URL
	Cache   embcache.Cache
	Dedup   dedup.Window
	Limiter ratelimit.Limiter

	Embedder embed.Embedder // rate limited
	Enricher enrich.Guarded
	Answerer query.Answerer
	Query    *query.Service

	// EnrichModel and AnswerModel name the models, or the stand-ins.
	EnrichModel string
	AnswerModel string
}

// Options adjust Build.
type Options struct {
	// Store replaces the configured store (tests, in-memory replays).
	Store store.Store
	// NoRedis ignores REDIS_URL (in-memory replays and benchmarks).
	NoRedis bool
}

// Build wires everything from cfg.
func Build(ctx context.Context, cfg config.Config, log *slog.Logger, opt Options) (*App, error) {
	a := &App{Cfg: cfg, Log: log, Metrics: metrics.New(), Validator: schema.MustNew()}
	var err error
	if a.Store, err = a.openStore(ctx, opt); err != nil {
		return nil, err
	}
	if cfg.RedisURL != "" && !opt.NoRedis {
		if a.Redis, err = OpenRedis(cfg.RedisURL, cfg.RedisCACert); err != nil {
			a.Close()
			return nil, err
		}
		// Redis only saves work (cache, dedup window) and shares limits and
		// statistics: a process that starts while it is away runs without it, and
		// uses it as soon as it answers
		pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		if err := a.Redis.Ping(pctx).Err(); err != nil {
			log.Warn("Redis does not answer; starting without the cache, the dedup window, the shared rate limit and the statistics", "err", err)
		}
		cancel()
	}
	p := cfg.Pipeline
	if a.Redis != nil {
		a.Cache = &embcache.Redis{Client: a.Redis, Prefix: cfg.RedisKeyPrefix, TTL: p.EmbedCacheTTL}
		a.Dedup = &dedup.Redis{Client: a.Redis, Prefix: cfg.RedisKeyPrefix, TTL: p.DedupWindow}
		a.Limiter = &ratelimit.Redis{Client: a.Redis, Prefix: cfg.RedisKeyPrefix, Rate: cfg.RateLimitRPS, Burst: cfg.RateLimitBurst}
	} else {
		a.Cache = embcache.NewMemory(p.EmbedCacheSize)
		a.Dedup = dedup.NewMemory(p.DedupWindow)
		a.Limiter = ratelimit.NewMemory(cfg.RateLimitRPS, cfg.RateLimitBurst)
	}

	client := &http.Client{Timeout: cfg.HTTPTimeout}
	poster := httpx.Poster{Client: client, Retry: retry.Policy{MaxAttempts: 3, Base: 500 * time.Millisecond, Max: 8 * time.Second,
		OnRetry: func(int, error, time.Duration) { a.Metrics.Retries.WithLabelValues("model_http").Inc() }}}

	var base embed.Embedder = embed.Hashing{D: cfg.EmbeddingDim}
	if cfg.EmbeddingsProvider == "openai" {
		base = &embed.OpenAI{BaseURL: cfg.OpenAIBaseURL, APIKey: cfg.OpenAIAPIKey, Model: cfg.OpenAIEmbedModel, D: cfg.EmbeddingDim, Poster: poster}
	}
	a.Embedder = embed.Limited{Embedder: base, Bucket: bucket.PerMinute(p.EmbedTokensPerMin),
		OnWait: func(s float64) { a.Metrics.BucketWait.Observe(s) }}
	if err := a.Store.CheckEmbedder(ctx, a.Embedder.Name(), a.Embedder.Dim()); err != nil {
		a.Close()
		return nil, err
	}

	chat := func(provider string) llm.Chat {
		var c llm.Chat
		switch provider {
		case "openai":
			c = &llm.OpenAI{BaseURL: cfg.OpenAIBaseURL, APIKey: cfg.OpenAIAPIKey, Model: cfg.OpenAIModel, Poster: poster}
		case "anthropic":
			c = &llm.Anthropic{BaseURL: cfg.AnthropicBaseURL, APIKey: cfg.AnthropicAPIKey, Model: cfg.AnthropicModel, Poster: poster}
		default:
			return nil
		}
		return metered{Chat: c, m: a.Metrics}
	}
	modelRetry := retry.Policy{MaxAttempts: 2, Base: 200 * time.Millisecond, Max: 2 * time.Second}
	a.Enricher = enrich.Guarded{Primary: enrich.StandIn{}, Retry: modelRetry,
		OnAttempt: func(o string) { a.Metrics.EnrichAttempts.WithLabelValues(o).Inc() }}
	a.EnrichModel = enrich.StandInName
	if c := chat(cfg.EnrichProvider); c != nil {
		a.Enricher.Primary = &enrich.LLM{Chat: c, Validator: a.Validator, MaxTokens: 300}
		a.EnrichModel = c.Name()
	}
	a.Answerer = query.Extractive{}
	a.AnswerModel = query.ExtractiveName
	if c := chat(cfg.LLMProvider); c != nil {
		a.Answerer = &query.LLMAnswerer{Chat: c, Validator: a.Validator, Retry: modelRetry}
		a.AnswerModel = c.Name()
	}
	a.Query = &query.Service{Store: a.Store, Embedder: a.Embedder, Cache: a.Cache, Chunker: a.Chunker(),
		Answerer: a.Answerer, Candidates: cfg.SearchCandidates, MinArticleScore: 0.2}
	return a, nil
}

// Chunker is the configured chunker.
func (a *App) Chunker() chunk.Chunker {
	return chunk.Chunker{MaxTokens: a.Cfg.Pipeline.ChunkMaxTokens, Overlap: a.Cfg.Pipeline.ChunkOverlap}
}

func (a *App) openStore(ctx context.Context, opt Options) (store.Store, error) {
	if opt.Store != nil {
		return opt.Store, nil
	}
	if a.Cfg.DatabaseURL == "" {
		m := memstore.New()
		if f := a.Cfg.SnapshotFile; f != "" {
			if err := m.Load(f); err != nil && !errors.Is(err, os.ErrNotExist) {
				return nil, fmt.Errorf("load snapshot %s: %w", f, err)
			}
		}
		return m, nil
	}
	return pgstore.Open(ctx, pgstore.Options{URL: a.Cfg.DatabaseURL, Schema: a.Cfg.DBSchema, MaxConns: a.Cfg.DBMaxConns,
		Migrate: a.Cfg.DBMigrate, EfSearch: a.Cfg.HNSWEfSearch})
}

// OpenRedis returns a client for url (redis:// or rediss://), trusting caFile when
// given. It connects on first use, and again after an outage.
func OpenRedis(url, caFile string) (redis.UniversalClient, error) {
	opt, err := redis.ParseURL(url)
	if err != nil {
		return nil, fmt.Errorf("REDIS_URL: %w", err)
	}
	if caFile != "" && opt.TLSConfig != nil {
		pem, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("REDIS_CA_CERT: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, errors.New("REDIS_CA_CERT: no certificate found")
		}
		opt.TLSConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12, ServerName: opt.TLSConfig.ServerName}
	}
	opt.ContextTimeoutEnabled = true // the callers' deadlines also end a read from a host that vanished
	return redis.NewClient(opt), nil
}

// PipelineConfig is the pipeline's configuration for consumer group group.
func (a *App) PipelineConfig(group string) pipeline.Config {
	p, k := a.Cfg.Pipeline, a.Cfg.Kafka
	return pipeline.Config{Group: group, UpdatedTopic: k.UpdatedTopic(), DLTTopic: k.DLTTopic(),
		Lanes: p.Lanes, StageBuffer: p.StageBuffer, EnrichConcurrency: p.EnrichConcurrency,
		EmbedBatchSize: p.EmbedBatchSize, EmbedLinger: p.EmbedLinger, SinkBatch: p.SinkBatch,
		CommitInterval: p.CommitInterval, DrainTimeout: p.DrainTimeout,
		Retry:   retry.Policy{MaxAttempts: p.RetryMaxAttempts, Base: p.RetryBase, Max: p.RetryMax},
		Chunker: a.Chunker()}
}

// NewPipeline builds a pipeline over src and prod.
func (a *App) NewPipeline(cfg pipeline.Config, src stream.Source, prod stream.Producer, col *stats.Collector) *pipeline.Pipeline {
	return pipeline.New(cfg, pipeline.Deps{Source: src, Producer: prod, Store: a.Store, Validator: a.Validator,
		Enricher: a.Enricher, Embedder: a.Embedder, Cache: a.Cache, Dedup: a.Dedup, Stats: col, Metrics: a.Metrics,
		Log: a.Log})
}

// Close releases the store and Redis.
func (a *App) Close() {
	if a.Store != nil {
		a.Store.Close()
	}
	if a.Redis != nil {
		_ = a.Redis.Close()
	}
}

// metered counts model tokens.
type metered struct {
	llm.Chat
	m *metrics.Metrics
}

func (c metered) Complete(ctx context.Context, req llm.Request) (llm.Response, error) {
	resp, err := c.Chat.Complete(ctx, req)
	if err == nil {
		c.m.LLMTokens.WithLabelValues(c.Name(), "input").Add(float64(resp.InputTokens))
		c.m.LLMTokens.WithLabelValues(c.Name(), "output").Add(float64(resp.OutputTokens))
	}
	return resp, err
}

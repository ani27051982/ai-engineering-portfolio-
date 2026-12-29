// Author: Animesh Kumar Dubey

// Package app wires the service together from configuration: it picks the
// store, cache, rate limiter, embedder, generator and event bus, choosing the
// in-memory implementation for any dependency that is not configured.
package app

import (
	"cmp"
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/cache"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/chunk"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/config"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/embed"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/events"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/httpx"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/llm"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/metrics"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/migrate"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/rag"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/ratelimit"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/retrieve"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/rewrite"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/store"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/store/memstore"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/store/pgstore"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/migrations"
)

// NewLogger builds the process logger.
func NewLogger(cfg config.Config, w *os.File) *slog.Logger {
	var lvl slog.Level
	_ = lvl.UnmarshalText([]byte(cfg.LogLevel))
	opts := &slog.HandlerOptions{Level: lvl}
	if cfg.LogFormat == "text" {
		return slog.New(slog.NewTextHandler(w, opts))
	}
	return slog.New(slog.NewJSONHandler(w, opts))
}

// Options select optional parts.
type Options struct {
	// Producer opens a Kafka producer even when INGEST_MODE is sync (the worker).
	Producer bool
	// NoCache disables the answer cache (eval).
	NoCache bool
	// ClientSuffix distinguishes Kafka client ids (api, worker).
	ClientSuffix string
}

// App is the wired service.
type App struct {
	Cfg      config.Config
	Log      *slog.Logger
	Metrics  *metrics.Metrics
	Store    store.Store
	Mem      *memstore.Store // set when the store is in memory
	PG       *pgstore.Store  // set when the store is Postgres
	Redis    redis.UniversalClient
	Producer events.Producer // Kafka producer, nil unless needed
	Kafka    *kgo.Client
	Limiter  ratelimit.Limiter
	Svc      *rag.Service
	closers  []func()
}

// Close releases everything in reverse order of acquisition.
func (a *App) Close() {
	for i := len(a.closers) - 1; i >= 0; i-- {
		a.closers[i]()
	}
	a.closers = nil
}

// MigrateUp applies the embedded migrations.
func MigrateUp(ctx context.Context, pg *pgstore.Store) ([]int, error) {
	ms, err := migrate.Load(migrations.FS)
	if err != nil {
		return nil, err
	}
	return migrate.Apply(ctx, pg.Pool(), ms)
}

// OpenStore opens Postgres when DATABASE_URL is set (running migrations when
// DB_AUTO_MIGRATE is true), otherwise a memory store loaded from
// RAG_SNAPSHOT_FILE when that is set.
func OpenStore(ctx context.Context, cfg config.Config, log *slog.Logger) (store.Store, error) {
	if cfg.DatabaseURL == "" {
		m := memstore.New()
		if cfg.SnapshotFile != "" {
			if err := m.Load(cfg.SnapshotFile); err != nil {
				return nil, fmt.Errorf("load snapshot: %w", err)
			}
		}
		return m, nil
	}
	pg, err := pgstore.Open(ctx, cfg.DatabaseURL, pgstore.Options{Schema: cfg.DBSchema, MaxConns: cfg.DBMaxConns, EfSearch: cfg.HNSWEfSearch})
	if err != nil {
		return nil, err
	}
	if cfg.DBMigrate {
		applied, err := MigrateUp(ctx, pg)
		if err != nil {
			pg.Close()
			return nil, fmt.Errorf("migrate: %w", err)
		}
		if len(applied) > 0 {
			log.Info("migrations applied", "versions", applied)
		}
	}
	return pg, nil
}

// NewEmbedder builds the configured embedder.
func NewEmbedder(cfg config.Config) embed.Embedder {
	if cfg.EmbeddingsProvider == "openai" {
		return &embed.OpenAI{
			BaseURL: cfg.OpenAIBaseURL, APIKey: cfg.OpenAIAPIKey, Model: cfg.OpenAIEmbedModel, D: cfg.EmbeddingDim,
			Poster: httpx.Poster{Client: &http.Client{Timeout: cfg.HTTPTimeout}, MaxRetries: 3, BaseDelay: 500 * time.Millisecond, MaxDelay: 8 * time.Second},
		}
	}
	return embed.NewHashing(cfg.EmbeddingDim)
}

// NewGenerator builds the configured answer generator. Streaming clients carry
// no client timeout (it would cut long streams); the request context bounds them.
func NewGenerator(cfg config.Config) llm.Generator {
	poster := httpx.Poster{Client: &http.Client{}, MaxRetries: 2, BaseDelay: 500 * time.Millisecond, MaxDelay: 4 * time.Second}
	switch cfg.LLMProvider {
	case "openai":
		return &llm.OpenAI{BaseURL: cfg.OpenAIBaseURL, APIKey: cfg.OpenAIAPIKey, Model: cfg.OpenAIModel, Poster: poster}
	case "anthropic":
		return &llm.Anthropic{BaseURL: cfg.AnthropicBaseURL, APIKey: cfg.AnthropicAPIKey, Model: cfg.AnthropicModel,
			Effort: cfg.AnthropicEffort, Poster: poster}
	default:
		return &llm.Extractive{TokenDelay: cfg.StandinTokenDelay}
	}
}

// NewRewriter builds the configured query rewriter (nil when off).
func NewRewriter(cfg config.Config, gen llm.Generator) (rewrite.Rewriter, error) {
	switch cfg.QueryRewrite {
	case "standin":
		return rewrite.LoadGlossary(cfg.GlossaryFile)
	case "llm":
		if _, standin := gen.(*llm.Extractive); standin {
			return nil, errors.New("QUERY_REWRITE=llm needs LLM_PROVIDER openai or anthropic")
		}
		return &rewrite.LLM{Generator: gen, MaxTokens: 64}, nil
	}
	return nil, nil
}

// OpenRedis connects when REDIS_URL is set; nil otherwise. Redis is optional for
// every request, so its timeouts are short (the library waits for seconds and tries
// again four times); values in the URL win.
func OpenRedis(ctx context.Context, cfg config.Config, log *slog.Logger) (redis.UniversalClient, error) {
	if cfg.RedisURL == "" {
		return nil, nil
	}
	opts, err := redis.ParseURL(cfg.RedisURL)
	if err != nil {
		return nil, fmt.Errorf("REDIS_URL: %w", err)
	}
	opts.ClientName = "ragsvc"
	opts.ContextTimeoutEnabled = true
	opts.DialTimeout = cmp.Or(opts.DialTimeout, time.Second)
	opts.DialerRetries = cmp.Or(opts.DialerRetries, 1)
	opts.ReadTimeout = cmp.Or(opts.ReadTimeout, 500*time.Millisecond)
	opts.WriteTimeout = cmp.Or(opts.WriteTimeout, 500*time.Millisecond)
	opts.MaxRetries = cmp.Or(opts.MaxRetries, 1)
	if cfg.RedisCACert != "" && opts.TLSConfig != nil {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM([]byte(cfg.RedisCACert)) {
			return nil, errors.New("REDIS_CA_CERT: no PEM certificate found")
		}
		opts.TLSConfig.RootCAs = pool
	}
	rc := redis.NewClient(opts)
	pctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if err := rc.Ping(pctx).Err(); err != nil {
		// Not fatal: readiness reports it, and the limiter and the cache fail open.
		log.Warn("redis not reachable at startup", "err", err)
	}
	return rc, nil
}

// New wires the application.
func New(ctx context.Context, cfg config.Config, log *slog.Logger, opts Options) (*App, error) {
	a := &App{Cfg: cfg, Log: log, Metrics: metrics.New()}
	ok := false
	defer func() {
		if !ok {
			a.Close()
		}
	}()

	st, err := OpenStore(ctx, cfg, log)
	if err != nil {
		return nil, err
	}
	a.Store = st
	a.closers = append(a.closers, st.Close)
	switch s := st.(type) {
	case *memstore.Store:
		a.Mem = s
	case *pgstore.Store:
		a.PG = s
	}

	emb := NewEmbedder(cfg)
	if err := st.EnsureEmbedder(ctx, emb.Name(), emb.Dim()); err != nil {
		return nil, err
	}
	gen := NewGenerator(cfg)
	rw, err := NewRewriter(cfg, gen)
	if err != nil {
		return nil, err
	}

	a.Redis, err = OpenRedis(ctx, cfg, log)
	if err != nil {
		return nil, err
	}
	if a.Redis != nil {
		rc := a.Redis
		a.closers = append(a.closers, func() { _ = rc.Close() })
	}

	var c cache.Cache
	if cfg.CacheEnabled && !opts.NoCache {
		if a.Redis != nil {
			c = &cache.Redis{Client: a.Redis, Prefix: cfg.RedisKeyPrefix, MaxEntries: cfg.CacheMaxEntries, TTL: cfg.CacheTTL}
		} else {
			c = cache.NewMemory(cfg.CacheMaxEntries, cfg.CacheTTL)
		}
	}
	rl := ratelimit.Params{Rate: cfg.RateLimitRPS, Burst: cfg.RateLimitBurst}
	if a.Redis != nil {
		a.Limiter = &ratelimit.Redis{Client: a.Redis, Prefix: cfg.RedisKeyPrefix, P: rl}
	} else {
		a.Limiter = ratelimit.NewMemory(rl)
	}

	validator, err := events.NewValidator()
	if err != nil {
		return nil, err
	}
	if cfg.Kafka.Enabled() && (cfg.IngestMode == "kafka" || opts.Producer) {
		suffix := opts.ClientSuffix
		if suffix == "" {
			suffix = "api"
		}
		p, err := events.NewKafkaProducer(cfg.Kafka, suffix)
		if err != nil {
			return nil, err
		}
		a.Producer, a.Kafka = p, p.Client
		a.closers = append(a.closers, p.Close)
		if cfg.Kafka.CreateTopics {
			create := func(ctx context.Context) error {
				tctx, cancel := context.WithTimeout(ctx, topicsTimeout)
				defer cancel()
				return events.EnsureTopics(tctx, p.Client, int16(cfg.Kafka.ReplicationFactor), events.Topics(cfg.Kafka))
			}
			if err := create(ctx); err != nil {
				if opts.Producer {
					return nil, fmt.Errorf("create topics: %w", err) // the worker is nothing without them
				}
				// The API still answers questions; submissions get 503 until this works.
				log.Error("topics not created; trying again in the background", "err", err)
				a.background(ctx, func(ctx context.Context) {
					every(ctx, topicsRetry, func() bool {
						if err := create(ctx); err != nil {
							log.Error("topics not created", "err", err)
							return true
						}
						log.Info("topics created")
						return false
					})
				})
			}
		}
	}

	mode, err := retrieve.ParseMode(cfg.RetrievalMode)
	if err != nil {
		return nil, err
	}
	a.Svc = &rag.Service{
		Store:    st,
		Embedder: emb,
		Retriever: &retrieve.Retriever{Store: st, Embedder: emb, Params: retrieve.Params{
			Candidates: cfg.RetrievalCandidates, RRFK: cfg.RRFK,
			KeywordWeight: cfg.KeywordWeight, VectorWeight: cfg.VectorWeight, MMRLambda: cfg.MMRLambda,
		}},
		Generator: gen,
		Splitter:  chunk.Splitter{MaxTokens: cfg.ChunkMaxTokens, OverlapTokens: cfg.ChunkOverlapTokens},
		Rewriter:  rw,
		Cache:     c,
		Validator: validator,
		Topic:     cfg.Kafka.SubmittedTopic(),
		Metrics:   a.Metrics,
		Log:       log,
		Opts: rag.Options{
			AnswerK: cfg.AnswerK, Mode: mode, MMR: cfg.MMR, MinSupport: cfg.MinSupport, SupportTopN: 3,
			ContextBudget: cfg.ContextTokenBudget, MaxAnswerTokens: cfg.MaxAnswerTokens,
			DropInjected: cfg.InjectionPolicy == "drop", CacheSimilarity: cfg.CacheSimilarity,
			EmbedBatchSize: cfg.EmbedBatchSize, EmbedWorkers: cfg.EmbedWorkers, IngestMode: cfg.IngestMode,
		},
	}
	if a.Producer != nil {
		a.Svc.Publisher = a.Producer
	}
	ok = true
	return a, nil
}

// Limits of creating the topics at startup (variables for the tests).
var (
	topicsTimeout = 30 * time.Second
	topicsRetry   = 30 * time.Second
)

// background runs fn until it returns or the app is closed.
func (a *App) background(ctx context.Context, fn func(context.Context)) {
	// the caller's context may cover only the startup
	ctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	done := make(chan struct{})
	go func() { defer close(done); fn(ctx) }()
	a.closers = append(a.closers, func() { cancel(); <-done })
}

// every calls fn after each interval until it returns false or ctx ends.
func every(ctx context.Context, interval time.Duration, fn func() bool) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if !fn() {
				return
			}
		}
	}
}

// OptionalChecks are the ready checks the API can answer questions without: the
// cache and the rate limiter fail open without Redis, and only submissions in Kafka
// mode need the event bus.
var OptionalChecks = []string{"redis", "kafka"}

// ReadyChecks are the dependency checks for /readyz.
func (a *App) ReadyChecks() map[string]func(context.Context) error {
	checks := map[string]func(context.Context) error{"store": a.Store.Ping}
	if a.Redis != nil {
		checks["redis"] = func(ctx context.Context) error { return a.Redis.Ping(ctx).Err() }
	}
	if a.Kafka != nil {
		checks["kafka"] = func(ctx context.Context) error { return events.Ping(ctx, a.Kafka) }
	}
	return checks
}

// Info describes the wiring for /readyz and logs.
func (a *App) Info() map[string]string {
	info := map[string]string{
		"store":       a.Store.Kind(),
		"embedder":    a.Svc.Embedder.Name(),
		"generator":   a.Svc.Generator.Name(),
		"ingest_mode": a.Cfg.IngestMode,
		"limiter":     a.Limiter.Kind(),
		"retrieval":   string(a.Svc.Opts.Mode),
	}
	if a.Svc.Cache != nil {
		info["cache"] = a.Svc.Cache.Kind()
	} else {
		info["cache"] = "off"
	}
	if a.Svc.Rewriter != nil {
		info["rewriter"] = a.Svc.Rewriter.Name()
	}
	return info
}

// RedactURL hides the password of a connection URL for logs.
func RedactURL(u string) string {
	at := strings.LastIndex(u, "@")
	scheme := strings.Index(u, "://")
	if at < 0 || scheme < 0 || at < scheme {
		return u
	}
	creds := u[scheme+3 : at]
	if user, _, ok := strings.Cut(creds, ":"); ok {
		return u[:scheme+3] + user + ":***" + u[at:]
	}
	return u
}

// Documents that are still queued after requeueAge get a new event; the worker
// looks for them every requeueEvery. The age is well above a normal wait.
const (
	requeueAge   = 15 * time.Minute
	requeueEvery = time.Minute
)

// requeue publishes the events of long queued documents again, unless the worker is
// behind by more than requeueAge (an outage, a backlog): then the events of old
// queued documents still wait in the topic, and adding them all once more every
// requeueAge would only make the backlog longer.
func (a *App) requeue(ctx context.Context, caughtUp time.Time) {
	if time.Since(caughtUp) > requeueAge {
		return
	}
	if _, err := a.Svc.RepublishQueued(ctx, requeueAge); err != nil && ctx.Err() == nil {
		a.Log.Warn("could not republish queued documents", "err", err)
	}
}

// RunWorker consumes document.submitted with the configured consumer group and
// indexes every document until ctx ends. heartbeat (may be nil) is called by the
// poll loop and while a document is being indexed.
func (a *App) RunWorker(ctx context.Context, heartbeat func()) error {
	k := a.Cfg.Kafka
	if a.Producer == nil {
		return errors.New("worker needs a Kafka producer")
	}
	cons, err := events.NewKafkaConsumer(k, k.ConsumerGroup, k.SubmittedTopic())
	if err != nil {
		return err
	}
	defer cons.Close()
	w := &events.Worker{
		Consumer: cons, Producer: a.Producer, Indexer: a.Svc, Validator: a.Svc.Validator, Log: a.Log,
		Group: k.ConsumerGroup, IndexedTopic: k.IndexedTopic(), DLTTopic: k.DLTTopic(),
		MaxAttempts: k.MaxAttempts, Backoff: k.RetryBackoff, MaxBackoff: k.RetryBackoffMax,
		Count:     func(o string) { a.Metrics.WorkerRecords.WithLabelValues(o).Inc() },
		Heartbeat: heartbeat,
	}
	ctx, cancel := context.WithCancel(ctx)
	swept := make(chan struct{})
	go func() {
		defer close(swept)
		every(ctx, requeueEvery, func() bool {
			a.requeue(ctx, w.CaughtUp())
			return true
		})
	}()
	defer func() { cancel(); <-swept }()
	a.Log.Info("worker started", "group", k.ConsumerGroup, "topic", k.SubmittedTopic(), "brokers", strings.Join(k.Brokers, ","))
	return w.Run(ctx)
}

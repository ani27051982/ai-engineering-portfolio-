// Serve and pipeline subcommands: the HTTP API with an optional demo stream and
// the Kafka consumer.
//
// Author: Animesh Kumar Dubey

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/api"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/app"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/config"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/stats"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/store/memstore"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/stream"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/synth"
)

func apiServer(a *app.App, local *stats.Collector) *api.Server {
	cfg := a.Cfg
	return &api.Server{Query: a.Query, Store: a.Store, Limiter: a.Limiter, Metrics: a.Metrics, Log: a.Log,
		APIKeys: cfg.APIKeys, Operator: cfg.OperatorTenants, CORS: cfg.CORSOrigins,
		Redis: a.Redis, RedisPrefix: cfg.RedisKeyPrefix, Local: local,
		Info: api.Info{Version: version, StoreKind: a.Store.Kind(), CacheKind: a.Cache.Kind(), Embedder: a.Embedder.Name(),
			EnrichModel: a.EnrichModel, AnswerModel: a.AnswerModel,
			EmbedderStandIn: cfg.EmbeddingsProvider != "openai", EnrichStandIn: cfg.EnrichProvider == "standin",
			AnswerStandIn: cfg.LLMProvider == "standin"}}
}

func cmdServe(ctx context.Context, args []string, _, stderr io.Writer) error {
	fs := newFlags("serve", stderr)
	demo := fs.Bool("demo", false, "stream the synthetic change events through an in-process pipeline (no Kafka needed)")
	tickets := fs.Int("demo-tickets", 400, "tickets in the demo stream")
	rate := fs.Float64("demo-rate", 25, "demo events per second (0 = all at once)")
	seed := fs.Uint64("demo-seed", 7, "seed of the demo stream")
	if err := parse(fs, args); err != nil {
		return err
	}
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	if len(cfg.APIKeys) == 0 {
		return errors.New("EMB_API_KEYS is empty: set key=tenant pairs, for example dev-key-0001=demo")
	}
	log := newLogger(cfg, stderr)
	a, err := app.Build(ctx, cfg, log, app.Options{})
	if err != nil {
		return err
	}
	defer a.Close()

	var local *stats.Collector
	demoErr := make(chan error, 1)
	if *demo {
		local = stats.NewCollector("demo")
		opt := synth.DefaultOptions()
		opt.Seed, opt.Tickets = *seed, *tickets
		ds := synth.Generate(opt)
		go func() {
			var err error
			if *rate > 0 {
				_, err = a.BenchSteadyWith(ctx, ds.Events, *rate, local)
			} else {
				_, err = a.ReplayInMemory(ctx, ds.Events, true, local)
			}
			if err != nil && ctx.Err() == nil {
				demoErr <- err
				return
			}
			log.Info("demo stream finished", "events", len(ds.Events))
		}()
		log.Info("demo stream started", "events", len(ds.Events), "rate", *rate)
	}
	srv := apiServer(a, local)
	return serveHTTP(ctx, log, cfg.HTTPAddr, srv.Handler(), cfg.ShutdownTimeout, demoErr)
}

func serveHTTP(ctx context.Context, log *slog.Logger, addr string, h http.Handler, grace time.Duration, fatal <-chan error) error {
	srv := &http.Server{Addr: addr, Handler: h, ReadHeaderTimeout: 10 * time.Second, ReadTimeout: 30 * time.Second,
		WriteTimeout: 120 * time.Second, IdleTimeout: 120 * time.Second}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	log.Info("listening", "addr", ln.Addr().String())
	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(ln) }()
	select {
	case <-ctx.Done():
	case err := <-errc:
		return err
	case err := <-fatal:
		_ = srv.Close()
		return err
	}
	log.Info("shutting down")
	sctx, cancel := context.WithTimeout(context.Background(), grace)
	defer cancel()
	return srv.Shutdown(sctx)
}

func cmdPipeline(ctx context.Context, args []string, _, stderr io.Writer) error {
	fs := newFlags("pipeline", stderr)
	if err := parse(fs, args); err != nil {
		return err
	}
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	if !cfg.Kafka.Enabled() {
		return errors.New("KAFKA_BOOTSTRAP_SERVERS is empty (for a run without Kafka use replay or serve --demo)")
	}
	log := newLogger(cfg, stderr)
	a, err := app.Build(ctx, cfg, log, app.Options{})
	if err != nil {
		return err
	}
	defer a.Close()
	if _, ok := a.Store.(*memstore.Store); ok {
		log.Warn("DATABASE_URL is empty: the index lives in this process only")
	}
	k := cfg.Kafka
	if k.CreateTopics {
		if err := ensureTopics(ctx, k); err != nil {
			return err
		}
	}
	host, _ := os.Hostname()
	src, err := stream.NewKafkaSource(k, k.ConsumerGroup, []string{k.EventsTopic()})
	if err != nil {
		return err
	}
	defer src.Close()
	prod, err := stream.NewKafkaProducer(k, "pipeline")
	if err != nil {
		return err
	}
	defer prod.Close()

	col := stats.NewCollector(host + "-" + fmt.Sprint(os.Getpid()))
	p := a.NewPipeline(a.PipelineConfig(k.ConsumerGroup), src, prod, col)
	if a.Redis != nil {
		pub := &stats.Publisher{Client: a.Redis, Prefix: cfg.RedisKeyPrefix, Collector: col, Interval: cfg.Pipeline.StatsInterval,
			TTL: 30 * time.Second, Log: log}
		go pub.Run(ctx)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		if !p.Healthy(time.Minute) {
			http.Error(w, "poll loop stalled", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		rctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := a.Store.Ping(rctx); err != nil {
			http.Error(w, "store: "+err.Error(), http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.Handle("GET /metrics", promhttp.HandlerFor(a.Metrics.Registry, promhttp.HandlerOpts{}))
	ops := &http.Server{Addr: cfg.PipelineAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := ops.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("ops server", "err", err)
		}
	}()
	defer ops.Close()
	log.Info("pipeline started", "topic", k.EventsTopic(), "group", k.ConsumerGroup, "embedder", a.Embedder.Name(),
		"enrichment", a.EnrichModel, "store", a.Store.Kind())
	return p.Run(ctx)
}

func ensureTopics(ctx context.Context, k config.Kafka) error {
	opts, err := stream.ClientOpts(k, "admin")
	if err != nil {
		return err
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return err
	}
	defer cl.Close()
	return stream.EnsureTopics(ctx, cl, int16(k.ReplicationFactor), stream.Topics(k))
}

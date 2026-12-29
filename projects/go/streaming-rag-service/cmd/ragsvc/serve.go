// The serve, worker and healthcheck commands: HTTP API startup, Kafka indexing
// worker and health probe.
//
// Author: Animesh Kumar Dubey

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"golang.org/x/sync/errgroup"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/api"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/app"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/config"
)

func loadConfig() (config.Config, error) {
	cfg, err := config.FromEnv()
	if err != nil {
		return cfg, fmt.Errorf("configuration:\n%w", err)
	}
	return cfg, nil
}

func cmdServe(ctx context.Context, args []string, _, stderr io.Writer) error {
	fs := newFlags("serve", stderr)
	withWorker := fs.Bool("with-worker", false, "also run the Kafka indexing worker in this process")
	seed := fs.String("seed", "", "ingest this corpus directory at startup")
	seedTenant := fs.String("seed-tenant", "demo", "tenant for --seed")
	if err := parse(fs, args); err != nil {
		return err
	}
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	if len(cfg.APIKeys) == 0 {
		return errors.New("RAG_API_KEYS is empty: set at least one key=tenant pair")
	}
	if *withWorker && !cfg.Kafka.Enabled() {
		return errors.New("--with-worker needs KAFKA_BOOTSTRAP_SERVERS")
	}
	if cfg.IngestMode == "kafka" && cfg.DatabaseURL == "" && !*withWorker {
		return errors.New("INGEST_MODE=kafka with the in-memory store needs --with-worker (a separate worker process cannot see this store)")
	}
	log := app.NewLogger(cfg, os.Stderr)
	a, err := app.New(ctx, cfg, log, app.Options{Producer: *withWorker, ClientSuffix: "api"})
	if err != nil {
		return err
	}
	defer a.Close()

	if *seed != "" {
		st, err := ingestDir(ctx, a, *seedTenant, *seed)
		if err != nil {
			return fmt.Errorf("seed: %w", err)
		}
		log.Info("seeded corpus", "tenant", *seedTenant, "documents", st.Documents, "created", st.Created,
			"unchanged", st.Unchanged, "queued", st.Queued)
	}

	srv := &api.Server{
		Svc: a.Svc, Limiter: a.Limiter, Metrics: a.Metrics, Log: log, APIKeys: cfg.APIKeys,
		Ready: a.ReadyChecks(), Optional: app.OptionalChecks, AskTimeout: cfg.HTTPTimeout, Info: a.Info(),
	}
	hs := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		IdleTimeout:       120 * time.Second,
		// No WriteTimeout: answers stream for as long as AskTimeout allows.
		BaseContext: func(net.Listener) context.Context { return context.WithoutCancel(ctx) },
	}
	ln, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		return err
	}
	info := a.Info()
	log.Info("listening", "addr", ln.Addr().String(), "store", info["store"], "embedder", info["embedder"],
		"generator", info["generator"], "cache", info["cache"], "ingest_mode", info["ingest_mode"], "version", version)

	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		if err := hs.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	})
	if *withWorker {
		g.Go(func() error {
			var beat atomic.Int64
			return runWorker(gctx, a, &beat)
		})
	}
	g.Go(func() error {
		<-gctx.Done()
		log.Info("shutting down", "timeout", cfg.ShutdownTimeout.String())
		sctx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		err := hs.Shutdown(sctx) // stops accepting, waits for in-flight answers
		if a.Mem != nil && cfg.SnapshotFile != "" {
			if serr := a.Mem.Save(cfg.SnapshotFile); serr != nil {
				log.Error("snapshot save failed", "err", serr)
			} else {
				log.Info("snapshot saved", "file", cfg.SnapshotFile)
			}
		}
		return err
	})
	err = g.Wait()
	if ctx.Err() != nil && (err == nil || errors.Is(err, context.Canceled)) {
		return nil
	}
	return err
}

// runWorker consumes document.submitted until ctx ends. beat receives the unix
// time of every heartbeat, for liveness.
func runWorker(ctx context.Context, a *app.App, beat *atomic.Int64) error {
	return a.RunWorker(ctx, func() { beat.Store(time.Now().Unix()) })
}

func cmdWorker(ctx context.Context, args []string, _, stderr io.Writer) error {
	fs := newFlags("worker", stderr)
	addr := fs.String("addr", envOr("RAG_WORKER_ADDR", ":9090"), "address for /healthz and /metrics")
	maxStale := fs.Duration("max-heartbeat-age", 60*time.Second, "report unhealthy when the worker is stuck this long")
	if err := parse(fs, args); err != nil {
		return err
	}
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	if !cfg.Kafka.Enabled() {
		return errors.New("KAFKA_BOOTSTRAP_SERVERS is not set")
	}
	if cfg.DatabaseURL == "" {
		return errors.New("DATABASE_URL is not set: the worker writes to the shared store, which the in-memory store cannot be")
	}
	log := app.NewLogger(cfg, os.Stderr)
	a, err := app.New(ctx, cfg, log, app.Options{Producer: true, NoCache: true, ClientSuffix: "worker"})
	if err != nil {
		return err
	}
	defer a.Close()

	var beat atomic.Int64
	beat.Store(time.Now().Unix())
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		age := time.Since(time.Unix(beat.Load(), 0))
		if age > *maxStale {
			http.Error(w, fmt.Sprintf("worker stalled for %s", age.Round(time.Second)), http.StatusServiceUnavailable)
			return
		}
		fmt.Fprintln(w, "ok")
	})
	mux.Handle("GET /metrics", promhttp.HandlerFor(a.Metrics.Registry, promhttp.HandlerOpts{}))
	hs := &http.Server{Addr: *addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}

	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		if err := hs.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	})
	g.Go(func() error {
		defer func() {
			sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = hs.Shutdown(sctx)
		}()
		return runWorker(gctx, a, &beat)
	})
	err = g.Wait()
	if ctx.Err() != nil && (err == nil || errors.Is(err, context.Canceled)) {
		log.Info("worker stopped")
		return nil
	}
	return err
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// cmdHealthcheck exits non-zero unless the URL answers 200 within 3 seconds.
// The runtime image has no shell or curl, so the binary probes itself.
func cmdHealthcheck(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := newFlags("healthcheck", stderr)
	def := "http://127.0.0.1:8080/healthz"
	if addr := os.Getenv("RAG_HTTP_ADDR"); strings.HasPrefix(addr, ":") {
		def = "http://127.0.0.1" + addr + "/healthz"
	}
	url := fs.String("url", def, "URL to probe")
	if err := parse(fs, args); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, *url, nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s: %s", *url, resp.Status)
	}
	_, err = fmt.Fprintln(stdout, "ok")
	return err
}

// CLI subcommands for generating, replaying, searching, migrating,
// benchmarking, evaluating and health checks.
//
// Author: Animesh Kumar Dubey

package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/app"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/config"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/domain"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/embed"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/eval"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/query"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/stats"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/store/memstore"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/store/pgstore"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/stream"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/synth"
)

func printJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	enc.SetEscapeHTML(false)
	return enc.Encode(v)
}

func writeJSONFile(path string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(b, '\n'), 0o644)
}

// readEvents reads a JSON-lines stream file written by generate.
func readEvents(path string) ([]synth.Event, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []synth.Event
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<24)
	for line := 1; sc.Scan(); line++ {
		if strings.TrimSpace(sc.Text()) == "" {
			continue
		}
		var e synth.Event
		if err := json.Unmarshal(sc.Bytes(), &e); err != nil {
			return nil, fmt.Errorf("%s line %d: %w", path, line, err)
		}
		out = append(out, e)
	}
	return out, sc.Err()
}

func writeEvents(path string, evs []synth.Event) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	w := bufio.NewWriter(f)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	for _, e := range evs {
		if err := enc.Encode(e); err != nil {
			f.Close()
			return err
		}
	}
	if err := w.Flush(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

// produceKafka sends events to the events topic, in batches or at rate per second.
func produceKafka(ctx context.Context, k config.Kafka, evs []synth.Event, rate float64, restamp bool) error {
	if !k.Enabled() {
		return errors.New("KAFKA_BOOTSTRAP_SERVERS is empty")
	}
	prod, err := stream.NewKafkaProducer(k, "generate")
	if err != nil {
		return err
	}
	defer prod.Close()
	topic := k.EventsTopic()
	start := time.Now()
	batch := 500
	if rate > 0 {
		batch = 1
	}
	for lo := 0; lo < len(evs); lo += batch {
		if rate > 0 {
			if d := time.Until(start.Add(time.Duration(float64(lo) / rate * float64(time.Second)))); d > 0 {
				select {
				case <-time.After(d):
				case <-ctx.Done():
					return ctx.Err()
				}
			}
		}
		var recs []stream.Record
		for _, e := range evs[lo:min(lo+batch, len(evs))] {
			v := []byte(e.Value)
			if restamp || rate > 0 {
				v = synth.Restamp(v, time.Now())
			}
			recs = append(recs, stream.Record{Topic: topic, Key: []byte(e.Key), Value: v, Headers: e.Headers})
		}
		if err := prod.Produce(ctx, recs...); err != nil {
			return err
		}
	}
	return nil
}

func genFlags(name string, stderr io.Writer, tickets int) (*flagSet, *synth.Options) {
	fs := newFlags(name, stderr)
	opt := synth.DefaultOptions()
	opt.Tickets = tickets
	fs.Uint64Var(&opt.Seed, "seed", opt.Seed, "random seed (the stream is deterministic for a seed)")
	fs.IntVar(&opt.Tickets, "tickets", opt.Tickets, "number of tickets")
	return &flagSet{fs}, &opt
}

func cmdGenerate(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	f, opt := genFlags("generate", stderr, 400)
	out := f.String("out", "", "write the stream as JSON lines to this file")
	labels := f.String("labels", "", "write the labels (issue of every entity) to this JSON file")
	toKafka := f.Bool("kafka", false, "produce the stream to the events topic")
	rate := f.Float64("rate", 0, "with --kafka: events per second, each stamped when produced (0 = as fast as possible)")
	if err := parse(f.FlagSet, args); err != nil {
		return err
	}
	if *out == "" && !*toKafka {
		return fmt.Errorf("%w: give --out FILE and/or --kafka", errUsage)
	}
	ds := synth.Generate(*opt)
	if *out != "" {
		if err := writeEvents(*out, ds.Events); err != nil {
			return err
		}
	}
	if *labels != "" {
		if err := writeJSONFile(*labels, ds.Labels); err != nil {
			return err
		}
	}
	if *toKafka {
		cfg, err := loadConfig()
		if err != nil {
			return err
		}
		if err := produceKafka(ctx, cfg.Kafka, ds.Events, *rate, true); err != nil {
			return err
		}
	}
	return printJSON(stdout, ds.Stats)
}

func cmdReplay(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := newFlags("replay", stderr)
	in := fs.String("in", "", "stream file written by generate (JSON lines)")
	toKafka := fs.Bool("kafka", false, "produce the file to the events topic instead of replaying it in memory")
	rate := fs.Float64("rate", 0, "with --kafka: events per second")
	if err := parse(fs, args); err != nil {
		return err
	}
	if *in == "" {
		return fmt.Errorf("%w: --in is required", errUsage)
	}
	evs, err := readEvents(*in)
	if err != nil {
		return err
	}
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	if *toKafka {
		if err := produceKafka(ctx, cfg.Kafka, evs, *rate, true); err != nil {
			return err
		}
		return printJSON(stdout, map[string]any{"produced": len(evs), "topic": cfg.Kafka.EventsTopic()})
	}
	a, err := app.Build(ctx, cfg, newLogger(cfg, stderr), app.Options{})
	if err != nil {
		return err
	}
	defer a.Close()
	res, err := a.ReplayInMemory(ctx, evs, true, nil)
	if err != nil {
		return err
	}
	if m, ok := a.Store.(*memstore.Store); ok && cfg.SnapshotFile != "" {
		if err := m.Save(cfg.SnapshotFile); err != nil {
			return err
		}
	}
	agg := stats.Merge([]stats.Snapshot{res.Stats}, time.Now())
	return printJSON(stdout, map[string]any{
		"events": res.Events, "finished": res.Finished, "elapsed_s": res.Elapsed.Seconds(), "store": a.Store.Kind(),
		"snapshot": cfg.SnapshotFile, "counters": agg.Counters, "lag": agg.Lag,
		"dead_letter_records":   len(res.Log.Records(cfg.Kafka.DLTTopic())),
		"index_updated_records": len(res.Log.Records(cfg.Kafka.UpdatedTopic())),
	})
}

func cmdSearch(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := newFlags("search", stderr)
	tenant := fs.String("tenant", "demo", "tenant id")
	q := fs.String("query", "", "search text")
	k := fs.Int("k", 5, "results")
	kind := fs.String("kind", "", "ticket or article (default both)")
	category := fs.String("category", "", "filter by category")
	if err := parse(fs, args); err != nil {
		return err
	}
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	a, err := app.Build(ctx, cfg, newLogger(cfg, stderr), app.Options{NoRedis: true})
	if err != nil {
		return err
	}
	defer a.Close()
	f := domain.Filter{Category: *category}
	if *kind != "" {
		f.Kinds = []string{*kind}
	}
	res, err := a.Query.Search(ctx, *tenant, query.SearchRequest{Query: *q, Filter: f, K: *k})
	if err != nil {
		return err
	}
	return printJSON(stdout, res)
}

func cmdMigrate(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := newFlags("migrate", stderr)
	if err := parse(fs, args); err != nil {
		return err
	}
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	if cfg.DatabaseURL == "" {
		return errors.New("DATABASE_URL is empty")
	}
	st, err := pgstore.Open(ctx, pgstore.Options{URL: cfg.DatabaseURL, Schema: cfg.DBSchema, MaxConns: 2})
	if err != nil {
		return err
	}
	defer st.Close()
	applied, err := st.Migrate(ctx)
	if err != nil {
		return err
	}
	return printJSON(stdout, map[string]any{"applied": applied})
}

func cmdTopics(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := newFlags("topics", stderr)
	if err := parse(fs, args); err != nil {
		return err
	}
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	if !cfg.Kafka.Enabled() {
		return errors.New("KAFKA_BOOTSTRAP_SERVERS is empty")
	}
	if err := ensureTopics(ctx, cfg.Kafka); err != nil {
		return err
	}
	return printJSON(stdout, stream.Topics(cfg.Kafka))
}

// memApp builds an app on a fresh in-memory store, ignoring DATABASE_URL and REDIS_URL.
func memApp(ctx context.Context, cfg config.Config, stderr io.Writer) (*app.App, error) {
	cfg.DatabaseURL = ""
	return app.Build(ctx, cfg, newLogger(cfg, stderr), app.Options{Store: memstore.New(), NoRedis: true})
}

// chaosEmbedder fails a share of embedding calls, to show the retries.
type chaosEmbedder struct {
	embed.Embedder
	every int64
	n     atomic.Int64
}

func (c *chaosEmbedder) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	if n := c.n.Add(1); c.every > 0 && n%c.every == 0 {
		return nil, errors.New("chaos: injected provider error")
	}
	return c.Embedder.Embed(ctx, texts)
}

// BenchReport is the output of bench.
type BenchReport struct {
	Seed      uint64            `json:"seed"`
	Tickets   int               `json:"tickets"`
	Stream    synth.Stats       `json:"stream"`
	Embedder  string            `json:"embedder"`
	Enricher  string            `json:"enrichment"`
	Lanes     int               `json:"lanes"`
	Partition int               `json:"partitions"`
	CPUs      int               `json:"cpus"`
	ChaosEach int               `json:"chaos_fail_every_nth_embed_call,omitempty"`
	EmbedTPM  int               `json:"embed_tokens_per_minute"`
	Phases    []app.PhaseReport `json:"phases"`
	Note      string            `json:"note"`
}

func cmdBench(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	f, opt := genFlags("bench", stderr, 2000)
	rate := f.Float64("rate", 200, "events per second of the steady phase (0 skips it)")
	steadyEvents := f.Int("steady-events", 2000, "events in the steady phase")
	chaos := f.Int("chaos-every", 0, "fail every n-th embedding call (0 = off)")
	tpm := f.Int("embed-tpm", 0, "override EMBED_TOKENS_PER_MINUTE, the provider token budget (0 = as configured)")
	out := f.String("json", "", "also write the report to this file")
	if err := parse(f.FlagSet, args); err != nil {
		return err
	}
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	if *tpm > 0 {
		cfg.Pipeline.EmbedTokensPerMin = *tpm
	}
	ds := synth.Generate(*opt)
	rep := BenchReport{EmbedTPM: cfg.Pipeline.EmbedTokensPerMin, Seed: opt.Seed, Tickets: opt.Tickets, Stream: ds.Stats, Lanes: cfg.Pipeline.Lanes,
		Partition: cfg.Kafka.Partitions, CPUs: numCPU(), ChaosEach: *chaos,
		Note: "in-memory log and store, measured on this machine; Kafka and Postgres round trips are not included"}

	a, err := memApp(ctx, cfg, stderr)
	if err != nil {
		return err
	}
	if *chaos > 0 {
		a.Embedder = &chaosEmbedder{Embedder: a.Embedder, every: int64(*chaos)}
	}
	rep.Embedder, rep.Enricher = a.Embedder.Name(), a.EnrichModel
	ph, err := a.BenchBacklog(ctx, ds.Events)
	a.Close()
	if err != nil {
		return err
	}
	rep.Phases = append(rep.Phases, ph)

	if *rate > 0 {
		b, err := memApp(ctx, cfg, stderr)
		if err != nil {
			return err
		}
		if *chaos > 0 {
			b.Embedder = &chaosEmbedder{Embedder: b.Embedder, every: int64(*chaos)}
		}
		evs := ds.Events[:min(*steadyEvents, len(ds.Events))]
		ph, err := b.BenchSteady(ctx, evs, *rate)
		b.Close()
		if err != nil {
			return err
		}
		rep.Phases = append(rep.Phases, ph)
	}
	if *out != "" {
		if err := writeJSONFile(*out, rep); err != nil {
			return err
		}
	}
	return printJSON(stdout, rep)
}

func cmdEval(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	f, opt := genFlags("eval", stderr, 400)
	tenant := f.String("tenant", "demo", "tenant to evaluate")
	useStore := f.Bool("use-store", false, "evaluate the configured store as it is (it must hold the same seed's stream)")
	out := f.String("json", "", "also write the report to this file")
	minSimilar := f.Float64("min-similar-hit5", 0, "fail when similar-ticket hit@5 is below this")
	minPrecision := f.Float64("min-similar-p5", 0, "fail when similar-ticket precision@5 is below this")
	minArticle := f.Float64("min-article-hit1", 0, "fail when article-suggestion hit@1 is below this")
	if err := parse(f.FlagSet, args); err != nil {
		return err
	}
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	ds := synth.Generate(*opt)
	var a *app.App
	if *useStore {
		a, err = app.Build(ctx, cfg, newLogger(cfg, stderr), app.Options{NoRedis: true})
	} else {
		a, err = memApp(ctx, cfg, stderr)
	}
	if err != nil {
		return err
	}
	defer a.Close()
	if !*useStore {
		if _, err := a.ReplayInMemory(ctx, ds.Events, false, nil); err != nil {
			return err
		}
	}
	rep, err := eval.Run(ctx, a.Query, ds.Labels, *tenant)
	if err != nil {
		return err
	}
	if *out != "" {
		if err := writeJSONFile(*out, rep); err != nil {
			return err
		}
	}
	if err := printJSON(stdout, rep); err != nil {
		return err
	}
	var fails []string
	if got := rep.SimilarTickets.System.Hit5; got < *minSimilar {
		fails = append(fails, fmt.Sprintf("similar-ticket hit@5 %.4f < %.4f", got, *minSimilar))
	}
	if got := rep.SimilarTickets.System.Precision5; got < *minPrecision {
		fails = append(fails, fmt.Sprintf("similar-ticket precision@5 %.4f < %.4f", got, *minPrecision))
	}
	if got := rep.ArticleSuggestions.System.Hit1; got < *minArticle {
		fails = append(fails, fmt.Sprintf("article-suggestion hit@1 %.4f < %.4f", got, *minArticle))
	}
	if len(fails) > 0 {
		return errors.New("quality gate failed: " + strings.Join(fails, "; "))
	}
	return nil
}

func cmdHealthcheck(ctx context.Context, args []string, _, stderr io.Writer) error {
	fs := newFlags("healthcheck", stderr)
	url := fs.String("url", "http://127.0.0.1:8080/healthz", "URL to probe")
	if err := parse(fs, args); err != nil {
		return err
	}
	cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(cctx, http.MethodGet, *url, nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s: %s", *url, resp.Status)
	}
	return nil
}

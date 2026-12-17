// The migrate, topics, ingest, ask and eval commands of the ragsvc command-line
// tool.
//
// Author: Animesh Kumar Dubey

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/app"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/corpus"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/domain"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/eval"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/events"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/rag"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/store/pgstore"
)

func cmdMigrate(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if err := parse(newFlags("migrate", stderr), args); err != nil {
		return err
	}
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	if cfg.DatabaseURL == "" {
		return errors.New("DATABASE_URL is not set")
	}
	pg, err := pgstore.Open(ctx, cfg.DatabaseURL, pgstore.Options{Schema: cfg.DBSchema, MaxConns: 2})
	if err != nil {
		return err
	}
	defer pg.Close()
	applied, err := app.MigrateUp(ctx, pg)
	if err != nil {
		return err
	}
	if len(applied) == 0 {
		_, err = fmt.Fprintln(stdout, "migrations: up to date")
		return err
	}
	_, err = fmt.Fprintf(stdout, "migrations applied: %v\n", applied)
	return err
}

func cmdTopics(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if err := parse(newFlags("topics", stderr), args); err != nil {
		return err
	}
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	if !cfg.Kafka.Enabled() {
		return errors.New("KAFKA_BOOTSTRAP_SERVERS is not set")
	}
	opts, err := events.ClientOpts(cfg.Kafka, "admin")
	if err != nil {
		return err
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return err
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	specs := events.Topics(cfg.Kafka)
	if err := events.EnsureTopics(ctx, cl, int16(cfg.Kafka.ReplicationFactor), specs); err != nil {
		return err
	}
	for _, s := range specs {
		fmt.Fprintf(stdout, "topic %s: %d partitions, retention %s\n", s.Name, s.Partitions, s.Retention)
	}
	return nil
}

// ingestStats summarises an ingest run.
type ingestStats struct {
	Documents, Created, Updated, Unchanged, Queued, Chunks int
	Elapsed                                                time.Duration
}

// ingestDir submits every document of a corpus directory to a tenant.
func ingestDir(ctx context.Context, a *app.App, tenant, dir string) (ingestStats, error) {
	start := time.Now()
	docs, err := corpus.Load(os.DirFS(dir), ".")
	if err != nil {
		return ingestStats{}, err
	}
	st := ingestStats{Documents: len(docs)}
	for _, d := range docs {
		res, err := a.Svc.Submit(ctx, tenant, rag.DocumentInput{
			ID: d.ID, Title: d.Title, Text: d.Text, Source: d.Source, Metadata: d.Metadata,
		}, "")
		if err != nil {
			return st, fmt.Errorf("%s: %w", d.ID, err)
		}
		switch {
		case res.Queued:
			st.Queued++
		case res.Outcome == "unchanged":
			st.Unchanged++
		case res.Outcome == "updated":
			st.Updated++
		default:
			st.Created++
		}
		st.Chunks += res.Document.ChunkCount
	}
	st.Elapsed = time.Since(start)
	return st, nil
}

func cmdIngest(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := newFlags("ingest", stderr)
	dir := fs.String("corpus", "data/corpus", "directory of markdown documents with front matter")
	tenant := fs.String("tenant", "demo", "tenant to ingest into")
	if err := parse(fs, args); err != nil {
		return err
	}
	if !domain.ValidTenantID(*tenant) {
		return fmt.Errorf("%w: invalid tenant %q", errUsage, *tenant)
	}
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	a, err := app.New(ctx, cfg, app.NewLogger(cfg, os.Stderr), app.Options{ClientSuffix: "ingest"})
	if err != nil {
		return err
	}
	defer a.Close()
	st, err := ingestDir(ctx, a, *tenant, *dir)
	if err != nil {
		return err
	}
	if a.Mem != nil && cfg.SnapshotFile != "" {
		if err := a.Mem.Save(cfg.SnapshotFile); err != nil {
			return err
		}
	}
	stats, err := a.Store.Stats(ctx, *tenant)
	if err != nil {
		return err
	}
	fmt.Fprintf(stdout, "ingested %d documents into tenant %q in %s: %d created, %d updated, %d unchanged, %d queued for the worker\n",
		st.Documents, *tenant, st.Elapsed.Round(time.Millisecond), st.Created, st.Updated, st.Unchanged, st.Queued)
	fmt.Fprintf(stdout, "store %s: %d documents, %d chunks, revision %d\n", a.Store.Kind(), stats.Documents, stats.Chunks, stats.Revision)
	if a.Mem != nil && cfg.SnapshotFile == "" {
		fmt.Fprintln(stdout, "note: in-memory store without RAG_SNAPSHOT_FILE; nothing was kept after this run")
	}
	return nil
}

func cmdAsk(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := newFlags("ask", stderr)
	tenant := fs.String("tenant", "demo", "tenant to ask")
	dir := fs.String("corpus", "", "ingest this corpus first (useful with the in-memory store)")
	mode := fs.String("mode", "", "retrieval mode: hybrid, keyword or vector (default RETRIEVAL_MODE)")
	k := fs.Int("k", 0, "sources to retrieve (default ANSWER_K)")
	mmr := fs.Bool("mmr", false, "diversify sources with MMR")
	stream := fs.Bool("stream", true, "print the answer as it streams")
	asJSON := fs.Bool("json", false, "print the full response as JSON")
	if err := parse(fs, args); err != nil {
		return err
	}
	question := strings.TrimSpace(strings.Join(fs.Args(), " "))
	if question == "" {
		return fmt.Errorf("%w: give the question as arguments, e.g. ragsvc ask \"How long is the on-call rotation?\"", errUsage)
	}
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	a, err := app.New(ctx, cfg, app.NewLogger(cfg, os.Stderr), app.Options{ClientSuffix: "ask"})
	if err != nil {
		return err
	}
	defer a.Close()
	if *dir != "" {
		if _, err := ingestDir(ctx, a, *tenant, *dir); err != nil {
			return err
		}
	}
	if st, err := a.Store.Stats(ctx, *tenant); err != nil {
		return err
	} else if st.Chunks == 0 {
		return fmt.Errorf("tenant %q has no indexed documents: run ragsvc ingest, or pass --corpus", *tenant)
	}
	req := rag.AskRequest{Question: question, Mode: *mode, K: *k}
	if *mmr {
		req.MMR = mmr
	}
	var emit func(rag.Event) error
	if *stream && !*asJSON {
		emit = func(ev rag.Event) error {
			if t, ok := ev.Data.(rag.TokenEvent); ok {
				_, err := io.WriteString(stdout, t.Text)
				return err
			}
			return nil
		}
	}
	res, err := a.Svc.Ask(ctx, *tenant, req, emit)
	if err != nil {
		return err
	}
	if *asJSON {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(res)
	}
	if emit == nil {
		fmt.Fprint(stdout, res.Answer)
	}
	fmt.Fprintln(stdout)
	if len(res.Citations) > 0 {
		fmt.Fprintln(stdout, "\nSources:")
		for _, c := range res.Citations {
			fmt.Fprintf(stdout, "  [%d] %s > %s (%s)\n", c.N, c.Title, c.Heading, c.ChunkID)
		}
	}
	fmt.Fprintf(stdout, "\n(%s, %s retrieval, support %.2f, %d dropped sentences, cached %t, %d ms)\n",
		res.Generator, res.Mode, res.Support, len(res.Dropped), res.Cached, res.Timings["total"]/1000)
	return nil
}

func cmdEval(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := newFlags("eval", stderr)
	dataset := fs.String("dataset", "data/eval/questions.json", "labelled question set")
	dir := fs.String("corpus", "data/corpus", "corpus to ingest before scoring")
	tenant := fs.String("tenant", "eval", "tenant to ingest into and score")
	out := fs.String("out", "", "write the JSON report here")
	answers := fs.Bool("answers", true, "also score end-to-end answers (citations, refusals)")
	answerMode := fs.String("answer-mode", "hybrid", "retrieval mode for the answer run")
	k := fs.Int("k", 10, "retrieval depth scored")
	if err := parse(fs, args); err != nil {
		return err
	}
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	ds, err := eval.LoadDataset(*dataset)
	if err != nil {
		return err
	}
	if cfg.IngestMode != "sync" {
		return errors.New("eval indexes the corpus itself: run it with INGEST_MODE=sync")
	}
	a, err := app.New(ctx, cfg, app.NewLogger(cfg, os.Stderr), app.Options{NoCache: true, ClientSuffix: "eval"})
	if err != nil {
		return err
	}
	defer a.Close()
	docs, err := corpus.Load(os.DirFS(*dir), ".")
	if err != nil {
		return err
	}
	if _, err := ingestDir(ctx, a, *tenant, *dir); err != nil {
		return err
	}
	var chunks []domain.Chunk
	for _, d := range docs {
		chunks = append(chunks, a.Svc.Chunk(domain.Document{TenantID: *tenant, ID: d.ID, Title: d.Title, Body: d.Text})...)
	}
	if err := eval.CheckLabels(ds, eval.UnitsOf(chunks)); err != nil {
		return err
	}
	st, err := a.Store.Stats(ctx, *tenant)
	if err != nil {
		return err
	}
	rep := eval.Report{
		Dataset: ds.Name, Questions: len(ds.Questions), Documents: st.Documents, Chunks: st.Chunks,
		Embedder: a.Svc.Embedder.Name(), Store: a.Store.Kind(), GeneratedAt: time.Now().UTC(),
	}
	for _, q := range ds.Questions {
		if q.Answerable() {
			rep.Answerable++
		}
	}
	r := &eval.Runner{Svc: a.Svc, Tenant: *tenant, K: *k}
	for _, c := range eval.DefaultConfigs() {
		s, err := r.Retrieval(ctx, ds, c)
		if err != nil {
			return err
		}
		rep.Retrieval = append(rep.Retrieval, s)
	}
	if *answers {
		s, err := r.Answers(ctx, ds, *answerMode)
		if err != nil {
			return err
		}
		rep.Answers = &s
	}
	eval.WriteTable(stdout, rep)
	if *out != "" {
		b, err := json.MarshalIndent(rep, "", "  ")
		if err != nil {
			return err
		}
		if err := os.WriteFile(*out, append(b, '\n'), 0o644); err != nil {
			return err
		}
		fmt.Fprintf(stdout, "\nreport written to %s\n", *out)
	}
	return nil
}

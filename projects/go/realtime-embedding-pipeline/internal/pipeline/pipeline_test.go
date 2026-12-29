// Tests for the pipeline: indexing, dead letters, ordering, deletes, PII,
// retries, outages and rebalances.
//
// Author: Animesh Kumar Dubey

package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/chunk"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/dedup"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/domain"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/embcache"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/embed"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/enrich"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/retry"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/schema"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/stats"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/store"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/store/memstore"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/stream"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/synth"
)

const (
	events  = "emb.cdc.events"
	updated = "emb.index.updated"
	dlt     = "emb.cdc.events.dlt"
	group   = "emb-indexer"
)

var fastRetry = retry.Policy{MaxAttempts: 3, Base: time.Millisecond, Max: 2 * time.Millisecond}

type rig struct {
	log   *stream.MemLog
	store store.Store
	cons  *stream.MemConsumer
	p     *Pipeline
	stats *stats.Collector
}

func newRig(t *testing.T, st store.Store, emb embed.Embedder, mutate func(*Config, *Deps)) *rig {
	t.Helper()
	log := stream.NewMemLog(4)
	log.CreateTopic(events, 4)
	log.CreateTopic(updated, 4)
	log.CreateTopic(dlt, 1)
	if st == nil {
		st = memstore.New()
	}
	if emb == nil {
		emb = embed.Hashing{D: 384}
	}
	cons := log.Consumer(group, events)
	cons.PollWait = 20 * time.Millisecond
	col := stats.NewCollector("test")
	cfg := Config{Group: group, UpdatedTopic: updated, DLTTopic: dlt, Lanes: 2, StageBuffer: 8, EnrichConcurrency: 3,
		EmbedBatchSize: 16, EmbedLinger: 2 * time.Millisecond, SinkBatch: 8, CommitInterval: 10 * time.Millisecond,
		DrainTimeout: 5 * time.Second, Retry: fastRetry, Chunker: chunk.Chunker{MaxTokens: 60, Overlap: 10}}
	d := Deps{Source: cons, Producer: log.Producer(), Store: st, Validator: schema.MustNew(),
		Enricher: enrich.Guarded{Primary: enrich.StandIn{}}, Embedder: emb, Cache: embcache.NewMemory(1000),
		Dedup: dedup.NewMemory(time.Hour), Stats: col}
	if mutate != nil {
		mutate(&cfg, &d)
	}
	return &rig{log: log, store: st, cons: cons, p: New(cfg, d), stats: col}
}

func (r *rig) produce(t *testing.T, evs ...synth.Event) {
	t.Helper()
	var recs []stream.Record
	for _, e := range evs {
		recs = append(recs, stream.Record{Topic: events, Key: []byte(e.Key), Value: e.Value, Headers: e.Headers})
	}
	if err := r.log.Producer().Produce(context.Background(), recs...); err != nil {
		t.Fatal(err)
	}
}

// runUntil runs the pipeline until n records finished, then stops it and returns Run's error.
func (r *rig) runUntil(t *testing.T, n int64) error {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.p.Run(ctx) }()
	deadline := time.After(20 * time.Second)
	for r.p.Finished() < n {
		select {
		case err := <-done:
			cancel()
			return err
		case <-deadline:
			cancel()
			t.Fatalf("timed out: finished %d of %d", r.p.Finished(), n)
		case <-time.After(2 * time.Millisecond):
		}
	}
	cancel()
	return <-done
}

func env(tenant, id string, op string, version int64, title, body string) domain.Envelope {
	e := domain.Envelope{SchemaVersion: 1, EventID: fmt.Sprintf("ev-%s-%s-%d-%s", tenant, id, version, op), Op: op,
		TenantID: tenant, Kind: domain.KindTicket, EntityID: id, Version: version,
		Source: domain.Source{System: "helpdesk", Table: "tickets", TsMS: time.Now().UnixMilli()}, TsMS: time.Now().UnixMilli()}
	st := &domain.State{ID: id, Title: title, Body: body, Status: "open", Priority: "normal", Channel: "email",
		CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC()}
	switch op {
	case domain.OpCreate:
		e.After = st
	case domain.OpUpdate:
		e.Before, e.After = st, st
	case domain.OpDelete:
		e.Before = st
	}
	return e
}

func ev(t *testing.T, e domain.Envelope) synth.Event {
	t.Helper()
	b, err := json.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	return synth.Event{Key: e.Key(), Value: b, Headers: synth.Headers(e.TenantID)}
}

func TestSyntheticStreamIndexesEverythingAndCommitsTheEnd(t *testing.T) {
	opt := synth.DefaultOptions()
	opt.Tickets = 120
	ds := synth.Generate(opt)
	r := newRig(t, nil, nil, nil)
	r.produce(t, ds.Events...)
	if err := r.runUntil(t, int64(len(ds.Events))); err != nil {
		t.Fatal(err)
	}
	// every partition committed to its end
	end, com := r.log.End(events), r.log.Committed(group, events)
	for p, e := range end {
		if com[p] != e {
			t.Errorf("partition %d committed %d, end %d", p, com[p], e)
		}
	}
	// the stored state is the last valid version of every entity
	ctx := context.Background()
	for key, kind := range ds.Labels.Kind {
		tenant, id := splitKey(key)
		e, err := r.store.Get(ctx, tenant, id)
		if err != nil {
			t.Fatalf("%s (%s): %v", key, kind, err)
		}
		if e.Deleted != ds.Labels.Deleted[key] {
			t.Errorf("%s deleted=%v, want %v", key, e.Deleted, ds.Labels.Deleted[key])
		}
	}
	c := r.stats.Snapshot().Counters
	if got := c[stats.Poison]; got != int64(ds.Stats.Poison) {
		t.Errorf("poison %d, want %d", got, ds.Stats.Poison)
	}
	if c[stats.DeadLettered] != int64(ds.Stats.Poison) {
		t.Errorf("dead lettered %d, want %d", c[stats.DeadLettered], ds.Stats.Poison)
	}
	skipped := c[stats.SkippedDuplicate] + c[stats.SkippedStale] + c[stats.StaleAtStore]
	if skipped < int64(ds.Stats.Duplicates+ds.Stats.Stale) {
		t.Errorf("skipped %d, want at least duplicates+stale %d", skipped, ds.Stats.Duplicates+ds.Stats.Stale)
	}
	written := c[stats.Upserted] + c[stats.Deleted]
	if written+skipped+c[stats.DeadLettered] != int64(len(ds.Events)) {
		t.Errorf("outcomes do not add up: %v", c)
	}
	if n := len(r.log.Records(updated)); int64(n) != written {
		t.Errorf("%d index.updated records, want %d", n, written)
	}
	if n := len(r.log.Records(dlt)); n != ds.Stats.Poison {
		t.Errorf("%d DLT records, want %d", n, ds.Stats.Poison)
	}
}

func splitKey(k string) (string, string) {
	for i := range k {
		if k[i] == '/' {
			return k[:i], k[i+1:]
		}
	}
	return "", k
}

func TestPoisonGoesToTheDLTWithHeadersAndTheBrowser(t *testing.T) {
	r := newRig(t, nil, nil, nil)
	good := ev(t, env("demo", "TCK-000001", domain.OpCreate, 1, "Card charged twice", "I was charged twice for the March invoice."))
	r.produce(t,
		synth.Event{Key: "demo/TCK-000002", Value: []byte(`{"schema_version":1,`), Headers: synth.Headers("demo")},
		good,
		synth.Event{Key: "demo/TCK-999999", Value: good.Value, Headers: synth.Headers("demo")},
	)
	if err := r.runUntil(t, 3); err != nil {
		t.Fatal(err)
	}
	dl := r.log.Records(dlt)
	if len(dl) != 2 {
		t.Fatalf("%d DLT records, want 2", len(dl))
	}
	for _, rec := range dl {
		h := rec.Headers
		if h[stream.DLTReason] != "poison" || h[stream.DLTStage] != "decode" || h[stream.DLTTopic] != events ||
			h[stream.DLTGroup] != group || h[stream.DLTOffset] == "" || h[stream.DLTErrorMessage] == "" ||
			h[stream.HeaderEventType] != "cdc.event" {
			t.Errorf("headers %v", h)
		}
	}
	list, err := r.store.DeadLetters(context.Background(), "demo", false, 10)
	if err != nil || len(list) != 2 {
		t.Fatalf("browser has %d (%v), want 2", len(list), err)
	}
	if _, err := r.store.Get(context.Background(), "demo", "TCK-000001"); err != nil {
		t.Errorf("the good record was not indexed: %v", err)
	}
}

func TestVersionsApplyInOrderAndStaleOrDuplicateAreSkipped(t *testing.T) {
	r := newRig(t, nil, nil, nil)
	v1 := env("demo", "TCK-000010", domain.OpCreate, 1, "Export times out", "The CSV export times out after a minute.")
	v2 := env("demo", "TCK-000010", domain.OpUpdate, 2, "Export times out", "The CSV export times out after a minute. Update: still failing.")
	stale := v1
	stale.EventID = "ev-stale"
	r.produce(t, ev(t, v1), ev(t, v2), ev(t, v2), ev(t, stale))
	if err := r.runUntil(t, 4); err != nil {
		t.Fatal(err)
	}
	e, err := r.store.Get(context.Background(), "demo", "TCK-000010")
	if err != nil || e.Version != 2 {
		t.Fatalf("version %d (%v), want 2", e.Version, err)
	}
	h, _ := r.store.History(context.Background(), "demo", "TCK-000010", 10)
	if len(h) != 2 {
		t.Errorf("history %d entries, want 2", len(h))
	}
	c := r.stats.Snapshot().Counters
	if c[stats.SkippedDuplicate]+c[stats.SkippedStale]+c[stats.StaleAtStore] != 2 {
		t.Errorf("counters %v", c)
	}
}

func TestDeleteRemovesTheEntityFromSearch(t *testing.T) {
	r := newRig(t, nil, nil, nil)
	r.produce(t,
		ev(t, env("demo", "TCK-000020", domain.OpCreate, 1, "Slack alerts stopped", "Our Slack channel stopped getting alerts.")),
		ev(t, env("demo", "TCK-000020", domain.OpDelete, 2, "Slack alerts stopped", "Our Slack channel stopped getting alerts.")),
	)
	if err := r.runUntil(t, 2); err != nil {
		t.Fatal(err)
	}
	vec, _ := embed.Hashing{D: 384}.Embed(context.Background(), []string{"slack alerts"})
	hits, err := r.store.SearchChunks(context.Background(), "demo", vec[0], domain.Filter{}, 5, 50)
	if err != nil || len(hits) != 0 {
		t.Fatalf("hits %v (%v), want none; counters %v dlt %v", hits, err, r.stats.Snapshot().Counters, r.log.Records(dlt)[0].Headers)
	}
	e, _ := r.store.Get(context.Background(), "demo", "TCK-000020")
	if !e.Deleted || e.Version != 2 {
		t.Errorf("tombstone %+v", e)
	}
	var last IndexUpdated
	recs := r.log.Records(updated)
	_ = json.Unmarshal(recs[len(recs)-1].Value, &last)
	if last.Action != "deleted" {
		t.Errorf("last index.updated action %q", last.Action)
	}
}

func TestPIIIsRedactedBeforeIndexing(t *testing.T) {
	r := newRig(t, nil, nil, nil)
	r.produce(t, ev(t, env("demo", "TCK-000030", domain.OpCreate, 1, "Refund to jo@example.com",
		"Please refund card 4111 1111 1111 1111, call me on +1 555 010 2233.")))
	if err := r.runUntil(t, 1); err != nil {
		t.Fatal(err)
	}
	e, _ := r.store.Get(context.Background(), "demo", "TCK-000030")
	for _, s := range []string{"jo@example.com", "4111", "555 010"} {
		if contains(e.Title+e.Body+e.Summary, s) {
			t.Errorf("%q leaked into the index: %q / %q", s, e.Title, e.Body)
		}
	}
	if e.PII["email"] != 1 || e.PII["card"] != 1 || e.PII["phone"] != 1 {
		t.Errorf("pii counts %v", e.PII)
	}
}

func contains(s, sub string) bool {
	return len(sub) > 0 && len(s) >= len(sub) && (s == sub || indexOf(s, sub) >= 0)
}

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}

// flaky fails the first n calls.
type flaky struct {
	embed.Embedder
	fails atomic.Int64
	calls atomic.Int64
}

func (f *flaky) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	f.calls.Add(1)
	if f.fails.Add(-1) >= 0 {
		return nil, errors.New("provider unavailable")
	}
	return f.Embedder.Embed(ctx, texts)
}

func TestTransientEmbeddingErrorsAreRetried(t *testing.T) {
	f := &flaky{Embedder: embed.Hashing{D: 384}}
	f.fails.Store(2)
	r := newRig(t, nil, f, nil)
	r.produce(t, ev(t, env("demo", "TCK-000040", domain.OpCreate, 1, "Webhook signature", "Webhook signature check fails.")))
	if err := r.runUntil(t, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := r.store.Get(context.Background(), "demo", "TCK-000040"); err != nil {
		t.Fatal(err)
	}
	if r.stats.Get(stats.Retries) < 2 {
		t.Errorf("retries %d, want >= 2", r.stats.Get(stats.Retries))
	}
}

func TestEmbeddingThatNeverWorksIsDeadLettered(t *testing.T) {
	f := &flaky{Embedder: embed.Hashing{D: 384}}
	f.fails.Store(1 << 30)
	r := newRig(t, nil, f, nil)
	r.produce(t, ev(t, env("demo", "TCK-000041", domain.OpCreate, 1, "Push duplicates", "Every push arrives twice.")))
	if err := r.runUntil(t, 1); err != nil {
		t.Fatal(err)
	}
	dl := r.log.Records(dlt)
	if len(dl) != 1 || dl[0].Headers[stream.DLTReason] != "max-attempts" || dl[0].Headers[stream.DLTAttempts] != "3" ||
		dl[0].Headers[stream.DLTStage] != "embed" {
		t.Fatalf("DLT %v", dl)
	}
	if got := r.log.Committed(group, events); sum(got) != 1 {
		t.Errorf("the dead-lettered record should be committed: %v", got)
	}
}

func sum(m map[int32]int64) int64 {
	var n int64
	for _, v := range m {
		n += v
	}
	return n
}

// failingStore fails every Apply.
type failingStore struct{ store.Store }

func (failingStore) Apply(context.Context, domain.IndexRecord) (domain.ApplyResult, error) {
	return domain.ApplyResult{}, errors.New("connection refused")
}

func TestStoreOutageStopsWithoutCommitting(t *testing.T) {
	r := newRig(t, failingStore{memstore.New()}, nil, nil)
	r.produce(t, ev(t, env("demo", "TCK-000050", domain.OpCreate, 1, "Dashboard slow", "The dashboard takes 30 seconds.")))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := r.p.Run(ctx)
	if err == nil || ctx.Err() != nil {
		t.Fatalf("Run returned %v before the timeout? ctx=%v", err, ctx.Err())
	}
	if got := sum(r.log.Committed(group, events)); got != 0 {
		t.Errorf("committed %d offsets past an unwritten record", got)
	}
	if n := len(r.log.Records(dlt)); n != 0 {
		t.Errorf("a transient outage must not dead-letter: %d", n)
	}
}

func TestRedeliveryAfterCrashIsIdempotent(t *testing.T) {
	st := memstore.New()
	r := newRig(t, st, nil, nil)
	opt := synth.DefaultOptions()
	opt.Tickets = 40
	opt.PoisonRate = 0
	ds := synth.Generate(opt)
	r.produce(t, ds.Events...)
	if err := r.runUntil(t, int64(len(ds.Events))); err != nil {
		t.Fatal(err)
	}
	before, _ := st.Stats(context.Background(), "demo")
	// a new group member that starts from offset 0 (nothing committed) re-reads everything
	r2 := newRig(t, st, nil, func(c *Config, d *Deps) { c.Group = "fresh" })
	r2.log = r.log
	cons := r.log.Consumer("fresh", events)
	cons.PollWait = 20 * time.Millisecond
	r2.p.d.Source = cons
	r2.p.d.Producer = r.log.Producer()
	if err := r2.runUntil(t, int64(len(ds.Events))); err != nil {
		t.Fatal(err)
	}
	after, _ := st.Stats(context.Background(), "demo")
	if before.Tickets != after.Tickets || before.Chunks != after.Chunks || before.Versions != after.Versions {
		t.Errorf("replay changed the index: %+v -> %+v", before, after)
	}
	if r2.stats.Get(stats.Upserted)+r2.stats.Get(stats.Deleted) != 0 {
		t.Errorf("replay wrote %d records", r2.stats.Get(stats.Upserted))
	}
}

func TestRevokeDrainsCommitsAndResumes(t *testing.T) {
	r := newRig(t, nil, nil, nil)
	opt := synth.DefaultOptions()
	opt.Tickets = 60
	ds := synth.Generate(opt)
	r.produce(t, ds.Events...)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.p.Run(ctx) }()
	for r.p.Finished() < 20 {
		time.Sleep(time.Millisecond)
	}
	r.cons.Revoke(ctx, 0, 1)
	committed := r.log.Committed(group, events)
	if committed[0] == 0 && committed[1] == 0 {
		t.Logf("revoked before anything finished on 0 and 1: %v", committed)
	}
	for {
		end, com := r.log.End(events), r.log.Committed(group, events)
		all := true
		for p, e := range end {
			if com[p] != e {
				all = false
			}
		}
		if all {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("Run ended: %v", err)
		case <-time.After(5 * time.Millisecond):
		}
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	newest := map[string]int64{}
	for _, e := range ds.Events {
		var env domain.Envelope
		if json.Unmarshal(e.Value, &env) == nil && env.Key() == e.Key {
			newest[e.Key] = max(newest[e.Key], env.Version)
		}
	}
	for key := range ds.Labels.Kind {
		tenant, id := splitKey(key)
		if got, err := r.store.Get(context.Background(), tenant, id); err != nil || got.Version != newest[key] {
			t.Fatalf("%s is at version %d after the rebalance, want %d (%v)", key, got.Version, newest[key], err)
		}
	}
}

func TestLagIsMeasured(t *testing.T) {
	r := newRig(t, nil, nil, nil)
	r.produce(t, ev(t, env("demo", "TCK-000060", domain.OpCreate, 1, "MFA lockout", "Lost my phone and cannot log in.")))
	if err := r.runUntil(t, 1); err != nil {
		t.Fatal(err)
	}
	s := r.stats.Snapshot()
	if s.Lag.Count != 1 {
		t.Fatalf("lag observations %d", s.Lag.Count)
	}
	agg := stats.Merge([]stats.Snapshot{s}, time.Now())
	if agg.Lag.P50MS <= 0 {
		t.Errorf("p50 %v", agg.Lag.P50MS)
	}
}

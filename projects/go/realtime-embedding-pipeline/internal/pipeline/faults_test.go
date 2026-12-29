// Tests of what can go wrong around one record: refused texts, dead letters that
// are sent again, crashes between the index write and its announcement, records
// too large for the dead-letter topic, and data that belongs to another tenant.
//
// Author: Animesh Kumar Dubey

package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/dedup"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/domain"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/embed"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/enrich"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/httpx"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/retry"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/stats"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/store/memstore"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/stream"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/synth"
)

// refusing answers for good (like HTTP 400) when a text contains bad.
type refusing struct {
	embed.Embedder
	bad string
}

func (r refusing) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	for _, t := range texts {
		if strings.Contains(t, r.bad) {
			return nil, retry.Permanent(&httpx.APIError{Status: 400, Body: "input too long"})
		}
	}
	return r.Embedder.Embed(ctx, texts)
}

func TestOneRefusedTextDoesNotTakeItsNeighboursAlong(t *testing.T) {
	r := newRig(t, nil, refusing{embed.Hashing{D: 384}, "REFUSED"}, func(c *Config, _ *Deps) {
		c.Lanes, c.EmbedBatchSize, c.EmbedLinger, c.EnrichConcurrency = 1, 64, 200*time.Millisecond, 8
	})
	for i := range 10 {
		tenant, body := "demo", fmt.Sprintf("Healthy ticket number %d.", i)
		if i%2 == 1 {
			tenant = "other"
		}
		if i == 4 {
			body = "REFUSED by the provider."
		}
		r.produce(t, ev(t, env(tenant, fmt.Sprintf("TCK-%06d", i), domain.OpCreate, 1, "Ticket", body)))
	}
	if err := r.runUntil(t, 10); err != nil {
		t.Fatal(err)
	}
	dl := r.log.Records(dlt)
	if got := r.stats.Get(stats.Upserted); got != 9 || len(dl) != 1 {
		t.Fatalf("%d indexed and %d dead letters, want 9 and 1", got, len(dl))
	}
	if string(dl[0].Key) != "demo/TCK-000004" || dl[0].Headers[stream.DLTReason] != "non-retriable" {
		t.Errorf("dead letter %s %v", dl[0].Key, dl[0].Headers)
	}
}

// unauthorised is a provider whose key was revoked.
type unauthorised struct{ embed.Embedder }

func (unauthorised) Embed(context.Context, []string) ([][]float32, error) {
	return nil, retry.Permanent(fmt.Errorf("openai embeddings: %w", &httpx.APIError{Status: 401, Body: "invalid key"}))
}

func TestAMisconfiguredProviderStopsThePipelineInsteadOfDeadLetteringTheStream(t *testing.T) {
	for _, e := range []embed.Embedder{
		unauthorised{embed.Hashing{D: 384}},
		refusing{embed.Hashing{D: 384}, ""}, // 400 for every text, such as a dimension the model does not have
	} {
		r := newRig(t, nil, e, nil)
		for i := range 5 {
			r.produce(t, ev(t, env("demo", fmt.Sprintf("TCK-%06d", i), domain.OpCreate, 1, "Ticket", fmt.Sprintf("Healthy ticket %d.", i))))
		}
		err := r.runUntil(t, 5)
		if n := len(r.log.Records(dlt)); err == nil || n != 0 || sum(r.log.Committed(group, events)) != 0 {
			t.Errorf("%T: Run returned %v with %d dead letters and %v committed", e, err, n, r.log.Committed(group, events))
		}
	}
}

func TestADeadLetteredEventCanBeSentAgain(t *testing.T) {
	f := &flaky{Embedder: embed.Hashing{D: 384}}
	f.fails.Store(3) // every attempt of the first event
	r := newRig(t, nil, f, nil)
	e := env("demo", "TCK-000070", domain.OpCreate, 1, "Export times out", "The CSV export times out.")
	r.produce(t, ev(t, e))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- r.p.Run(ctx) }()
	wait := func(n int64) {
		t.Helper()
		for deadline := time.Now().Add(10 * time.Second); r.p.Finished() < n; time.Sleep(2 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("finished %d of %d", r.p.Finished(), n)
			}
		}
	}
	wait(1)
	r.produce(t, ev(t, e)) // redriven from the dead-letter topic
	wait(2)
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if got, err := r.store.Get(context.Background(), "demo", "TCK-000070"); err != nil || got.Version != 1 {
		t.Fatalf("the event was skipped: %v; counters %v", err, r.stats.Snapshot().Counters)
	}
}

func TestEveryIndexWriteIsAnnouncedAfterAnOutageOfTheTopic(t *testing.T) {
	st := memstore.New()
	r := newRig(t, st, nil, nil)
	r.log.FailProduce = func(rec stream.Record) error {
		if rec.Topic == updated {
			return errors.New("broker unavailable")
		}
		return nil
	}
	r.produce(t, ev(t, env("demo", "TCK-000080", domain.OpCreate, 1, "Slack alerts", "Slack alerts stopped.")))
	if err := r.runUntil(t, 1); err == nil {
		t.Fatal("the pipeline kept running without its topic")
	}
	if v, _ := st.Version(context.Background(), "demo", "TCK-000080"); v != 1 || len(r.log.Records(updated)) != 0 {
		t.Fatalf("version %d, %d announcements", v, len(r.log.Records(updated)))
	}
	r.log.FailProduce = nil

	// the next process gets the uncommitted record again, and once more as a duplicate
	next := newRig(t, st, nil, nil)
	cons := r.log.Consumer(group, events)
	cons.PollWait = 20 * time.Millisecond
	next.log, next.p.d.Source, next.p.d.Producer = r.log, cons, r.log.Producer()
	again := env("demo", "TCK-000080", domain.OpUpdate, 1, "Slack alerts", "Slack alerts stopped.")
	next.produce(t, ev(t, again))
	if err := next.runUntil(t, 2); err != nil {
		t.Fatal(err)
	}
	recs := r.log.Records(updated)
	if len(recs) != 1 {
		t.Fatalf("%d index.updated records for the write, want 1", len(recs))
	}
	var u IndexUpdated
	if err := json.Unmarshal(recs[0].Value, &u); err != nil || u.Version != 1 || u.Action != "upserted" || u.Chunks != 1 ||
		u.Embedder != "hashing-stand-in-384" || u.SourceEventID != "ev-demo-TCK-000080-1-c" {
		t.Fatalf("announcement %+v (%v)", u, err)
	}
	if got := sum(r.log.Committed(group, events)); got != 2 {
		t.Errorf("committed %d, want 2", got)
	}
}

func TestAHealthyPipelineStaysHealthyUnderBackpressure(t *testing.T) {
	slow := &slowEnricher{}
	r := newRig(t, nil, nil, func(c *Config, d *Deps) {
		c.Lanes, c.StageBuffer, c.EnrichConcurrency = 1, 1, 1
		d.Enricher = enrich.Guarded{Primary: slow}
	})
	for i := range 80 {
		r.produce(t, ev(t, env("demo", fmt.Sprintf("TCK-%06d", i), domain.OpCreate, 1, "Ticket", "Slow to enrich.")))
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.p.Run(ctx) }()
	time.Sleep(2500 * time.Millisecond)
	if n := slow.most.Load(); n != 1 {
		t.Errorf("%d enrichment calls at once, want EnrichConcurrency = 1", n)
	}
	if n := r.p.Finished(); n == 0 || n >= 80 {
		t.Fatalf("finished %d: the test needs a backlog", n)
	}
	if !r.p.Healthy(2 * time.Second) {
		t.Error("the poll loop counts as stalled while it hands records to a full lane")
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

type slowEnricher struct{ now, most atomic.Int64 }

func (*slowEnricher) Name() string { return "slow" }
func (s *slowEnricher) Enrich(ctx context.Context, in enrich.Input) (domain.Enrichment, error) {
	if n := s.now.Add(1); n > s.most.Load() {
		s.most.Store(n)
	}
	defer s.now.Add(-1)
	_ = retry.Sleep(ctx, 100*time.Millisecond)
	return enrich.StandIn{}.Enrich(ctx, in)
}

func TestNULCharactersAreRemovedBeforeTheyReachTheStore(t *testing.T) {
	r := newRig(t, nil, nil, nil)
	e := env("demo", "TCK-000085", domain.OpCreate, 1, "Pasted \x00log", "a \x00 b")
	e.After.Tags, e.After.Product = []string{"bin\x00ary"}, "ex\x00port"
	r.produce(t, ev(t, e))
	if err := r.runUntil(t, 1); err != nil {
		t.Fatal(err)
	}
	got, err := r.store.Get(context.Background(), "demo", "TCK-000085")
	if err != nil || strings.Contains(got.Title+got.Body+got.Product+got.Tags[0]+got.Summary, "\x00") || got.Title != "Pasted log" {
		t.Fatalf("%+v %v", got, err)
	}
}

// refusingStore refuses one entity's data for good, like PostgreSQL's SQLSTATE class 22.
type refusingStore struct {
	*memstore.Store
	id string
}

func (s refusingStore) Apply(ctx context.Context, rec domain.IndexRecord) (domain.ApplyResult, error) {
	if rec.EntityID == s.id {
		return domain.ApplyResult{}, retry.Permanent(errors.New("invalid byte sequence"))
	}
	return s.Store.Apply(ctx, rec)
}

func TestDataTheStoreRefusesIsADeadLetterAndNotAnOutage(t *testing.T) {
	r := newRig(t, nil, nil, func(_ *Config, d *Deps) {
		d.Store = refusingStore{d.Store.(*memstore.Store), "TCK-000086"}
	})
	for _, id := range []string{"TCK-000086", "TCK-000087"} {
		r.produce(t, ev(t, env("demo", id, domain.OpCreate, 1, "Ticket", "A ticket.")))
	}
	if err := r.runUntil(t, 2); err != nil {
		t.Fatalf("the pipeline stopped: %v", err)
	}
	dl := r.log.Records(dlt)
	if len(dl) != 1 || dl[0].Headers[stream.DLTStage] != "write" || sum(r.log.Committed(group, events)) != 2 {
		t.Fatalf("%d dead letters, committed %v", len(dl), r.log.Committed(group, events))
	}
}

func TestTheSameEventIDInTwoSourcesIsTwoEvents(t *testing.T) {
	r := newRig(t, nil, nil, nil)
	a := env("demo", "TCK-000090", domain.OpCreate, 1, "First", "A ticket of the first tenant.")
	b := env("other", "TCK-000091", domain.OpCreate, 1, "Second", "A ticket of the second tenant.")
	a.EventID, b.EventID = "lsn-00000042", "lsn-00000042"
	r.produce(t, ev(t, a))
	if err := r.runUntil(t, 1); err != nil {
		t.Fatal(err)
	}
	next := newRig(t, r.store, nil, func(_ *Config, d *Deps) { d.Dedup = r.p.d.Dedup })
	next.produce(t, ev(t, b))
	if err := next.runUntil(t, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := r.store.Get(context.Background(), "other", "TCK-000091"); err != nil {
		t.Fatalf("the second tenant's event was skipped: %v", next.stats.Snapshot().Counters)
	}
}

func TestADeadLetterThatNamesTwoTenantsIsShownToNeither(t *testing.T) {
	r := newRig(t, nil, nil, nil)
	foreign := ev(t, env("other", "TCK-000100", domain.OpCreate, 1, "Private", "Call ceo@other.example."))
	broken := []byte(`{"tenant_id": "other", "body": "ceo@other.example`)
	r.produce(t,
		synth.Event{Key: "demo/TCK-000100", Value: foreign.Value, Headers: synth.Headers("demo")},
		synth.Event{Key: "demo/TCK-000101", Value: broken, Headers: synth.Headers("demo")},
		synth.Event{Key: "demo/TCK-000102", Value: []byte("\x00\x01avro"), Headers: synth.Headers("other")},
	)
	if err := r.runUntil(t, 3); err != nil {
		t.Fatal(err)
	}
	for _, tenant := range []string{"demo", "other"} {
		if list, _ := r.store.DeadLetters(context.Background(), tenant, false, 10); len(list) != 0 {
			t.Errorf("%s sees %d dead letters: %s", tenant, len(list), list[0].Payload)
		}
	}
	if list, _ := r.store.DeadLetters(context.Background(), "demo", true, 10); len(list) != 3 {
		t.Errorf("an operator sees %d, want 3", len(list))
	}
}

func TestTheBrowsersCopyOfADeadLetterIsRedacted(t *testing.T) {
	f := &flaky{Embedder: embed.Hashing{D: 384}}
	f.fails.Store(1 << 30)
	r := newRig(t, nil, f, nil)
	e := ev(t, env("demo", "TCK-000110", domain.OpCreate, 1, "Refund", "Refund 4111 1111 1111 1111, mail jo@example.com."))
	e.Headers["x-user"] = "jo@example.com"
	r.produce(t, e)
	if err := r.runUntil(t, 1); err != nil {
		t.Fatal(err)
	}
	list, _ := r.store.DeadLetters(context.Background(), "demo", false, 10)
	if len(list) != 1 {
		t.Fatalf("%d dead letters", len(list))
	}
	d := list[0]
	if all := d.Payload + d.Headers["x-user"]; strings.Contains(all, "example.com") || strings.Contains(all, "4111") ||
		!strings.Contains(d.Payload, "[EMAIL]") || !json.Valid([]byte(d.Payload)) {
		t.Errorf("stored copy: %s %v", d.Payload, d.Headers)
	}
	if rec := r.log.Records(dlt)[0]; string(rec.Value) != string(e.Value) {
		t.Error("the topic must keep the original value, so that the record can be sent again")
	}
}

func TestTagsAndProductAreRedacted(t *testing.T) {
	r := newRig(t, nil, nil, nil)
	e := env("demo", "TCK-000120", domain.OpCreate, 1, "Refund", "Please refund.")
	e.After.Tags, e.After.Product = []string{"vip", "jo@example.com"}, "for jo@example.com"
	r.produce(t, ev(t, e))
	if err := r.runUntil(t, 1); err != nil {
		t.Fatal(err)
	}
	got, _ := r.store.Get(context.Background(), "demo", "TCK-000120")
	if len(got.Tags) != 2 || got.Tags[0] != "vip" || got.Tags[1] != "[EMAIL]" || got.Product != "for [EMAIL]" || got.PII["email"] != 2 {
		t.Fatalf("tags %v product %q pii %v", got.Tags, got.Product, got.PII)
	}
}

func TestASnapshotReadIsIndexedAsACreate(t *testing.T) {
	r := newRig(t, nil, nil, nil)
	e := env("demo", "TCK-000130", domain.OpCreate, 1, "Snapshot", "A row of the initial snapshot.")
	e.Op = "r"
	r.produce(t, ev(t, e))
	if err := r.runUntil(t, 1); err != nil {
		t.Fatal(err)
	}
	h, err := r.store.History(context.Background(), "demo", "TCK-000130", 10)
	if err != nil || len(h) != 1 || h[0].Op != domain.OpCreate {
		t.Fatalf("history %+v %v; dead letters %d", h, err, len(r.log.Records(dlt)))
	}
}

func TestATimeNoAnswerCouldCarryIsPoison(t *testing.T) {
	r := newRig(t, nil, nil, nil)
	e := env("demo", "TCK-000140", domain.OpCreate, 1, "Wrong unit", "The source sent microseconds.")
	e.Source.TsMS = time.Now().UnixMicro()
	r.produce(t, ev(t, e))
	if err := r.runUntil(t, 1); err != nil {
		t.Fatal(err)
	}
	list, _, _ := r.store.List(context.Background(), "demo", domain.ListQuery{Limit: 10})
	if _, err := json.Marshal(list); err != nil || len(list) != 0 || len(r.log.Records(dlt)) != 1 {
		t.Fatalf("%d entities, %d dead letters; the entity list as JSON: %v", len(list), len(r.log.Records(dlt)), err)
	}
}

func TestADeadLetterTooLargeForItsTopicIsCut(t *testing.T) {
	r := newRig(t, nil, nil, nil)
	r.produce(t, synth.Event{Key: "demo/TCK-000150", Value: []byte(strings.Repeat("x", 1_040_000))})
	var refused atomic.Int64
	r.log.FailProduce = func(rec stream.Record) error {
		if len(rec.Value) > 1_000_000 {
			refused.Add(1)
			return retry.Permanent(stream.ErrTooLarge)
		}
		return nil
	}
	if err := r.runUntil(t, 1); err != nil {
		t.Fatalf("the record blocks its partition: %v", err)
	}
	dl := r.log.Records(dlt)
	if len(dl) != 1 || len(dl[0].Value) != 500_000 || dl[0].Headers[stream.DLTValueTruncated] != "true" ||
		dl[0].Headers[stream.DLTValueSize] != "1040000" || refused.Load() != 1 {
		t.Fatalf("%d dead letters, refused %d times", len(dl), refused.Load())
	}
	if got := sum(r.log.Committed(group, events)); got != 1 {
		t.Errorf("committed %d", got)
	}
}

func TestADeadLetterWithTooManyHeadersIsCut(t *testing.T) {
	r := newRig(t, nil, nil, nil)
	e := synth.Event{Key: "demo/TCK-000151", Value: []byte("not JSON"), Headers: synth.Headers("demo")}
	for i := range 2000 {
		e.Headers[fmt.Sprintf("x-%d", i)] = strings.Repeat("h", 400)
	}
	r.produce(t, e)
	r.log.FailProduce = func(rec stream.Record) error {
		size := len(rec.Key) + len(rec.Value)
		for k, v := range rec.Headers {
			size += len(k) + len(v)
		}
		if size > 500_000 {
			return retry.Permanent(stream.ErrTooLarge)
		}
		return nil
	}
	if err := r.runUntil(t, 1); err != nil {
		t.Fatalf("the record blocks its partition: %v", err)
	}
	dl := r.log.Records(dlt)
	if len(dl) != 1 || dl[0].Headers[stream.DLTReason] != "poison" || sum(r.log.Committed(group, events)) != 1 {
		t.Fatalf("%d dead letters, committed %v", len(dl), r.log.Committed(group, events))
	}
}

// vanished is a dedup window whose host is gone: every call takes its whole timeout.
type vanished struct{ dedup.Window }

func (vanished) Seen(ctx context.Context, _ string) (bool, error) {
	<-ctx.Done()
	return false, ctx.Err()
}
func (vanished) Mark(ctx context.Context, _ ...string) error { <-ctx.Done(); return ctx.Err() }

func TestAVanishedDedupWindowDoesNotSlowEveryRecordDown(t *testing.T) {
	r := newRig(t, nil, nil, func(c *Config, d *Deps) { c.Lanes, d.Dedup = 1, vanished{} })
	for i := range 20 {
		r.produce(t, ev(t, env("demo", fmt.Sprintf("TCK-%06d", i), domain.OpCreate, 1, "Ticket", "A ticket.")))
	}
	start := time.Now()
	if err := r.runUntil(t, 20); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took > 3*optionalTimeout {
		t.Errorf("20 records took %v", took)
	}
}

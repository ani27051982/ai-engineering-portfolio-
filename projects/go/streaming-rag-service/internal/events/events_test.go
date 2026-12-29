// Tests for event IDs and validation, the memory bus and the indexing worker's
// retry and dead letters.
//
// Author: Animesh Kumar Dubey

package events

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

func submitted(tenant, doc string) Submitted {
	return Submitted{
		EventID: NewEventID(), EventType: TypeSubmitted, TenantID: tenant, DocID: doc,
		ContentHash: strings.Repeat("ab", 32), SubmittedAt: time.Now().UTC(), RequestID: "req-1",
	}
}

func TestNewEventIDIsUUIDv4(t *testing.T) {
	re := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	a, b := NewEventID(), NewEventID()
	if !re.MatchString(a) || a == b {
		t.Fatalf("%s %s", a, b)
	}
}

func TestValidatorAcceptsAndRejects(t *testing.T) {
	v, err := NewValidator()
	if err != nil {
		t.Fatal(err)
	}
	if got := v.Versions(); !slices.Contains(got, "document.submitted.v1") || !slices.Contains(got, "document.indexed.v1") {
		t.Fatalf("versions %v", got)
	}
	good, err := v.Encode(TypeSubmitted, submitted("acme", "doc-1"))
	if err != nil {
		t.Fatal(err)
	}
	bad := map[string]func(m map[string]any){
		"missing tenant": func(m map[string]any) { delete(m, "tenant_id") },
		"bad hash":       func(m map[string]any) { m["content_hash"] = "xyz" },
		"bad event id":   func(m map[string]any) { m["event_id"] = "not-a-uuid" },
		"bad timestamp":  func(m map[string]any) { m["submitted_at"] = "yesterday" },
		"wrong type":     func(m map[string]any) { m["event_type"] = "document.indexed" },
		"bad tenant":     func(m map[string]any) { m["tenant_id"] = "Acme Corp" },
	}
	for name, mutate := range bad {
		var m map[string]any
		_ = json.Unmarshal(good, &m)
		mutate(m)
		data, _ := json.Marshal(m)
		if err := v.Validate(TypeSubmitted, "1", data); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	// Unknown fields are allowed: adding an optional field is a compatible change.
	var m map[string]any
	_ = json.Unmarshal(good, &m)
	m["added_in_a_later_minor"] = true
	extra, _ := json.Marshal(m)
	if err := v.Validate(TypeSubmitted, "1", extra); err != nil {
		t.Fatalf("forward-compatible field rejected: %v", err)
	}
	if err := v.Validate(TypeSubmitted, "9", good); !errors.Is(err, ErrUnknownSchema) {
		t.Fatalf("unknown version: %v", err)
	}
	if _, err := v.Encode(TypeIndexed, Indexed{EventType: TypeIndexed}); err == nil {
		t.Fatal("invalid outgoing event encoded")
	}
}

func TestMemoryBusConsumerResumesFromCommittedOffset(t *testing.T) {
	ctx := context.Background()
	b := NewMemoryBus()
	p := b.Producer()
	for _, k := range []string{"a", "b", "c"} {
		if _, err := p.Produce(ctx, Record{Topic: "t", Key: []byte(k)}); err != nil {
			t.Fatal(err)
		}
	}
	c := b.Consumer("g", "t")
	recs, _ := c.Poll(ctx)
	if len(recs) != 3 || recs[2].Offset != 2 {
		t.Fatalf("polled %v", recs)
	}
	_ = c.Commit(ctx, recs[0]) // crash after the first record
	c.Close()
	if _, err := c.Poll(ctx); !errors.Is(err, ErrClosed) {
		t.Fatalf("poll after close: %v", err)
	}
	again, _ := b.Consumer("g", "t").Poll(ctx)
	if len(again) != 2 || string(again[0].Key) != "b" {
		t.Fatalf("restart redelivered %v", again)
	}
	other, _ := b.Consumer("other-group", "t").Poll(ctx)
	if len(other) != 3 {
		t.Fatal("groups must be independent")
	}
	cctx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	if _, err := b.Consumer("g", "empty").Poll(cctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("poll on empty topic: %v", err)
	}
}

// fakeIndexer scripts IndexDocument results per call.
type fakeIndexer struct {
	mu      sync.Mutex
	results []error
	out     IndexOutcome
	calls   int
	failed  []string
	outage  error // the error that Unavailable takes for an outage
}

func (f *fakeIndexer) Unavailable(_ context.Context, err error) bool {
	return f.outage != nil && errors.Is(err, f.outage)
}

func (f *fakeIndexer) IndexDocument(_ context.Context, tenant, doc, hash string) (IndexOutcome, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.calls <= len(f.results) && f.results[f.calls-1] != nil {
		return IndexOutcome{}, f.results[f.calls-1]
	}
	return f.out, nil
}

func (f *fakeIndexer) MarkFailed(_ context.Context, tenant, doc, hash, reason string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failed = append(f.failed, tenant+"/"+doc+": "+reason)
	return nil
}

type harness struct {
	bus      *MemoryBus
	worker   *Worker
	idx      *fakeIndexer
	outcomes []string
	waits    []time.Duration
}

func newHarness(t *testing.T, idx *fakeIndexer) *harness {
	v, err := NewValidator()
	if err != nil {
		t.Fatal(err)
	}
	h := &harness{bus: NewMemoryBus(), idx: idx}
	h.worker = &Worker{
		Consumer: h.bus.Consumer("indexer", "rag.document.submitted"), Producer: h.bus.Producer(), Indexer: idx,
		Validator: v, Log: quiet, Group: "indexer", IndexedTopic: "rag.document.indexed", DLTTopic: "rag.document.submitted.dlt",
		MaxAttempts: 3, Backoff: 100 * time.Millisecond, MaxBackoff: 150 * time.Millisecond,
		Count: func(o string) { h.outcomes = append(h.outcomes, o) },
	}
	h.worker.sleep = func(_ context.Context, d time.Duration) error { h.waits = append(h.waits, d); return nil }
	return h
}

func (h *harness) submit(t *testing.T, s Submitted, mutate func(*Record)) Record {
	t.Helper()
	data, _ := json.Marshal(s)
	r := Record{Topic: "rag.document.submitted", Key: []byte(Key(s.TenantID, s.DocID)), Value: data,
		Headers: Headers(TypeSubmitted, s.TenantID, "corr-1", "test")}
	if mutate != nil {
		mutate(&r)
	}
	r, err := h.bus.Producer().Produce(context.Background(), r)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func (h *harness) handleAll(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	recs, err := h.worker.Consumer.Poll(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range recs {
		if err := h.worker.Handle(ctx, r); err != nil {
			t.Fatalf("handle: %v", err)
		}
	}
}

func TestWorkerIndexesPublishesThenCommits(t *testing.T) {
	h := newHarness(t, &fakeIndexer{out: IndexOutcome{Revision: 7, Chunks: 3, Embedder: "hashing-stand-in-384"}})
	h.submit(t, submitted("acme", "doc-1"), nil)
	h.handleAll(t)
	out := h.bus.Records("rag.document.indexed")
	if len(out) != 1 || string(out[0].Key) != "acme/doc-1" || out[0].Headers[HeaderEventType] != TypeIndexed || out[0].Headers[HeaderCorrelationID] != "corr-1" {
		t.Fatalf("indexed records %+v", out)
	}
	var ev Indexed
	_ = json.Unmarshal(out[0].Value, &ev)
	if ev.Revision != 7 || ev.Chunks != 3 || ev.RequestID != "req-1" {
		t.Fatalf("event %+v", ev)
	}
	if h.bus.Committed("indexer", "rag.document.submitted") != 1 || !slices.Equal(h.outcomes, []string{OutcomeIndexed}) {
		t.Fatalf("committed %d outcomes %v", h.bus.Committed("indexer", "rag.document.submitted"), h.outcomes)
	}
}

func TestWorkerRetriesTransientErrorsWithBackoff(t *testing.T) {
	idx := &fakeIndexer{results: []error{errors.New("db timeout"), errors.New("db timeout")}, out: IndexOutcome{Revision: 1, Chunks: 1, Embedder: "e"}}
	h := newHarness(t, idx)
	h.submit(t, submitted("acme", "doc-1"), nil)
	h.handleAll(t)
	if idx.calls != 3 || !slices.Equal(h.waits, []time.Duration{100 * time.Millisecond, 150 * time.Millisecond}) {
		t.Fatalf("calls %d waits %v", idx.calls, h.waits)
	}
	if len(h.bus.Records("rag.document.indexed")) != 1 || len(h.bus.Records("rag.document.submitted.dlt")) != 0 {
		t.Fatal("expected success after retries")
	}
	if !slices.Equal(h.outcomes, []string{OutcomeRetry, OutcomeRetry, OutcomeIndexed}) {
		t.Fatalf("outcomes %v", h.outcomes)
	}
}

func TestWorkerDeadLettersAfterMaxAttempts(t *testing.T) {
	boom := errors.New("embedding provider unavailable")
	idx := &fakeIndexer{results: []error{boom, boom, boom}}
	h := newHarness(t, idx)
	orig := h.submit(t, submitted("acme", "doc-1"), nil)
	h.handleAll(t)
	dlt := h.bus.Records("rag.document.submitted.dlt")
	if len(dlt) != 1 || string(dlt[0].Value) != string(orig.Value) || string(dlt[0].Key) != "acme/doc-1" {
		t.Fatalf("dlt %+v", dlt)
	}
	hd := dlt[0].Headers
	want := map[string]string{DLTReason: "max-attempts", DLTAttempts: "3", DLTTopic: "rag.document.submitted",
		DLTPartition: "0", DLTOffset: "0", DLTGroup: "indexer", DLTErrorMessage: boom.Error(), HeaderCorrelationID: "corr-1"}
	for k, v := range want {
		if hd[k] != v {
			t.Errorf("header %s = %q, want %q", k, hd[k], v)
		}
	}
	if hd[DLTErrorType] == "" || hd[DLTFailedAt] == "" {
		t.Fatalf("headers %v", hd)
	}
	if len(idx.failed) != 1 || h.bus.Committed("indexer", "rag.document.submitted") != 1 || len(h.bus.Records("rag.document.indexed")) != 0 {
		t.Fatalf("failed %v", idx.failed)
	}
}

func TestWorkerDoesNotRetryPermanentErrors(t *testing.T) {
	idx := &fakeIndexer{results: []error{errors.Join(ErrPermanent, errors.New("document has no text"))}}
	h := newHarness(t, idx)
	h.submit(t, submitted("acme", "doc-1"), nil)
	h.handleAll(t)
	dlt := h.bus.Records("rag.document.submitted.dlt")
	if idx.calls != 1 || len(dlt) != 1 || dlt[0].Headers[DLTReason] != "non-retriable" || len(h.waits) != 0 {
		t.Fatalf("calls %d dlt %v", idx.calls, dlt)
	}
}

func TestWorkerDeadLettersPoisonRecordsWithoutIndexing(t *testing.T) {
	idx := &fakeIndexer{}
	h := newHarness(t, idx)
	h.submit(t, submitted("acme", "doc-1"), func(r *Record) { r.Value = []byte(`{"not":"an event"}`) })
	h.submit(t, submitted("acme", "doc-2"), func(r *Record) { r.Key = []byte("acme/someone-else") })
	h.submit(t, submitted("acme", "doc-3"), func(r *Record) { r.Headers[HeaderEventType] = "document.deleted" })
	h.handleAll(t)
	dlt := h.bus.Records("rag.document.submitted.dlt")
	if idx.calls != 0 || len(dlt) != 3 {
		t.Fatalf("calls %d, dlt %d", idx.calls, len(dlt))
	}
	for _, r := range dlt {
		if r.Headers[DLTReason] != "poison" || r.Headers[DLTAttempts] != "1" {
			t.Fatalf("headers %v", r.Headers)
		}
	}
	if h.bus.Committed("indexer", "rag.document.submitted") != 3 {
		t.Fatal("poison records must be committed so they do not block the partition")
	}
}

func TestWorkerSkipsStaleSubmissions(t *testing.T) {
	h := newHarness(t, &fakeIndexer{out: IndexOutcome{Stale: true}})
	h.submit(t, submitted("acme", "doc-1"), nil)
	h.handleAll(t)
	if len(h.bus.Records("rag.document.indexed")) != 0 || h.bus.Committed("indexer", "rag.document.submitted") != 1 {
		t.Fatal("stale submission should be committed without an indexed event")
	}
}

func TestWorkerLeavesRecordUncommittedWhenPublishFails(t *testing.T) {
	h := newHarness(t, &fakeIndexer{out: IndexOutcome{Revision: 1, Chunks: 1, Embedder: "e"}})
	h.submit(t, submitted("acme", "doc-1"), nil)
	h.bus.FailProduce = func(r Record) error {
		if r.Topic == "rag.document.indexed" {
			return errors.New("broker unavailable")
		}
		return nil
	}
	recs, _ := h.worker.Consumer.Poll(context.Background())
	if err := h.worker.Handle(context.Background(), recs[0]); err == nil {
		t.Fatal("publish failure must surface")
	}
	if h.bus.Committed("indexer", "rag.document.submitted") != 0 {
		t.Fatal("record committed although its result was never published")
	}
}

func TestWorkerRunStopsOnCancel(t *testing.T) {
	h := newHarness(t, &fakeIndexer{out: IndexOutcome{Revision: 1, Chunks: 1, Embedder: "e"}})
	beats := 0
	h.worker.Heartbeat = func() { beats++ }
	h.submit(t, submitted("acme", "doc-1"), nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- h.worker.Run(ctx) }()
	deadline := time.Now().Add(2 * time.Second)
	for h.bus.Committed("indexer", "rag.document.submitted") != 1 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("run: %v", err)
	}
	if beats == 0 || len(h.bus.Records("rag.document.indexed")) != 1 {
		t.Fatalf("beats %d", beats)
	}
}

func TestMemoryConsumerCloseAndPoisonUnwrap(t *testing.T) {
	b := NewMemoryBus()
	c := b.Consumer("g", "t")
	c.AllowRebalance()
	c.Close()
	if _, err := c.Poll(context.Background()); err == nil {
		t.Fatal("poll after close")
	}
	b.Producer().Close()
	base := errors.New("bad schema")
	if err := (poisonError{base}); !errors.Is(err, base) || err.Error() != "bad schema" {
		t.Fatalf("poison error %v", err)
	}
}

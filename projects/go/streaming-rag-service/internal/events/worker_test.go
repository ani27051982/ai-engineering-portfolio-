// Tests for the worker during outages and long batches: records are not
// dead-lettered while the store is away, and the heartbeat goes on.
//
// Author: Animesh Kumar Dubey

package events

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

func TestWorkerWaitsOutAnOutageWithoutUsingAttempts(t *testing.T) {
	down := errors.New("connection refused")
	idx := &fakeIndexer{outage: down, out: IndexOutcome{Revision: 1, Chunks: 1, Embedder: "e"}}
	for range 20 { // far more than MaxAttempts (3)
		idx.results = append(idx.results, down)
	}
	h := newHarness(t, idx)
	beats := 0
	h.worker.Heartbeat = func() { beats++ }
	for i := range 5 {
		h.submit(t, submitted("acme", fmt.Sprintf("doc-%d", i)), nil)
	}
	h.handleAll(t)
	dlt, indexed := len(h.bus.Records("rag.document.submitted.dlt")), len(h.bus.Records("rag.document.indexed"))
	if dlt != 0 || indexed != 5 || len(idx.failed) != 0 {
		t.Fatalf("after an outage: dlt %d indexed %d failed %v", dlt, indexed, idx.failed)
	}
	if len(h.waits) != 20 || h.waits[0] != 100*time.Millisecond || h.waits[19] != h.worker.MaxBackoff {
		t.Fatalf("waits %v", h.waits)
	}
	if beats < 20 {
		t.Fatalf("%d heartbeats during 20 waits", beats)
	}
}

func TestWorkerStillDeadLettersABadRecordAfterAnOutage(t *testing.T) {
	down, bad := errors.New("connection refused"), errors.New("cannot store this document")
	idx := &fakeIndexer{outage: down, results: []error{down, down, bad, down, bad, bad}}
	h := newHarness(t, idx)
	h.submit(t, submitted("acme", "doc-1"), nil)
	h.handleAll(t)
	dlt := h.bus.Records("rag.document.submitted.dlt")
	if len(dlt) != 1 || dlt[0].Headers[DLTAttempts] != "3" || idx.calls != 6 {
		t.Fatalf("calls %d dlt %+v", idx.calls, dlt)
	}
	// The tenant sees that it failed; the cause is in the dead letter.
	if idx.failed[0] != "acme/doc-1: indexing failed after 3 attempts" || dlt[0].Headers[DLTErrorMessage] != bad.Error() {
		t.Fatalf("failed %v headers %v", idx.failed, dlt[0].Headers)
	}
}

func TestWorkerStopsWhileWaitingForTheStore(t *testing.T) {
	down := errors.New("connection refused")
	idx := &fakeIndexer{outage: down, results: []error{down, down, down, down}}
	h := newHarness(t, idx)
	ctx, cancel := context.WithCancel(context.Background())
	h.worker.sleep = func(context.Context, time.Duration) error { cancel(); return ctx.Err() }
	h.submit(t, submitted("acme", "doc-1"), nil)
	if err := h.worker.Run(ctx); err != nil {
		t.Fatalf("run: %v", err)
	}
	if idx.calls != 1 || h.bus.Committed("indexer", "rag.document.submitted") != 0 {
		t.Fatalf("calls %d, committed %d", idx.calls, h.bus.Committed("indexer", "rag.document.submitted"))
	}
}

func TestWorkerBeatsForEveryRecordOfABatch(t *testing.T) {
	const n = 40
	h := newHarness(t, &fakeIndexer{out: IndexOutcome{Revision: 1, Chunks: 1, Embedder: "e"}})
	var beats atomic.Int64
	h.worker.Heartbeat = func() { beats.Add(1) }
	for i := range n {
		h.submit(t, submitted("acme", fmt.Sprintf("doc-%d", i)), nil)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- h.worker.Run(ctx) }()
	for h.bus.Committed("indexer", "rag.document.submitted") != n && ctx.Err() == nil {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-done
	if beats.Load() < n {
		t.Fatalf("%d heartbeats for %d records", beats.Load(), n)
	}
}

// stuckIndexer hangs until its context ends.
type stuckIndexer struct{ fakeIndexer }

func (s *stuckIndexer) IndexDocument(ctx context.Context, _, _, _ string) (IndexOutcome, error) {
	<-ctx.Done()
	return IndexOutcome{}, ctx.Err()
}

func TestWorkerBoundsOneAttempt(t *testing.T) {
	h := newHarness(t, &fakeIndexer{})
	h.worker.Indexer = &stuckIndexer{}
	h.worker.AttemptTimeout = 20 * time.Millisecond
	h.submit(t, submitted("acme", "doc-1"), nil)
	done := make(chan struct{})
	go func() { h.handleAll(t); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("a hanging attempt was never given up")
	}
	if len(h.bus.Records("rag.document.submitted.dlt")) != 1 {
		t.Fatal("no dead letter after the attempts ran out")
	}
}

func TestBackoffNeverOverflows(t *testing.T) {
	w := &Worker{Backoff: 250 * time.Millisecond, MaxBackoff: 5 * time.Second}
	for n, want := range map[int]time.Duration{1: 250 * time.Millisecond, 2: 500 * time.Millisecond, 5: 4 * time.Second, 6: 5 * time.Second, 100: 5 * time.Second} {
		if got := w.backoff(n); got != want {
			t.Errorf("backoff(%d) = %s, want %s", n, got, want)
		}
	}
}

// failingConsumer answers every poll with an error at once, as for a topic the
// client may not read.
type failingConsumer struct {
	Consumer
	polls int
}

func (c *failingConsumer) Poll(context.Context) ([]Record, error) {
	c.polls++
	return nil, errors.New("not authorised")
}

func TestWorkerWaitsAfterAPollError(t *testing.T) {
	h := newHarness(t, &fakeIndexer{})
	c := &failingConsumer{Consumer: h.worker.Consumer}
	h.worker.Consumer = c
	ctx, cancel := context.WithCancel(context.Background())
	h.worker.sleep = func(_ context.Context, d time.Duration) error {
		if h.waits = append(h.waits, d); len(h.waits) == 3 {
			cancel()
		}
		return ctx.Err()
	}
	done := make(chan error, 1)
	go func() { done <- h.worker.Run(ctx) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		cancel()
		<-done
		t.Fatalf("%d polls without a wait", c.polls)
	}
	if c.polls != 3 || h.waits[0] < 100*time.Millisecond {
		t.Fatalf("polls %d waits %v", c.polls, h.waits)
	}
}

// oldRecords hands out one batch submitted an hour ago, then nothing.
type oldRecords struct {
	Consumer
	batches [][]Record
	polled  func()
}

func (c *oldRecords) Poll(context.Context) ([]Record, error) {
	c.polled()
	if len(c.batches) == 0 {
		return nil, nil
	}
	recs := c.batches[0]
	c.batches = c.batches[1:]
	return recs, nil
}

func TestWorkerKnowsHowFarBehindItIs(t *testing.T) {
	down := errors.New("connection refused")
	h := newHarness(t, &fakeIndexer{outage: down, results: []error{down, down}, out: IndexOutcome{Revision: 1, Chunks: 1, Embedder: "e"}})
	submittedAt := time.Now().Add(-time.Hour)
	r := h.submit(t, submitted("acme", "doc-1"), func(r *Record) { r.Timestamp = submittedAt })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var during, seen []time.Time
	h.worker.sleep = func(context.Context, time.Duration) error { during = append(during, h.worker.CaughtUp()); return nil }
	h.worker.Consumer = &oldRecords{Consumer: h.worker.Consumer, batches: [][]Record{{r}}, polled: func() {
		if seen = append(seen, h.worker.CaughtUp()); len(seen) == 3 {
			cancel()
		}
	}}
	if err := h.worker.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if len(during) != 2 || !during[0].IsZero() || !during[1].IsZero() {
		t.Fatalf("caught up while waiting for the store: %v", during)
	}
	if !seen[0].IsZero() || !seen[1].Equal(submittedAt) || time.Since(seen[2]) > time.Minute {
		t.Fatalf("caught up to %v, want nothing, %v and now", seen, submittedAt)
	}
}

func TestWorkerBeatsDuringALongWait(t *testing.T) {
	var beats atomic.Int64
	w := &Worker{Heartbeat: func() { beats.Add(1) }, beatEvery: 2 * time.Millisecond}
	if err := w.wait(context.Background(), 50*time.Millisecond); err != nil || beats.Load() < 2 {
		t.Fatalf("%d heartbeats (%v)", beats.Load(), err)
	}
}

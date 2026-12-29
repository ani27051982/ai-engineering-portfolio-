//go:build integration

// Integration tests against Kafka: topic creation, produce and commit,
// redelivery and the worker.
//
// Author: Animesh Kumar Dubey

package events_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/config"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/domain"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/events"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/testenv"
)

func producer(t *testing.T, k config.Kafka) *events.KafkaProducer {
	t.Helper()
	p, err := events.NewKafkaProducer(k, "it")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return p
}

func consumer(t *testing.T, k config.Kafka, group, topic string) *events.KafkaConsumer {
	t.Helper()
	c, err := events.NewKafkaConsumer(k, group, topic)
	if err != nil {
		t.Fatal(err)
	}
	c.PollTimeout = 500 * time.Millisecond
	return c
}

// pollN polls until n records arrived or the timeout passed.
func pollN(t *testing.T, c events.Consumer, n int, timeout time.Duration) []events.Record {
	t.Helper()
	var out []events.Record
	deadline := time.Now().Add(timeout)
	for len(out) < n && time.Now().Before(deadline) {
		recs, err := c.Poll(context.Background())
		if err != nil {
			t.Logf("poll: %v", err)
		}
		out = append(out, recs...)
	}
	return out
}

// readTopic reads a topic from the start without a consumer group.
func readTopic(t *testing.T, k config.Kafka, topic string, n int) []*kgo.Record {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(k.Brokers...), kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.FetchMaxWait(200*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	var out []*kgo.Record
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for len(out) < n && ctx.Err() == nil {
		f := cl.PollFetches(ctx)
		f.EachRecord(func(r *kgo.Record) { out = append(out, r) })
	}
	return out
}

func submitted(t *testing.T, v *events.Validator, tenant, doc string) []byte {
	t.Helper()
	b, err := v.Encode(events.TypeSubmitted, events.Submitted{
		EventID: events.NewEventID(), EventType: events.TypeSubmitted, TenantID: tenant, DocID: doc,
		ContentHash: domain.ContentHash(doc, "body", nil), SubmittedAt: time.Now().UTC(), RequestID: "it-" + doc,
	})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestEnsureTopicsCreatesPartitionsAndIsIdempotent(t *testing.T) {
	k := testenv.Kafka(t)
	cl, err := kgo.NewClient(kgo.SeedBrokers(k.Brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	// A second call finds the topics and succeeds.
	if err := events.EnsureTopics(ctx, cl, 1, events.Topics(k)); err != nil {
		t.Fatal(err)
	}
	details, err := kadm.NewClient(cl).ListTopics(ctx, k.SubmittedTopic(), k.IndexedTopic(), k.DLTTopic())
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]int{k.SubmittedTopic(): 3, k.IndexedTopic(): 3, k.DLTTopic(): 1}
	for topic, n := range want {
		if got := len(details[topic].Partitions); got != n {
			t.Errorf("%s: %d partitions, want %d", topic, got, n)
		}
	}
	cfgs, err := kadm.NewClient(cl).DescribeTopicConfigs(ctx, k.DLTTopic())
	if err != nil {
		t.Fatal(err)
	}
	ret, err := cfgs.On(k.DLTTopic(), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range ret.Configs {
		if c.Key == "retention.ms" && c.MaybeValue() != fmt.Sprint((28*24*time.Hour).Milliseconds()) {
			t.Errorf("DLT retention %s", c.MaybeValue())
		}
	}
}

func TestProduceConsumeCommitRoundTrip(t *testing.T) {
	k := testenv.Kafka(t)
	p := producer(t, k)
	ctx := context.Background()
	partitionOf := map[string]int32{}
	for i := 0; i < 12; i++ {
		key := fmt.Sprintf("acme/doc-%d", i%4)
		rec, err := p.Produce(ctx, events.Record{Topic: k.SubmittedTopic(), Key: []byte(key), Value: []byte(fmt.Sprint(i)),
			Headers: map[string]string{events.HeaderEventType: events.TypeSubmitted, "n": fmt.Sprint(i)}})
		if err != nil {
			t.Fatal(err)
		}
		if prev, ok := partitionOf[key]; ok && prev != rec.Partition {
			t.Fatalf("key %s moved from partition %d to %d", key, prev, rec.Partition)
		}
		partitionOf[key] = rec.Partition
	}
	c := consumer(t, k, k.ConsumerGroup, k.SubmittedTopic())
	recs := pollN(t, c, 12, 20*time.Second)
	if len(recs) != 12 {
		t.Fatalf("consumed %d of 12", len(recs))
	}
	// Order per key is preserved.
	last := map[string]int{}
	for _, r := range recs {
		if r.Headers[events.HeaderEventType] != events.TypeSubmitted || r.Headers["n"] != string(r.Value) {
			t.Fatalf("headers lost: %v", r.Headers)
		}
		var n int
		fmt.Sscan(string(r.Value), &n)
		if prev, ok := last[string(r.Key)]; ok && n < prev {
			t.Fatalf("key %s out of order", r.Key)
		}
		last[string(r.Key)] = n
		if err := c.Commit(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	c.AllowRebalance()
	c.Close()
	// The group resumes after its commits: a new member sees only new records.
	if _, err := p.Produce(ctx, events.Record{Topic: k.SubmittedTopic(), Key: []byte("acme/new"), Value: []byte("new")}); err != nil {
		t.Fatal(err)
	}
	c2 := consumer(t, k, k.ConsumerGroup, k.SubmittedTopic())
	defer c2.Close()
	recs = pollN(t, c2, 1, 20*time.Second)
	if len(recs) != 1 || string(recs[0].Value) != "new" {
		t.Fatalf("after commit got %d records", len(recs))
	}
}

// freezer dials the real broker; once frozen, its answers no longer arrive.
type freezer struct {
	mu     sync.Mutex
	frozen bool
}

type freezableConn struct {
	net.Conn
	f *freezer
}

func (c freezableConn) Read(b []byte) (int, error) {
	for {
		n, err := c.Conn.Read(b)
		c.f.mu.Lock()
		frozen := c.f.frozen
		c.f.mu.Unlock()
		if err != nil || !frozen {
			return n, err
		}
	}
}

func (f *freezer) dial(ctx context.Context, network, host string) (net.Conn, error) {
	c, err := (&net.Dialer{}).DialContext(ctx, network, host)
	return freezableConn{c, f}, err
}

// The client never fails a record that a broker may have written, so a broker that
// took the request and went silent would hold the caller (an HTTP request) for good.
func TestProduceGivesUpOnABrokerThatWentSilent(t *testing.T) {
	k := testenv.Kafka(t)
	k.PublishTimeout = time.Second
	opts, err := events.ClientOpts(k, "it")
	if err != nil {
		t.Fatal(err)
	}
	f := &freezer{}
	cl, err := kgo.NewClient(append(opts, kgo.Dialer(f.dial))...)
	if err != nil {
		t.Fatal(err)
	}
	p := &events.KafkaProducer{Client: cl, Timeout: k.PublishTimeout}
	t.Cleanup(p.Close)
	rec := events.Record{Topic: k.IndexedTopic(), Key: []byte("k"), Value: []byte("v")}
	if _, err := p.Produce(context.Background(), rec); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	f.frozen = true
	f.mu.Unlock()
	done := make(chan error, 1)
	go func() {
		_, err := p.Produce(context.Background(), rec)
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("produced to a silent broker")
		}
	case <-time.After(8 * time.Second):
		t.Fatal("Produce still waits 8 s after a KAFKA_PUBLISH_TIMEOUT of 1 s")
	}
}

func TestUncommittedRecordsAreRedelivered(t *testing.T) {
	k := testenv.Kafka(t)
	p := producer(t, k)
	if _, err := p.Produce(context.Background(), events.Record{Topic: k.SubmittedTopic(), Key: []byte("acme/a"), Value: []byte("a")}); err != nil {
		t.Fatal(err)
	}
	c := consumer(t, k, k.ConsumerGroup, k.SubmittedTopic())
	if recs := pollN(t, c, 1, 20*time.Second); len(recs) != 1 {
		t.Fatalf("first delivery: %d", len(recs))
	}
	c.AllowRebalance()
	c.Close() // "crash" before committing
	c2 := consumer(t, k, k.ConsumerGroup, k.SubmittedTopic())
	defer c2.Close()
	recs := pollN(t, c2, 1, 20*time.Second)
	if len(recs) != 1 || string(recs[0].Value) != "a" {
		t.Fatalf("redelivery: %d", len(recs))
	}
}

// fakeIndexer fails "flaky" once, reports "gone" as permanent and indexes the rest.
type fakeIndexer struct {
	mu      sync.Mutex
	calls   map[string]int
	indexed []string
	failed  []string
}

func (f *fakeIndexer) IndexDocument(_ context.Context, _, docID, _ string) (events.IndexOutcome, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls[docID]++
	switch {
	case docID == "gone":
		return events.IndexOutcome{}, fmt.Errorf("%w: document does not exist", events.ErrPermanent)
	case docID == "flaky" && f.calls[docID] == 1:
		return events.IndexOutcome{}, errors.New("embedding service timeout")
	}
	f.indexed = append(f.indexed, docID)
	return events.IndexOutcome{Revision: int64(len(f.indexed)), Chunks: 2, Embedder: "fake"}, nil
}

func (f *fakeIndexer) Unavailable(context.Context, error) bool { return false }

func (f *fakeIndexer) MarkFailed(_ context.Context, _, docID, _, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failed = append(f.failed, docID)
	return nil
}

func TestWorkerOverKafka(t *testing.T) {
	k := testenv.Kafka(t)
	v, err := events.NewValidator()
	if err != nil {
		t.Fatal(err)
	}
	p := producer(t, k)
	ctx := context.Background()
	for _, doc := range []string{"ok", "flaky", "gone"} {
		if _, err := p.Produce(ctx, events.Record{Topic: k.SubmittedTopic(), Key: []byte("acme/" + doc), Value: submitted(t, v, "acme", doc),
			Headers: events.Headers(events.TypeSubmitted, "acme", "it-"+doc, "it")}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := p.Produce(ctx, events.Record{Topic: k.SubmittedTopic(), Key: []byte("acme/poison"), Value: []byte(`{"not":"an event"`)}); err != nil {
		t.Fatal(err)
	}
	idx := &fakeIndexer{calls: map[string]int{}}
	c := consumer(t, k, k.ConsumerGroup, k.SubmittedTopic())
	w := &events.Worker{
		Consumer: c, Producer: p, Indexer: idx, Validator: v, Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Group: k.ConsumerGroup, IndexedTopic: k.IndexedTopic(), DLTTopic: k.DLTTopic(),
		MaxAttempts: 3, Backoff: 10 * time.Millisecond, MaxBackoff: 50 * time.Millisecond,
	}
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- w.Run(runCtx) }()

	indexed := readTopic(t, k, k.IndexedTopic(), 2)
	dlt := readTopic(t, k, k.DLTTopic(), 2)
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("worker: %v", err)
	}
	c.Close()

	if len(indexed) != 2 {
		t.Fatalf("indexed events: %d", len(indexed))
	}
	for _, r := range indexed {
		if err := v.Validate(events.TypeIndexed, "1", r.Value); err != nil {
			t.Fatalf("document.indexed does not match its schema: %v", err)
		}
		if !strings.HasPrefix(string(r.Key), "acme/") {
			t.Fatalf("indexed key %s", r.Key)
		}
	}
	if len(dlt) != 2 {
		t.Fatalf("dead letters: %d", len(dlt))
	}
	reasons := map[string]map[string]string{}
	for _, r := range dlt {
		h := map[string]string{}
		for _, x := range r.Headers {
			h[x.Key] = string(x.Value)
		}
		reasons[string(r.Key)] = h
	}
	if h := reasons["acme/gone"]; h[events.DLTReason] != "non-retriable" || h[events.DLTAttempts] != "1" ||
		h[events.DLTGroup] != k.ConsumerGroup || h[events.DLTTopic] != k.SubmittedTopic() || h[events.HeaderCorrelationID] != "it-gone" {
		t.Fatalf("gone headers %v", h)
	}
	if h := reasons["acme/poison"]; h[events.DLTReason] != "poison" || h[events.DLTErrorMessage] == "" {
		t.Fatalf("poison headers %v", h)
	}
	if idx.calls["flaky"] != 2 || len(idx.failed) != 1 || idx.failed[0] != "gone" {
		t.Fatalf("calls %v failed %v", idx.calls, idx.failed)
	}
	// Everything was committed: the group has no lag.
	cl, _ := kgo.NewClient(kgo.SeedBrokers(k.Brokers...))
	defer cl.Close()
	lag, err := kadm.NewClient(cl).Lag(ctx, k.ConsumerGroup)
	if err != nil {
		t.Fatal(err)
	}
	if total := lag[k.ConsumerGroup].Lag.Total(); total != 0 {
		t.Fatalf("consumer group lag %d after the worker finished", total)
	}
}

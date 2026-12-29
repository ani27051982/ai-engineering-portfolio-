//go:build integration

// Integration tests for Kafka: produce, consume, commit and resume, and dead
// letter topic headers.
//
// Author: Animesh Kumar Dubey

package stream_test

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/stream"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/testenv"
)

func pollN(t *testing.T, s *stream.KafkaSource, n int) []stream.Record {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var out []stream.Record
	for len(out) < n {
		recs, err := s.Poll(ctx)
		if ctx.Err() != nil {
			t.Fatalf("polled %d of %d records", len(out), n)
		}
		if err != nil {
			t.Logf("poll: %v", err)
		}
		out = append(out, recs...)
	}
	return out
}

func TestProduceConsumeCommitAndResume(t *testing.T) {
	k := testenv.Kafka(t, 3)
	ctx := context.Background()
	prod, err := stream.NewKafkaProducer(k, "it")
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	var recs []stream.Record
	for i := range 30 {
		recs = append(recs, stream.Record{Topic: k.EventsTopic(), Key: []byte(fmt.Sprintf("demo/TCK-%06d", i%7)),
			Value: []byte(fmt.Sprintf(`{"n":%d}`, i)), Headers: map[string]string{stream.HeaderEventType: "cdc.event", stream.HeaderTenant: "demo"}})
	}
	if err := prod.Produce(ctx, recs...); err != nil {
		t.Fatal(err)
	}

	src, err := stream.NewKafkaSource(k, k.ConsumerGroup, []string{k.EventsTopic()})
	if err != nil {
		t.Fatal(err)
	}
	got := pollN(t, src, 30)
	// per key order is the produce order
	last := map[string]int{}
	commit := map[stream.TP]stream.Offset{}
	for _, r := range got {
		var n int
		fmt.Sscanf(string(r.Value), `{"n":%d}`, &n)
		if p, ok := last[string(r.Key)]; ok && n < p {
			t.Fatalf("key %s out of order: %d after %d", r.Key, n, p)
		}
		last[string(r.Key)] = n
		if r.Headers[stream.HeaderEventType] != "cdc.event" {
			t.Fatalf("headers lost: %v", r.Headers)
		}
		// commit only up to the first 5 records of each partition
		if r.Offset < 5 {
			commit[r.TP()] = stream.Offset{Next: r.Offset + 1, Epoch: r.LeaderEpoch}
		}
	}
	if err := src.Commit(ctx, commit); err != nil {
		t.Fatal(err)
	}
	src.Close()

	// a new member resumes at the committed offsets: the rest is redelivered
	want := 0
	for _, o := range commit {
		want += int(o.Next)
	}
	src2, err := stream.NewKafkaSource(k, k.ConsumerGroup, []string{k.EventsTopic()})
	if err != nil {
		t.Fatal(err)
	}
	defer src2.Close()
	again := pollN(t, src2, 30-want)
	for _, r := range again {
		if r.Offset < 5 {
			t.Fatalf("committed record %s[%d]@%d delivered again", r.Topic, r.Partition, r.Offset)
		}
	}

	cl, _ := kgo.NewClient(kgo.SeedBrokers(k.Brokers...))
	defer cl.Close()
	offs, err := kadm.NewClient(cl).FetchOffsets(ctx, k.ConsumerGroup)
	if err != nil {
		t.Fatal(err)
	}
	for tp, o := range commit {
		got, ok := offs.Lookup(tp.Topic, tp.Partition)
		if !ok || got.At != o.Next {
			t.Fatalf("committed offset of %v is %v, want %d", tp, got, o.Next)
		}
	}
}

func TestDeadLetterTopicKeepsHeaders(t *testing.T) {
	k := testenv.Kafka(t, 2)
	ctx := context.Background()
	prod, err := stream.NewKafkaProducer(k, "it")
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	h := map[string]string{stream.DLTReason: "poison", stream.DLTStage: "decode", stream.DLTOffset: "42", stream.DLTTopic: k.EventsTopic()}
	if err := prod.Produce(ctx, stream.Record{Topic: k.DLTTopic(), Key: []byte("demo/TCK-1"), Value: []byte("{"), Headers: h}); err != nil {
		t.Fatal(err)
	}
	src, err := stream.NewKafkaSource(k, k.ConsumerGroup+"-dlt", []string{k.DLTTopic()})
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	r := pollN(t, src, 1)[0]
	for name, v := range h {
		if r.Headers[name] != v {
			t.Fatalf("header %s = %q, want %q", name, r.Headers[name], v)
		}
	}
}

func TestRecordsNearTheBrokersLimit(t *testing.T) {
	k := testenv.Kafka(t, 2)
	ctx := context.Background()
	big, tooBig := make([]byte, 1_040_000), make([]byte, 1_048_000)
	_, _ = rand.Read(big) // does not compress
	_, _ = rand.Read(tooBig)
	for _, codec := range []string{"lz4", "gzip", "none", "snappy", "zstd"} {
		k.Compression = codec
		prod, err := stream.NewKafkaProducer(k, "it-"+codec)
		if err != nil {
			t.Fatal(err)
		}
		// an upstream producer can write this record, so its dead letter must fit too
		if err := prod.Produce(ctx, stream.Record{Topic: k.DLTTopic(), Key: []byte("demo/TCK-1"), Value: big,
			Headers: map[string]string{stream.DLTReason: "poison"}}); err != nil {
			t.Errorf("%s: 1,040,000 bytes: %v", codec, err)
		}
		err = prod.Produce(ctx, stream.Record{Topic: k.DLTTopic(), Key: []byte("demo/TCK-2"), Value: tooBig},
			stream.Record{Topic: k.UpdatedTopic(), Key: []byte("demo/TCK-2"), Value: []byte("{}")})
		if !errors.Is(err, stream.ErrTooLarge) {
			t.Errorf("%s: 1,048,000 bytes: %v, want ErrTooLarge", codec, err)
		}
		prod.Close()
	}
}

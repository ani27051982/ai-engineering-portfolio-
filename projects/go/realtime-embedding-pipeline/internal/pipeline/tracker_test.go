// Tests for the offset tracker: commit positions, refused offsets, revokes and
// abandoned records.
//
// Author: Animesh Kumar Dubey

package pipeline

import (
	"context"
	"testing"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/stream"
)

func rec(p int32, off int64) stream.Record {
	return stream.Record{Topic: "t", Partition: p, Offset: off, LeaderEpoch: 3}
}

func TestCommitStopsAtTheFirstUnfinishedOffset(t *testing.T) {
	tr := newTracker()
	for off := int64(10); off < 15; off++ {
		if !tr.add(rec(0, off)) {
			t.Fatalf("offset %d refused", off)
		}
	}
	tr.done(rec(0, 12))
	tr.done(rec(0, 13))
	if c := tr.committable(); len(c) != 0 {
		t.Fatalf("committable before 10 finished: %v", c)
	}
	tr.done(rec(0, 10))
	c := tr.committable()
	if got := c[stream.TP{Topic: "t", Partition: 0}]; got.Next != 11 || got.Epoch != 3 {
		t.Fatalf("got %+v, want next 11", got)
	}
	tr.committed(c)
	if c := tr.committable(); len(c) != 0 {
		t.Fatalf("unchanged position offered again: %v", c)
	}
	tr.done(rec(0, 11))
	if got := tr.committable()[stream.TP{Topic: "t", Partition: 0}].Next; got != 14 {
		t.Fatalf("next %d, want 14 (10..13 done)", got)
	}
	if n := tr.inFlight(); n != 1 {
		t.Fatalf("in flight %d", n)
	}
}

func TestOldOrRepeatedOffsetsAreRefused(t *testing.T) {
	tr := newTracker()
	tr.add(rec(1, 5))
	if tr.add(rec(1, 5)) || tr.add(rec(1, 4)) {
		t.Fatal("a repeated or older offset was tracked twice")
	}
	tr.done(rec(1, 5))
	tr.done(rec(1, 5)) // idempotent
	if n := tr.inFlight(); n != 0 {
		t.Fatalf("in flight %d", n)
	}
}

func TestRevokedPartitionsRefuseRecordsAndAbandonedOnesBlockTheCommit(t *testing.T) {
	tr := newTracker()
	tp := stream.TP{Topic: "t", Partition: 2}
	for off := int64(0); off < 4; off++ {
		tr.add(rec(2, off))
	}
	tr.done(rec(2, 0))
	tr.revoke([]stream.TP{tp})
	if tr.add(rec(2, 4)) {
		t.Fatal("record of a revoked partition accepted")
	}
	tr.abandon(rec(2, 1))
	tr.done(rec(2, 2)) // finished after an abandoned one: the commit must not pass offset 1
	tr.abandon(rec(2, 3))
	if !tr.waitIdle(context.Background(), time.Second, tp) {
		t.Fatal("abandoned records still count as in flight")
	}
	if got := tr.committable(tp)[tp].Next; got != 1 {
		t.Fatalf("commit %d, want 1", got)
	}
	tr.forget([]stream.TP{tp})
	tr.assign([]stream.TP{tp})
	again := []stream.Record{rec(2, 1)}
	tr.stamp(again)
	if !tr.add(again[0]) {
		t.Fatal("reassigned partition refuses the redelivery from the committed offset")
	}
}

func TestEmptyRevokeDoesNotWaitForOtherPartitions(t *testing.T) {
	p := New(Config{DrainTimeout: 5 * time.Second}, Deps{})
	p.tr.add(rec(0, 0)) // in flight, never finished
	start := time.Now()
	p.onRevoked(context.Background(), nil)
	if time.Since(start) > 100*time.Millisecond {
		t.Fatal("an empty revoke waited for unrelated in-flight records")
	}
	if p.tr.isRevoked(rec(0, 0)) {
		t.Fatal("an empty revoke revoked a partition")
	}
}

func TestLeftoversOfAnEarlierAssignmentAreNotTakenForTheNewOne(t *testing.T) {
	tr := newTracker()
	tp := stream.TP{Topic: "t", Partition: 4}
	poll := []stream.Record{rec(4, 0), rec(4, 1), rec(4, 2)}
	tr.stamp(poll)
	tr.add(poll[0]) // in the stages when the partition is taken away
	tr.revoke([]stream.TP{tp})
	tr.forget([]stream.TP{tp})
	tr.assign([]stream.TP{tp}) // and given back while the same poll is still being handed out
	if tr.add(poll[1]) {
		t.Fatal("a leftover of the old assignment was accepted: the redelivered offsets 0 and 1 would be refused")
	}
	if !tr.isRevoked(poll[0]) {
		t.Fatal("the old copy still counts as current")
	}
	again := []stream.Record{rec(4, 0), rec(4, 1), rec(4, 2)}
	tr.stamp(again)
	for _, r := range again {
		if !tr.add(r) {
			t.Fatalf("redelivered offset %d refused", r.Offset)
		}
	}
	tr.done(poll[0]) // the old copy finishing says nothing about the new one
	if c := tr.committable(); len(c) != 0 {
		t.Fatalf("committable %v", c)
	}
	for _, r := range again {
		tr.done(r)
	}
	if got := tr.committable()[tp].Next; got != 3 {
		t.Fatalf("next %d, want 3", got)
	}
}

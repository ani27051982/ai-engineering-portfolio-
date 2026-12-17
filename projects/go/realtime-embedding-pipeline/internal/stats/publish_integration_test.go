//go:build integration

// Integration test that stats snapshots published to Redis by several processes
// merge.
//
// Author: Animesh Kumar Dubey

package stats

import (
	"context"
	"testing"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/testenv"
)

func TestPublishedSnapshotsMergeAcrossProcesses(t *testing.T) {
	c, prefix := testenv.Redis(t)
	ctx := context.Background()
	for i, id := range []string{"pipeline-a", "pipeline-b"} {
		col := NewCollector(id)
		col.Add(Upserted, int64(10*(i+1)))
		col.ObserveLag(time.Duration(i+1) * 100 * time.Millisecond)
		col.Finished(10 * (i + 1))
		p := &Publisher{Client: c, Prefix: prefix, Collector: col, TTL: time.Minute}
		if err := p.PublishOnce(ctx); err != nil {
			t.Fatal(err)
		}
	}
	snaps, err := ReadRedis(ctx, c, prefix, 30*time.Second, time.Now())
	if err != nil || len(snaps) != 2 {
		t.Fatalf("%d snapshots (%v)", len(snaps), err)
	}
	agg := Merge(snaps, time.Now())
	if agg.Instances != 2 || agg.Counters[Upserted] != 30 || agg.Lag.Count != 2 {
		t.Fatalf("aggregate %+v", agg)
	}
	// a process that stopped publishing drops out
	snaps, _ = ReadRedis(ctx, c, prefix, 30*time.Second, time.Now().Add(time.Minute))
	if len(snaps) != 0 {
		t.Fatalf("stale snapshots kept: %d", len(snaps))
	}
}

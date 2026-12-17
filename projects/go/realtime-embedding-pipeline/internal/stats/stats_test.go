// Tests for pipeline stats: histogram quantile accuracy and merging instance
// snapshots.
//
// Author: Animesh Kumar Dubey

package stats

import (
	"math"
	"testing"
	"time"
)

func TestHistogramQuantilesWithinBucketError(t *testing.T) {
	var h Histogram
	for i := 1; i <= 1000; i++ {
		h.Observe(float64(i))
	}
	s := h.Summarize()
	for _, c := range []struct{ got, want float64 }{{s.P50MS, 500}, {s.P95MS, 950}, {s.P99MS, 990}} {
		if math.Abs(c.got-c.want)/c.want > 0.08 {
			t.Errorf("quantile %v, want about %v", c.got, c.want)
		}
	}
	if s.Count != 1000 || s.MaxMS < 990 {
		t.Fatalf("%+v", s)
	}
	var empty Histogram
	if empty.Summarize().P50MS != 0 {
		t.Fatal("empty histogram")
	}
}

func TestMergeAddsInstances(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	mk := func(id string, lagMS float64, n int64) Snapshot {
		c := NewCollector(id)
		c.Now = func() time.Time { return now.Add(-5 * time.Second) }
		c.started = now.Add(-100 * time.Second)
		c.Add(Upserted, n)
		c.Add(EnrichLLM, 9)
		c.Add(EnrichFallback, 1)
		c.Add(EmbedCacheHit, 3)
		c.Add(EmbedCacheMiss, 1)
		c.ObserveLag(time.Duration(lagMS * float64(time.Millisecond)))
		c.ObserveStage(StageWrite, time.Millisecond)
		c.Finished(int(n))
		return c.Snapshot()
	}
	a := Merge([]Snapshot{mk("a", 10, 20), mk("b", 1000, 40)}, now)
	if a.Instances != 2 || a.Counters[Upserted] != 60 || a.Lag.Count != 2 || a.Lag.MaxMS < 900 {
		t.Fatalf("%+v", a)
	}
	if a.Throughput.Last10s != 6 || a.Throughput.Last60s != 1 || a.Throughput.SinceStart != 0.6 {
		t.Fatalf("throughput %+v", a.Throughput)
	}
	if a.EnrichmentFailureRate != 0.1 || a.EmbedCacheHitRate != 0.75 || a.Stages[StageWrite].Count != 2 {
		t.Fatalf("rates %v %v", a.EnrichmentFailureRate, a.EmbedCacheHitRate)
	}
	if len(a.Series) != 120 {
		t.Fatalf("series %d", len(a.Series))
	}
}

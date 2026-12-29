// Author: Animesh Kumar Dubey

// Package stats measures the pipeline's freshness and throughput in a form
// that can be merged across replicas: log-bucketed histograms (event to
// searchable lag, stage latencies) that add up bucket by bucket, outcome
// counters, and a per-second throughput series. Each pipeline process
// publishes a snapshot (to Redis, see Publisher); the API merges all live
// snapshots into the percentiles that /v1/stats and the dashboard show.
package stats

import (
	"math"
	"sort"
	"sync"
	"time"
)

// Histogram bounds: bucket i holds values in (lo*f^(i-1), lo*f^i] milliseconds,
// from 0.1 ms to about 1.4 hours. A bucket is 15% wide and a percentile is its
// upper bound, so a percentile can read up to 15% high.
const (
	histLo      = 0.1
	histFactor  = 1.15
	histBuckets = 128
)

var histBounds = func() []float64 {
	b := make([]float64, histBuckets)
	v := histLo
	for i := range b {
		b[i] = v
		v *= histFactor
	}
	return b
}()

// Histogram counts observations (milliseconds) in log buckets. The zero value is ready to use.
type Histogram struct {
	Counts []uint64 `json:"counts"`
	Count  uint64   `json:"count"`
	SumMS  float64  `json:"sum_ms"`
	MaxMS  float64  `json:"max_ms"`
}

// Observe adds one value in milliseconds.
func (h *Histogram) Observe(ms float64) {
	if h.Counts == nil {
		h.Counts = make([]uint64, histBuckets)
	}
	if ms < 0 {
		ms = 0
	}
	i := sort.SearchFloat64s(histBounds, ms)
	if i >= histBuckets {
		i = histBuckets - 1
	}
	h.Counts[i]++
	h.Count++
	h.SumMS += ms
	h.MaxMS = math.Max(h.MaxMS, ms)
}

// Merge adds o into h.
func (h *Histogram) Merge(o Histogram) {
	if len(o.Counts) == 0 {
		return
	}
	if h.Counts == nil {
		h.Counts = make([]uint64, histBuckets)
	}
	for i, c := range o.Counts {
		if i < histBuckets {
			h.Counts[i] += c
		}
	}
	h.Count += o.Count
	h.SumMS += o.SumMS
	h.MaxMS = math.Max(h.MaxMS, o.MaxMS)
}

// Quantile returns the q-quantile (0..1) in milliseconds: the upper bound of
// the bucket holding it, capped at the maximum seen. 0 when empty.
func (h Histogram) Quantile(q float64) float64 {
	if h.Count == 0 {
		return 0
	}
	rank := uint64(math.Ceil(q * float64(h.Count)))
	rank = max(rank, 1)
	var seen uint64
	for i, c := range h.Counts {
		seen += c
		if seen >= rank {
			return math.Min(histBounds[i], h.MaxMS)
		}
	}
	return h.MaxMS
}

// Mean returns the mean in milliseconds.
func (h Histogram) Mean() float64 {
	if h.Count == 0 {
		return 0
	}
	return h.SumMS / float64(h.Count)
}

// Summary is the percentiles of a histogram.
type Summary struct {
	Count  uint64  `json:"count"`
	P50MS  float64 `json:"p50_ms"`
	P95MS  float64 `json:"p95_ms"`
	P99MS  float64 `json:"p99_ms"`
	MeanMS float64 `json:"mean_ms"`
	MaxMS  float64 `json:"max_ms"`
}

// Summarize computes the usual percentiles.
func (h Histogram) Summarize() Summary {
	r := func(x float64) float64 { return math.Round(x*100) / 100 }
	return Summary{Count: h.Count, P50MS: r(h.Quantile(0.5)), P95MS: r(h.Quantile(0.95)), P99MS: r(h.Quantile(0.99)),
		MeanMS: r(h.Mean()), MaxMS: r(h.MaxMS)}
}

// Outcome counter names.
const (
	Received         = "received"
	Upserted         = "upserted"
	Deleted          = "deleted"
	SkippedDuplicate = "skipped_duplicate"
	SkippedStale     = "skipped_stale"
	StaleAtStore     = "stale_at_store"
	DeadLettered     = "dead_lettered"
	Poison           = "poison"
	EnrichLLM        = "enrich_llm"
	EnrichStandIn    = "enrich_standin"
	EnrichFallback   = "enrich_fallback"
	EmbedCacheHit    = "embed_cache_hit"
	EmbedCacheMiss   = "embed_cache_miss"
	EmbedCalls       = "embed_calls"
	Retries          = "retries"
	Commits          = "commits"
)

// Stage names for latency histograms.
const (
	StageEnrich = "enrich"
	StageEmbed  = "embed"
	StageWrite  = "write"
	StageTotal  = "total"
)

const seriesSeconds = 120

// Collector is the live state of one pipeline process.
type Collector struct {
	ID  string
	Now func() time.Time

	mu       sync.Mutex
	started  time.Time
	counters map[string]int64
	lag      Histogram
	stages   map[string]*Histogram
	series   [seriesSeconds]int64 // records finished per second, ring
	seriesAt [seriesSeconds]int64 // unix second of each slot
	inflight int64
}

// NewCollector returns a collector for process id.
func NewCollector(id string) *Collector {
	c := &Collector{ID: id, Now: time.Now, counters: map[string]int64{}, stages: map[string]*Histogram{}}
	c.started = c.Now()
	return c
}

// Add increments a counter.
func (c *Collector) Add(name string, n int64) {
	c.mu.Lock()
	c.counters[name] += n
	c.mu.Unlock()
}

// Get returns a counter.
func (c *Collector) Get(name string) int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.counters[name]
}

// ObserveLag records the event-to-searchable lag of one applied record.
func (c *Collector) ObserveLag(d time.Duration) {
	c.mu.Lock()
	c.lag.Observe(float64(d) / float64(time.Millisecond))
	c.mu.Unlock()
}

// ObserveStage records the latency of one stage call.
func (c *Collector) ObserveStage(stage string, d time.Duration) {
	c.mu.Lock()
	h := c.stages[stage]
	if h == nil {
		h = &Histogram{}
		c.stages[stage] = h
	}
	h.Observe(float64(d) / float64(time.Millisecond))
	c.mu.Unlock()
}

// Finished counts n records that left the pipeline (indexed, skipped or dead-lettered).
func (c *Collector) Finished(n int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	sec := c.Now().Unix()
	i := sec % seriesSeconds
	if c.seriesAt[i] != sec {
		c.seriesAt[i] = sec
		c.series[i] = 0
	}
	c.series[i] += int64(n)
}

// SetInFlight records how many records are between poll and commit.
func (c *Collector) SetInFlight(n int64) {
	c.mu.Lock()
	c.inflight = n
	c.mu.Unlock()
}

// Point is one second of the throughput series.
type Point struct {
	T     int64 `json:"t"` // unix seconds
	Count int64 `json:"count"`
}

// Snapshot is the mergeable state of one process.
type Snapshot struct {
	ID        string               `json:"id"`
	StartedAt time.Time            `json:"started_at"`
	At        time.Time            `json:"at"`
	Counters  map[string]int64     `json:"counters"`
	Lag       Histogram            `json:"lag"`
	Stages    map[string]Histogram `json:"stages"`
	Series    []Point              `json:"series"`
	InFlight  int64                `json:"in_flight"`
}

// Snapshot copies the current state; the series covers the last 120 seconds.
func (c *Collector) Snapshot() Snapshot {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.Now()
	s := Snapshot{ID: c.ID, StartedAt: c.started, At: now, Counters: map[string]int64{}, Stages: map[string]Histogram{},
		InFlight: c.inflight}
	for k, v := range c.counters {
		s.Counters[k] = v
	}
	s.Lag = cloneHist(c.lag)
	for k, h := range c.stages {
		s.Stages[k] = cloneHist(*h)
	}
	cur := now.Unix()
	for sec := cur - seriesSeconds + 1; sec <= cur; sec++ {
		i := ((sec % seriesSeconds) + seriesSeconds) % seriesSeconds
		var n int64
		if c.seriesAt[i] == sec {
			n = c.series[i]
		}
		s.Series = append(s.Series, Point{T: sec, Count: n})
	}
	return s
}

func cloneHist(h Histogram) Histogram {
	h.Counts = append([]uint64(nil), h.Counts...)
	return h
}

// Aggregate is the merged view of every live pipeline process.
type Aggregate struct {
	Instances  int                `json:"instances"`
	At         time.Time          `json:"at"`
	Counters   map[string]int64   `json:"counters"`
	Lag        Summary            `json:"lag"`
	Stages     map[string]Summary `json:"stages"`
	Throughput Throughput         `json:"throughput"`
	Series     []Point            `json:"series"`
	InFlight   int64              `json:"in_flight"`
	// EnrichmentFailureRate is fallbacks / (llm + fallback): the share of
	// model enrichments that failed and used the stand-in.
	EnrichmentFailureRate float64 `json:"enrichment_failure_rate"`
	EmbedCacheHitRate     float64 `json:"embed_cache_hit_rate"`
}

// Throughput is records finished per second over recent windows.
type Throughput struct {
	Last10s float64 `json:"last_10s"`
	Last60s float64 `json:"last_60s"`
	// SinceStart is total finished records over the oldest process uptime.
	SinceStart float64 `json:"since_start"`
}

// Merge combines snapshots. now anchors the throughput windows.
func Merge(snaps []Snapshot, now time.Time) Aggregate {
	a := Aggregate{Instances: len(snaps), At: now, Counters: map[string]int64{}, Stages: map[string]Summary{}}
	var lag Histogram
	stages := map[string]*Histogram{}
	bySec := map[int64]int64{}
	oldest := now
	for _, s := range snaps {
		for k, v := range s.Counters {
			a.Counters[k] += v
		}
		lag.Merge(s.Lag)
		for k, h := range s.Stages {
			if stages[k] == nil {
				stages[k] = &Histogram{}
			}
			stages[k].Merge(h)
		}
		for _, p := range s.Series {
			bySec[p.T] += p.Count
		}
		a.InFlight += s.InFlight
		if s.StartedAt.Before(oldest) {
			oldest = s.StartedAt
		}
	}
	a.Lag = lag.Summarize()
	for k, h := range stages {
		a.Stages[k] = h.Summarize()
	}
	cur := now.Unix()
	var w10, w60 int64
	for sec := cur - seriesSeconds + 1; sec <= cur; sec++ {
		n := bySec[sec]
		a.Series = append(a.Series, Point{T: sec, Count: n})
		// the current second is still filling: windows end at the previous one
		if sec < cur && sec >= cur-10 {
			w10 += n
		}
		if sec < cur && sec >= cur-60 {
			w60 += n
		}
	}
	a.Throughput.Last10s = round2(float64(w10) / 10)
	a.Throughput.Last60s = round2(float64(w60) / 60)
	finished := a.Counters[Upserted] + a.Counters[Deleted] + a.Counters[SkippedDuplicate] + a.Counters[SkippedStale] +
		a.Counters[StaleAtStore] + a.Counters[DeadLettered]
	if up := now.Sub(oldest).Seconds(); up > 0 && len(snaps) > 0 {
		a.Throughput.SinceStart = round2(float64(finished) / up)
	}
	if d := a.Counters[EnrichLLM] + a.Counters[EnrichFallback]; d > 0 {
		a.EnrichmentFailureRate = round4(float64(a.Counters[EnrichFallback]) / float64(d))
	}
	if d := a.Counters[EmbedCacheHit] + a.Counters[EmbedCacheMiss]; d > 0 {
		a.EmbedCacheHitRate = round4(float64(a.Counters[EmbedCacheHit]) / float64(d))
	}
	return a
}

func round2(x float64) float64 { return math.Round(x*100) / 100 }
func round4(x float64) float64 { return math.Round(x*10000) / 10000 }

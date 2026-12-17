// Author: Animesh Kumar Dubey

// Package pipeline keeps the semantic index fresh from the change-event
// stream. Records flow through stages connected by bounded channels:
//
//	poll -> decode+validate -> dedup/ordering -> enrich (ordered, concurrent)
//	     -> chunk -> embed (batched, cached, rate limited) -> write+publish
//
// Partitions are spread over lanes (partition mod lanes); each lane is its own
// chain of stages, so partitions are processed concurrently while every
// record of a partition passes every stage in offset order. A full channel
// blocks the stage before it, back to the poll loop, which then stops
// polling: backpressure reaches the broker. Offsets are committed only up to
// the end of the contiguous run of records whose index write (or dead letter)
// is done. On shutdown the poll loop stops, the stages drain, and the last
// positions are committed.
package pipeline

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/chunk"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/dedup"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/domain"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/embcache"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/embed"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/enrich"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/metrics"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/retry"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/schema"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/stats"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/store"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/stream"
)

// Config tunes the pipeline.
type Config struct {
	Group        string
	UpdatedTopic string
	DLTTopic     string
	Producer     string // value of the producer header

	Lanes             int
	StageBuffer       int
	EnrichConcurrency int
	EmbedBatchSize    int
	EmbedLinger       time.Duration
	SinkBatch         int
	CommitInterval    time.Duration
	DrainTimeout      time.Duration
	Retry             retry.Policy
	Chunker           chunk.Chunker
}

// Deps are the pipeline's collaborators.
type Deps struct {
	Source    stream.Source
	Producer  stream.Producer
	Store     store.Store
	Validator *schema.Validator
	Enricher  enrich.Guarded
	Embedder  embed.Embedder
	Cache     embcache.Cache
	Dedup     dedup.Window
	Stats     *stats.Collector
	Metrics   *metrics.Metrics // optional
	Log       *slog.Logger
	Now       func() time.Time
}

// Pipeline is one consumer group member.
type Pipeline struct {
	cfg   Config
	d     Deps
	tr    *tracker
	lanes []*laneState

	finished atomic.Int64
	lastLoop atomic.Int64 // unix nanos of the last poll loop pass
	closing  atomic.Bool
}

// New builds a pipeline. Zero values in cfg take sensible defaults.
func New(cfg Config, d Deps) *Pipeline {
	cfg.Lanes = max(cfg.Lanes, 1)
	cfg.StageBuffer = max(cfg.StageBuffer, 1)
	cfg.EnrichConcurrency = max(cfg.EnrichConcurrency, 1)
	cfg.EmbedBatchSize = max(cfg.EmbedBatchSize, 1)
	cfg.SinkBatch = max(cfg.SinkBatch, 1)
	if cfg.EmbedLinger <= 0 {
		cfg.EmbedLinger = 10 * time.Millisecond
	}
	if cfg.CommitInterval <= 0 {
		cfg.CommitInterval = time.Second
	}
	if cfg.DrainTimeout <= 0 {
		cfg.DrainTimeout = 30 * time.Second
	}
	if cfg.Chunker.MaxTokens == 0 {
		cfg.Chunker = chunk.Chunker{MaxTokens: 120, Overlap: 20}
	}
	if cfg.Producer == "" {
		cfg.Producer = "embedpipe-pipeline"
	}
	if d.Now == nil {
		d.Now = time.Now
	}
	if d.Log == nil {
		d.Log = slog.New(slog.DiscardHandler)
	}
	if d.Stats == nil {
		d.Stats = stats.NewCollector("pipeline")
	}
	if d.Cache == nil {
		d.Cache = embcache.NewMemory(0)
	}
	if d.Dedup == nil {
		d.Dedup = dedup.NewMemory(time.Hour)
	}
	p := &Pipeline{cfg: cfg, d: d, tr: newTracker()}
	for range cfg.Lanes {
		p.lanes = append(p.lanes, newLaneState())
	}
	p.lastLoop.Store(time.Now().UnixNano())
	return p
}

// Finished is the number of records that left the pipeline (written,
// skipped or dead-lettered) since it started.
func (p *Pipeline) Finished() int64 { return p.finished.Load() }

// Healthy reports whether the poll loop ran within maxAge.
func (p *Pipeline) Healthy(maxAge time.Duration) bool {
	return time.Since(time.Unix(0, p.lastLoop.Load())) <= maxAge
}

// failure is why a record goes to the dead-letter topic.
type failure struct {
	stage    string
	reason   string // poison, non-retriable, max-attempts, panic
	err      error
	attempts int
}

// item is one record on its way through the stages.
type item struct {
	rec   stream.Record
	start time.Time
	env   domain.Envelope

	skip string // stats.SkippedDuplicate, stats.SkippedStale, stats.StaleAtStore or skipRevoked
	fail *failure

	title, body string // redacted
	enr         domain.Enrichment
	chunks      []domain.Chunk
	texts       []string
	hash        string
	vectors     [][]float32
}

// skipRevoked marks a record of a partition given up in a rebalance: it is
// dropped unfinished and the next owner reads it again from the committed offset.
const skipRevoked = "revoked"

func (it *item) terminal() bool { return it.skip != "" || it.fail != nil }

func (it *item) needsEmbedding() bool {
	return !it.terminal() && it.env.Op != domain.OpDelete && len(it.texts) > 0
}

// Run consumes until ctx is cancelled, then drains and commits. It returns an
// error only when the pipeline cannot continue (the store or the broker stayed
// unavailable through every retry); the caller should exit so that the
// uncommitted records are delivered again to a fresh process.
func (p *Pipeline) Run(ctx context.Context) error {
	dispatchCtx, stopDispatch := context.WithCancel(ctx)
	defer stopDispatch()
	workCtx, cancelWork := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelWork()

	var fatalOnce sync.Once
	var fatalErr error
	fatal := func(err error) {
		fatalOnce.Do(func() {
			fatalErr = err
			p.d.Log.Error("pipeline stopping: a record cannot be finished", "err", err)
			stopDispatch()
			cancelWork()
		})
	}

	inputs := make([]chan *item, p.cfg.Lanes)
	var lanes sync.WaitGroup
	for i := range inputs {
		inputs[i] = make(chan *item, p.cfg.StageBuffer)
		lanes.Add(1)
		go func() {
			defer lanes.Done()
			p.runLane(workCtx, p.lanes[i], inputs[i], fatal)
		}()
	}

	p.d.Source.OnRebalance(p.onAssigned, p.onRevoked)

	commitCtx, stopCommits := context.WithCancel(context.WithoutCancel(ctx))
	commitsDone := make(chan struct{})
	go func() {
		defer close(commitsDone)
		t := time.NewTicker(p.cfg.CommitInterval)
		defer t.Stop()
		for {
			select {
			case <-commitCtx.Done():
				return
			case <-t.C:
				p.commit(commitCtx)
			}
		}
	}()

	p.dispatch(dispatchCtx, inputs)

	// drain: no more input; let what is in the stages finish
	for _, in := range inputs {
		close(in)
	}
	drained := make(chan struct{})
	go func() { lanes.Wait(); close(drained) }()
	select {
	case <-drained:
	case <-time.After(p.cfg.DrainTimeout):
		p.d.Log.Warn("drain timed out; unfinished records stay uncommitted and will be redelivered",
			"in_flight", p.tr.inFlight())
		cancelWork()
		<-drained
	}
	stopCommits()
	<-commitsDone
	fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	p.commit(fctx)
	p.closing.Store(true)
	p.d.Log.Info("pipeline drained", "finished", p.Finished(), "in_flight", p.tr.inFlight())
	return fatalErr
}

// dispatch is the poll loop: it registers each record with the tracker and
// hands it to its partition's lane, blocking while the lane is full.
func (p *Pipeline) dispatch(ctx context.Context, inputs []chan *item) {
	for {
		p.lastLoop.Store(time.Now().UnixNano())
		p.d.Stats.SetInFlight(int64(p.tr.inFlight()))
		recs, err := p.d.Source.Poll(ctx)
		if ctx.Err() != nil || errors.Is(err, stream.ErrClosed) {
			return
		}
		if err != nil {
			p.d.Log.Warn("poll error", "err", err)
			if len(recs) == 0 {
				_ = retry.Sleep(ctx, 500*time.Millisecond)
				continue
			}
		}
		for _, r := range recs {
			if !p.tr.add(r) {
				continue // a revoked partition: the next owner reads it from the committed offset
			}
			p.d.Stats.Add(stats.Received, 1)
			it := &item{rec: r, start: p.d.Now()}
			select {
			case inputs[int(r.Partition)%len(inputs)] <- it:
			case <-ctx.Done():
				return
			}
		}
	}
}

func (p *Pipeline) commit(ctx context.Context, tps ...stream.TP) {
	offs := p.tr.committable(tps...)
	if p.d.Metrics != nil {
		p.d.Metrics.InFlight.Set(float64(p.tr.inFlight()))
	}
	if len(offs) == 0 {
		return
	}
	if err := p.d.Source.Commit(ctx, offs); err != nil {
		p.d.Log.Warn("offset commit failed; the records after the last commit will be redelivered", "err", err)
		if p.d.Metrics != nil {
			p.d.Metrics.Commits.WithLabelValues("error").Inc()
		}
		return
	}
	p.tr.committed(offs)
	p.d.Stats.Add(stats.Commits, 1)
	if p.d.Metrics != nil {
		p.d.Metrics.Commits.WithLabelValues("ok").Inc()
	}
}

func (p *Pipeline) onAssigned(_ context.Context, tps []stream.TP) {
	if len(tps) == 0 {
		return
	}
	p.tr.assign(tps)
	p.d.Log.Info("partitions assigned", "partitions", tpString(tps))
}

// onRevoked runs inside the consumer's rebalance: it stops accepting the
// partitions' records, waits for those in the stages to finish, commits them,
// and only then lets the partitions go.
func (p *Pipeline) onRevoked(ctx context.Context, tps []stream.TP) {
	if len(tps) == 0 {
		// a cooperative rebalance that takes nothing from this member: an
		// empty list must not wait for (or commit) every partition
		return
	}
	p.tr.revoke(tps)
	if !p.closing.Load() {
		if !p.tr.waitIdle(ctx, p.cfg.DrainTimeout, tps...) {
			p.d.Log.Warn("revoked partitions did not drain in time; their unfinished records will be redelivered",
				"partitions", tpString(tps))
		}
	}
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	p.commit(cctx, tps...)
	cancel()
	p.tr.forget(tps)
	parts := map[int32]bool{}
	for _, tp := range tps {
		parts[tp.Partition] = true
	}
	for _, l := range p.lanes {
		l.forgetPartitions(parts)
	}
	p.d.Log.Info("partitions revoked", "partitions", tpString(tps))
}

func tpString(tps []stream.TP) string {
	var b strings.Builder
	for i, tp := range tps {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "%s[%d]", tp.Topic, tp.Partition)
	}
	return b.String()
}

// runLane wires one lane's stages and runs its sink in this goroutine.
func (p *Pipeline) runLane(ctx context.Context, ls *laneState, in <-chan *item, fatal func(error)) {
	decoded := p.stage(ctx, in, "decode", p.decode)
	fresh := p.stage(ctx, decoded, "dedup", func(ctx context.Context, it *item) { p.dedup(ctx, ls, it) })
	enriched := p.orderedStage(ctx, fresh, p.cfg.EnrichConcurrency, "enrich", p.enrich)
	chunked := p.stage(ctx, enriched, "chunk", p.chunk)
	embedded := p.embedStage(ctx, chunked)
	p.sink(ctx, embedded, fatal)
}

// safely runs fn and turns a panic into a dead letter for the record: one
// poison record must not take the process down.
func (p *Pipeline) safely(stage string, it *item, fn func()) {
	defer func() {
		if r := recover(); r != nil {
			p.d.Log.Error("panic while processing a record", "stage", stage, "panic", r, "stack", string(debug.Stack()))
			it.fail = &failure{stage: stage, reason: "panic", err: fmt.Errorf("panic: %v", r), attempts: 1}
		}
	}()
	fn()
}

// stage runs fn on every non-terminal item, in order, one at a time.
func (p *Pipeline) stage(ctx context.Context, in <-chan *item, name string, fn func(context.Context, *item)) <-chan *item {
	out := make(chan *item, p.cfg.StageBuffer)
	go func() {
		defer close(out)
		for it := range in {
			p.checkRevoked(it)
			if !it.terminal() {
				p.safely(name, it, func() { fn(ctx, it) })
			}
			select {
			case out <- it:
			case <-ctx.Done():
				return
			}
		}
	}()
	return out
}

// orderedStage runs fn on up to workers items at once and emits them in input order.
func (p *Pipeline) orderedStage(ctx context.Context, in <-chan *item, workers int, name string, fn func(context.Context, *item)) <-chan *item {
	out := make(chan *item, p.cfg.StageBuffer)
	futures := make(chan chan *item, workers)
	go func() {
		defer close(futures)
		for it := range in {
			p.checkRevoked(it)
			f := make(chan *item, 1)
			select {
			case futures <- f:
			case <-ctx.Done():
				return
			}
			if it.terminal() {
				f <- it
				continue
			}
			go func() {
				p.safely(name, it, func() { fn(ctx, it) })
				f <- it
			}()
		}
	}()
	go func() {
		defer close(out)
		for f := range futures {
			var it *item
			select {
			case it = <-f:
			case <-ctx.Done():
				return
			}
			select {
			case out <- it:
			case <-ctx.Done():
				return
			}
		}
	}()
	return out
}

// checkRevoked marks an unfinished item of a revoked partition so the
// remaining stages skip it and the revoke does not wait for its work.
func (p *Pipeline) checkRevoked(it *item) {
	if !it.terminal() && p.tr.isRevoked(it.rec.TP()) {
		it.skip = skipRevoked
	}
}

// errPoison marks a record that can never be processed.
type errPoison struct{ msg string }

func (e errPoison) Error() string { return e.msg }

func poison(format string, args ...any) error { return errPoison{fmt.Sprintf(format, args...)} }

// decode validates headers, schema and key, and parses the envelope.
func (p *Pipeline) decode(_ context.Context, it *item) {
	r := it.rec
	bad := func(err error) {
		it.fail = &failure{stage: "decode", reason: "poison", err: err, attempts: 1}
		p.d.Stats.Add(stats.Poison, 1)
	}
	if t := r.Headers[stream.HeaderEventType]; t != "" && t != schema.CDCEvent {
		bad(poison("unexpected event-type %q", t))
		return
	}
	version := r.Headers[stream.HeaderSchemaVersion]
	if version == "" {
		version = "1"
	}
	if err := p.d.Validator.Validate(schema.CDCEvent, version, r.Value); err != nil {
		bad(errPoison{err.Error()})
		return
	}
	var env domain.Envelope
	if err := json.Unmarshal(r.Value, &env); err != nil {
		bad(errPoison{err.Error()})
		return
	}
	if string(r.Key) != env.Key() {
		bad(poison("record key %q does not match %q", r.Key, env.Key()))
		return
	}
	for _, st := range []*domain.State{env.Before, env.After} {
		if st != nil && st.ID != env.EntityID {
			bad(poison("state id %q does not match entity_id %q", st.ID, env.EntityID))
			return
		}
	}
	it.env = env
}

// laneState is the dedup stage's memory of the newest version it let through
// per key. It saves enrichment calls for duplicates and stale versions that
// arrive while the original is still in the lane; the store's version check
// remains the final word.
type laneState struct {
	mu   sync.Mutex
	seen map[string]laneSeen
}

type laneSeen struct {
	version   int64
	eventID   string
	partition int32
}

const laneSeenCap = 200_000

func newLaneState() *laneState { return &laneState{seen: map[string]laneSeen{}} }

func (l *laneState) check(key string, part int32, version int64, eventID string) string {
	l.mu.Lock()
	defer l.mu.Unlock()
	if s, ok := l.seen[key]; ok {
		switch {
		case s.eventID == eventID:
			return stats.SkippedDuplicate
		case version <= s.version:
			return stats.SkippedStale
		}
	}
	if len(l.seen) >= laneSeenCap {
		clear(l.seen) // only an optimisation: start over rather than grow without bound
	}
	l.seen[key] = laneSeen{version: version, eventID: eventID, partition: part}
	return ""
}

func (l *laneState) forgetPartitions(parts map[int32]bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for k, s := range l.seen {
		if parts[s.partition] {
			delete(l.seen, k)
		}
	}
}

// dedup drops events already applied (the dedup window), versions not newer
// than one already in flight in this lane, and versions not newer than the stored one.
func (p *Pipeline) dedup(ctx context.Context, ls *laneState, it *item) {
	env := it.env
	if seen, err := p.d.Dedup.Seen(ctx, env.EventID); err != nil {
		p.d.Log.Warn("dedup window unavailable; relying on the version check", "err", err)
	} else if seen {
		it.skip = stats.SkippedDuplicate
		return
	}
	if v, err := p.d.Store.Version(ctx, env.TenantID, env.EntityID); err != nil {
		p.d.Log.Warn("version lookup failed; relying on the write's version check", "err", err)
	} else if env.Version <= v {
		it.skip = stats.SkippedStale
		return
	}
	it.skip = ls.check(env.Key(), it.rec.Partition, env.Version, env.EventID)
}

// enrich redacts and enriches creates and updates; it never fails a record.
func (p *Pipeline) enrich(ctx context.Context, it *item) {
	if it.env.Op == domain.OpDelete {
		it.enr = domain.Enrichment{Source: domain.EnrichNone}
		return
	}
	start := time.Now()
	res := p.d.Enricher.Process(ctx, it.env.Kind, it.env.After.Title, it.env.After.Body)
	p.observeStage(stats.StageEnrich, time.Since(start))
	it.title, it.body, it.enr = res.Title, res.Body, res.Enrichment
	if res.Attempts > 1 {
		p.retried("enrich", res.Attempts-1)
	}
	name := map[string]string{domain.EnrichLLM: stats.EnrichLLM, domain.EnrichStandIn: stats.EnrichStandIn,
		domain.EnrichFallback: stats.EnrichFallback}[it.enr.Source]
	p.d.Stats.Add(name, 1)
	if p.d.Metrics != nil {
		p.d.Metrics.Enrichment.WithLabelValues(it.enr.Source).Inc()
	}
}

// chunk splits the redacted body and prepares the texts to embed.
func (p *Pipeline) chunk(_ context.Context, it *item) {
	if it.env.Op == domain.OpDelete {
		return
	}
	it.chunks = p.cfg.Chunker.Split(it.body)
	if len(it.chunks) == 0 {
		it.chunks = []domain.Chunk{{Ord: 0, Text: it.title, Tokens: 1}}
	}
	it.texts = make([]string, len(it.chunks))
	for i, c := range it.chunks {
		it.texts[i] = chunk.EmbedText(it.title, c)
	}
	it.hash = chunk.ContentHash(it.env.Kind, it.title, it.body)
}

// embedStage collects items until EmbedBatchSize texts are waiting or
// EmbedLinger has passed since the first, embeds them in one call, and emits
// the items in order. Items with nothing to embed pass straight through when
// nothing is waiting ahead of them.
func (p *Pipeline) embedStage(ctx context.Context, in <-chan *item) <-chan *item {
	out := make(chan *item, p.cfg.StageBuffer)
	go func() {
		defer close(out)
		var pending []*item
		texts := 0
		var timer *time.Timer
		var timerC <-chan time.Time
		send := func(it *item) bool {
			select {
			case out <- it:
				return true
			case <-ctx.Done():
				return false
			}
		}
		flush := func() bool {
			if timer != nil {
				timer.Stop()
				timerC = nil
			}
			p.safelyBatch(ctx, pending)
			for _, it := range pending {
				if !send(it) {
					return false
				}
			}
			pending, texts = pending[:0], 0
			return true
		}
		for {
			select {
			case it, ok := <-in:
				if !ok {
					if len(pending) > 0 {
						flush()
					}
					return
				}
				p.checkRevoked(it)
				if len(pending) == 0 && !it.needsEmbedding() {
					if !send(it) {
						return
					}
					continue
				}
				pending = append(pending, it)
				if it.needsEmbedding() {
					texts += len(it.texts)
				}
				if texts >= p.cfg.EmbedBatchSize {
					if !flush() {
						return
					}
				} else if timerC == nil {
					timer = time.NewTimer(p.cfg.EmbedLinger)
					timerC = timer.C
				}
			case <-timerC:
				timerC = nil
				if !flush() {
					return
				}
			case <-ctx.Done():
				return
			}
		}
	}()
	return out
}

func (p *Pipeline) safelyBatch(ctx context.Context, items []*item) {
	defer func() {
		if r := recover(); r != nil {
			p.d.Log.Error("panic while embedding a batch", "panic", r, "stack", string(debug.Stack()))
			for _, it := range items {
				if it.needsEmbedding() && it.vectors == nil {
					it.fail = &failure{stage: "embed", reason: "panic", err: fmt.Errorf("panic: %v", r), attempts: 1}
				}
			}
		}
	}()
	p.embedBatch(ctx, items)
}

// embedBatch fills the vectors of items: cache first (by content hash), then
// the provider for the misses, in sub-batches, with retries.
func (p *Pipeline) embedBatch(ctx context.Context, items []*item) {
	start := time.Now()
	name, dim := p.d.Embedder.Name(), p.d.Embedder.Dim()
	keyOf := map[string]string{} // text -> cache key
	var keys []string
	for _, it := range items {
		if !it.needsEmbedding() {
			continue
		}
		for _, t := range it.texts {
			if _, ok := keyOf[t]; !ok {
				k := embcache.Key(name, t)
				keyOf[t] = k
				keys = append(keys, k)
			}
		}
	}
	if len(keys) == 0 {
		return
	}
	vecs, err := p.d.Cache.GetMany(ctx, keys)
	if err != nil {
		p.d.Log.Warn("embedding cache unavailable; embedding everything", "err", err)
		vecs = map[string][]float32{}
	}
	var missTexts []string
	for t, k := range keyOf {
		if v, ok := vecs[k]; !ok || len(v) != dim {
			missTexts = append(missTexts, t)
		}
	}
	hits := int64(len(keys) - len(missTexts))
	p.d.Stats.Add(stats.EmbedCacheHit, hits)
	p.d.Stats.Add(stats.EmbedCacheMiss, int64(len(missTexts)))
	if p.d.Metrics != nil {
		p.d.Metrics.EmbedCache.WithLabelValues("hit").Add(float64(hits))
		p.d.Metrics.EmbedCache.WithLabelValues("miss").Add(float64(len(missTexts)))
	}
	var embedErr error
	attemptsUsed := 0
	fresh := map[string][]float32{}
	for lo := 0; lo < len(missTexts) && embedErr == nil; lo += p.cfg.EmbedBatchSize {
		sub := missTexts[lo:min(lo+p.cfg.EmbedBatchSize, len(missTexts))]
		var got [][]float32
		attempts, err := p.policy("embed").Do(ctx, func(ctx context.Context, _ int) error {
			v, err := p.d.Embedder.Embed(ctx, sub)
			if err == nil && len(v) != len(sub) {
				err = retry.Permanent(fmt.Errorf("embedder returned %d vectors for %d texts", len(v), len(sub)))
			}
			for _, x := range v {
				if err == nil && len(x) != dim {
					err = retry.Permanent(fmt.Errorf("embedder returned a %d dimension vector, want %d", len(x), dim))
				}
			}
			got = v
			return err
		})
		attemptsUsed = max(attemptsUsed, attempts)
		p.d.Stats.Add(stats.EmbedCalls, int64(attempts))
		if p.d.Metrics != nil {
			p.d.Metrics.EmbedTexts.Add(float64(len(sub)))
		}
		if err != nil {
			embedErr = err
			break
		}
		for i, t := range sub {
			k := keyOf[t]
			vecs[k] = got[i]
			fresh[k] = got[i]
		}
	}
	if len(fresh) > 0 {
		if err := p.d.Cache.SetMany(ctx, fresh); err != nil {
			p.d.Log.Warn("embedding cache write failed", "err", err)
		}
	}
	for _, it := range items {
		if !it.needsEmbedding() {
			continue
		}
		vs := make([][]float32, len(it.texts))
		ok := true
		for i, t := range it.texts {
			v, found := vecs[keyOf[t]]
			if !found || len(v) != dim {
				ok = false
				break
			}
			vs[i] = v
		}
		if !ok {
			reason := "max-attempts"
			if retry.IsPermanent(embedErr) {
				reason = "non-retriable"
			}
			it.fail = &failure{stage: "embed", reason: reason, err: embedErr, attempts: attemptsUsed}
			continue
		}
		it.vectors = vs
	}
	p.observeStage(stats.StageEmbed, time.Since(start))
}

// policy is the configured retry policy with a retry counter for stage.
func (p *Pipeline) policy(stage string) retry.Policy {
	pol := p.cfg.Retry
	inner := pol.OnRetry
	pol.OnRetry = func(attempt int, err error, d time.Duration) {
		p.retried(stage, 1)
		p.d.Log.Debug("retrying", "stage", stage, "attempt", attempt, "backoff", d, "err", err)
		if inner != nil {
			inner(attempt, err, d)
		}
	}
	return pol
}

func (p *Pipeline) retried(stage string, n int) {
	p.d.Stats.Add(stats.Retries, int64(n))
	if p.d.Metrics != nil {
		p.d.Metrics.Retries.WithLabelValues(stage).Add(float64(n))
	}
}

func (p *Pipeline) observeStage(stage string, d time.Duration) {
	p.d.Stats.ObserveStage(stage, d)
	if p.d.Metrics != nil {
		p.d.Metrics.StageDuration.WithLabelValues(stage).Observe(d.Seconds())
	}
}

// sink takes whatever is ready (up to SinkBatch items) and writes it.
func (p *Pipeline) sink(ctx context.Context, in <-chan *item, fatal func(error)) {
	batch := make([]*item, 0, p.cfg.SinkBatch)
	for {
		var it *item
		var ok bool
		select {
		case it, ok = <-in:
			if !ok {
				return
			}
		case <-ctx.Done():
			return
		}
		batch = append(batch[:0], it)
	more:
		for len(batch) < p.cfg.SinkBatch {
			select {
			case it, ok := <-in:
				if !ok {
					break more
				}
				batch = append(batch, it)
			default:
				break more
			}
		}
		if err := p.write(ctx, batch); err != nil {
			if ctx.Err() == nil {
				fatal(err)
			}
			return
		}
	}
}

// IndexUpdated is the value of index.updated v1.
type IndexUpdated struct {
	EventID       string    `json:"event_id"`
	SourceEventID string    `json:"source_event_id"`
	TenantID      string    `json:"tenant_id"`
	Kind          string    `json:"kind"`
	EntityID      string    `json:"entity_id"`
	Version       int64     `json:"version"`
	Action        string    `json:"action"`
	Chunks        int       `json:"chunks"`
	Embedder      string    `json:"embedder"`
	Enrichment    string    `json:"enrichment"`
	Category      string    `json:"category,omitempty"`
	Sentiment     string    `json:"sentiment,omitempty"`
	LagMS         int64     `json:"lag_ms"`
	IndexedAt     time.Time `json:"indexed_at"`
}

// NewEventID returns a random UUID v4.
func NewEventID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func (it *item) record(embedder string) domain.IndexRecord {
	env := it.env
	rec := domain.IndexRecord{TenantID: env.TenantID, EntityID: env.EntityID, Kind: env.Kind, Version: env.Version,
		Op: env.Op, EventID: env.EventID, SourceTime: env.SourceTime(), Enrichment: it.enr}
	if env.Op == domain.OpDelete {
		return rec
	}
	st := *env.After
	st.Title, st.Body = it.title, it.body
	rec.State = st
	rec.ContentHash = it.hash
	rec.Chunks = it.chunks
	rec.Vectors = it.vectors
	rec.EntityVector = embed.Mean(it.vectors)
	rec.Embedder = embedder
	return rec
}

// write applies a batch in order: index writes (with retries), dead letters,
// then one produce of every index.updated and dead-letter record, then the
// dedup marks, and finally marks each record done for the commit. A store or
// broker that stays down through every retry stops the pipeline.
func (p *Pipeline) write(ctx context.Context, batch []*item) error {
	var out []stream.Record
	var marks []string
	var dls []domain.DeadLetter
	for _, it := range batch {
		p.checkRevoked(it)
		if it.fail == nil && it.skip == "" {
			start := time.Now()
			var res domain.ApplyResult
			rec := it.record(p.d.Embedder.Name())
			attempts, err := p.policy("write").Do(ctx, func(ctx context.Context, _ int) error {
				var err error
				res, err = p.d.Store.Apply(ctx, rec)
				return err
			})
			p.observeStage(stats.StageWrite, time.Since(start))
			switch {
			case err != nil && retry.IsPermanent(err):
				it.fail = &failure{stage: "write", reason: "non-retriable", err: err, attempts: attempts}
			case err != nil:
				return fmt.Errorf("index write of %s v%d: %w", it.env.Key(), it.env.Version, err)
			case !res.Applied:
				it.skip = stats.StaleAtStore
			default:
				lag := p.d.Now().Sub(it.env.SourceTime())
				marks = append(marks, it.env.EventID)
				ev := IndexUpdated{EventID: NewEventID(), SourceEventID: it.env.EventID, TenantID: it.env.TenantID,
					Kind: it.env.Kind, EntityID: it.env.EntityID, Version: it.env.Version, Action: "upserted",
					Chunks: len(rec.Chunks), Embedder: rec.Embedder, Enrichment: it.enr.Source,
					Category: it.enr.Category, Sentiment: it.enr.Sentiment, LagMS: lag.Milliseconds(),
					IndexedAt: p.d.Now().UTC()}
				if rec.Deleted() {
					ev.Action, ev.Embedder = "deleted", p.d.Embedder.Name()
				}
				value, err := p.d.Validator.Encode(schema.IndexUpdated, ev)
				if err != nil {
					return err // an invalid outgoing event is a bug
				}
				out = append(out, stream.Record{Topic: p.cfg.UpdatedTopic, Key: []byte(it.env.Key()), Value: value,
					Headers: map[string]string{
						stream.HeaderEventType: schema.IndexUpdated, stream.HeaderSchemaVersion: "1",
						stream.HeaderContentType: "application/json", stream.HeaderProducer: p.cfg.Producer,
						stream.HeaderTenant: it.env.TenantID,
					}})
				p.d.Stats.ObserveLag(lag)
				if p.d.Metrics != nil {
					p.d.Metrics.Freshness.Observe(lag.Seconds())
				}
			}
		}
		if it.fail != nil {
			r, dl := p.deadLetter(it)
			out = append(out, r)
			dls = append(dls, dl)
		}
	}
	if len(out) > 0 {
		if _, err := p.policy("publish").Do(ctx, func(ctx context.Context, _ int) error {
			return p.d.Producer.Produce(ctx, out...)
		}); err != nil {
			return fmt.Errorf("publish %d records: %w", len(out), err)
		}
	}
	for _, dl := range dls {
		if err := p.d.Store.AddDeadLetter(ctx, dl); err != nil {
			p.d.Log.Warn("could not keep the dead letter for the browser (it is on the dead-letter topic)", "err", err)
		}
	}
	if len(marks) > 0 {
		if err := p.d.Dedup.Mark(ctx, marks...); err != nil {
			p.d.Log.Warn("dedup window write failed", "err", err)
		}
	}
	finished := 0
	for _, it := range batch {
		if it.skip == skipRevoked {
			p.tr.abandon(it.rec)
			continue
		}
		p.count(it)
		p.d.Stats.ObserveStage(stats.StageTotal, p.d.Now().Sub(it.start))
		p.tr.done(it.rec)
		finished++
	}
	p.d.Stats.Finished(finished)
	p.finished.Add(int64(finished))
	return nil
}

func (p *Pipeline) count(it *item) {
	outcome := ""
	switch {
	case it.fail != nil:
		outcome = stats.DeadLettered
		if p.d.Metrics != nil {
			p.d.Metrics.DeadLetters.WithLabelValues(it.fail.reason).Inc()
		}
	case it.skip != "":
		outcome = it.skip
	case it.env.Op == domain.OpDelete:
		outcome = stats.Deleted
	default:
		outcome = stats.Upserted
	}
	p.d.Stats.Add(outcome, 1)
	if p.d.Metrics != nil {
		p.d.Metrics.Records.WithLabelValues(outcome).Inc()
	}
}

// deadLetter builds the DLT record (original key, value and headers plus the
// failure) and the copy kept for the browser.
func (p *Pipeline) deadLetter(it *item) (stream.Record, domain.DeadLetter) {
	r, f := it.rec, it.fail
	h := make(map[string]string, len(r.Headers)+10)
	for k, v := range r.Headers {
		h[k] = v
	}
	errType := fmt.Sprintf("%T", f.err)
	var pe errPoison
	if errors.As(f.err, &pe) {
		errType = "poison"
	}
	msg := "unknown error"
	if f.err != nil {
		msg = f.err.Error()
	}
	if len(msg) > 1000 {
		msg = msg[:1000]
	}
	now := p.d.Now().UTC()
	h[stream.DLTReason] = f.reason
	h[stream.DLTStage] = f.stage
	h[stream.DLTErrorType] = errType
	h[stream.DLTErrorMessage] = msg
	h[stream.DLTAttempts] = strconv.Itoa(f.attempts)
	h[stream.DLTTopic] = r.Topic
	h[stream.DLTPartition] = strconv.Itoa(int(r.Partition))
	h[stream.DLTOffset] = strconv.FormatInt(r.Offset, 10)
	h[stream.DLTGroup] = p.cfg.Group
	h[stream.DLTFailedAt] = now.Format(time.RFC3339Nano)

	tenant, entity := it.env.TenantID, it.env.EntityID
	if tenant == "" {
		// attribute by key when the value did not decode
		if t, e, ok := strings.Cut(string(r.Key), "/"); ok && domain.ValidTenantID(t) {
			tenant, entity = t, e
		}
	}
	payload := string(r.Value)
	if len(payload) > 8000 {
		payload = payload[:8000]
	}
	dl := domain.DeadLetter{TenantID: tenant, EntityID: entity, Topic: r.Topic, Partition: r.Partition, Offset: r.Offset,
		Key: string(r.Key), Reason: f.reason, Stage: f.stage, ErrorType: errType, ErrorMessage: msg, Attempts: f.attempts,
		Payload: payload, Headers: h, FailedAt: now}
	return stream.Record{Topic: p.cfg.DLTTopic, Key: r.Key, Value: r.Value, Headers: h}, dl
}

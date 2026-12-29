// Per-partition offset tracker that computes safe commit positions and handles
// revoked partitions.
//
// Author: Animesh Kumar Dubey

package pipeline

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/stream"
)

// tracker knows, per partition, which polled offsets are still in the
// pipeline. The commit position of a partition is one past the end of the
// contiguous run of finished offsets from the start: a record that finished
// early never lets the commit pass a record that is still being processed.
type tracker struct {
	mu    sync.Mutex
	parts map[stream.TP]*partition
}

type entry struct {
	offset    int64
	epoch     int32
	done      bool
	abandoned bool // dropped after a revoke: never done, so the commit stops before it
}

type partition struct {
	entries  []entry // offsets in poll order (increasing)
	head     int     // first unfinished entry
	next     stream.Offset
	have     bool // next is set
	dirty    bool // next changed since the last commit
	revoked  bool // records of this partition are no longer accepted
	inflight int
	// assignment counts the assignments of partitions to this member. A record
	// polled under an earlier one is not of this state: its offset says nothing
	// about what the current assignment has read.
	assignment int64
}

func newTracker() *tracker { return &tracker{parts: map[stream.TP]*partition{}} }

// stamp marks just polled records with the current assignment of their
// partition. A rebalance can take a partition away and give it back while the
// records of one poll are still being handed out; the leftovers of the old
// assignment must then not be mistaken for records of the new one, which reads
// again from the committed offset.
func (t *tracker) stamp(recs []stream.Record) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := range recs {
		recs[i].Assignment = 0
		if p := t.parts[recs[i].TP()]; p != nil {
			recs[i].Assignment = p.assignment
		}
	}
}

// partOf returns the state r belongs to, or nil when its partition is unknown or
// was assigned again since r was polled.
func (t *tracker) partOf(r stream.Record) *partition {
	if p := t.parts[r.TP()]; p != nil && p.assignment == r.Assignment {
		return p
	}
	return nil
}

// add registers a polled record. It returns false when the partition has been
// revoked (the record belongs to the next owner) or the offset is not newer
// than what is already tracked.
func (t *tracker) add(r stream.Record) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	tp := r.TP()
	p := t.parts[tp]
	if p == nil {
		p = &partition{}
		t.parts[tp] = p
	}
	if p.revoked || p.assignment != r.Assignment {
		return false
	}
	if n := len(p.entries); n > 0 && r.Offset <= p.entries[n-1].offset {
		return false
	}
	if p.have && r.Offset < p.next.Next {
		return false
	}
	p.entries = append(p.entries, entry{offset: r.Offset, epoch: r.LeaderEpoch})
	p.inflight++
	return true
}

// done marks a record finished and advances the commit position over the
// contiguous finished prefix.
func (t *tracker) done(r stream.Record) {
	t.mu.Lock()
	defer t.mu.Unlock()
	p := t.partOf(r)
	if p == nil {
		return
	}
	es := p.entries[p.head:]
	i := sort.Search(len(es), func(i int) bool { return es[i].offset >= r.Offset })
	if i == len(es) || es[i].offset != r.Offset || es[i].done || es[i].abandoned {
		return
	}
	es[i].done = true
	p.inflight--
	for p.head < len(p.entries) && p.entries[p.head].done {
		e := p.entries[p.head]
		p.next = stream.Offset{Next: e.offset + 1, Epoch: e.epoch}
		p.have, p.dirty = true, true
		p.head++
	}
	if p.head > 1024 && p.head*2 > len(p.entries) {
		p.entries = append([]entry(nil), p.entries[p.head:]...)
		p.head = 0
	}
}

// abandon drops a record of a revoked partition without finishing it: it no
// longer counts as in flight, and the commit position never passes it.
func (t *tracker) abandon(r stream.Record) {
	t.mu.Lock()
	defer t.mu.Unlock()
	p := t.partOf(r)
	if p == nil {
		return
	}
	es := p.entries[p.head:]
	i := sort.Search(len(es), func(i int) bool { return es[i].offset >= r.Offset })
	if i == len(es) || es[i].offset != r.Offset || es[i].done || es[i].abandoned {
		return
	}
	es[i].abandoned = true
	p.inflight--
}

// isRevoked reports whether r is being given up: its partition was taken away,
// or taken away and assigned again since r was polled.
func (t *tracker) isRevoked(r stream.Record) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	p := t.parts[r.TP()]
	return p != nil && (p.revoked || p.assignment != r.Assignment)
}

// committable returns the positions that changed since the last commit,
// limited to tps when given.
func (t *tracker) committable(tps ...stream.TP) map[stream.TP]stream.Offset {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := map[stream.TP]stream.Offset{}
	add := func(tp stream.TP, p *partition) {
		if p != nil && p.dirty && p.have {
			out[tp] = p.next
		}
	}
	if len(tps) > 0 {
		for _, tp := range tps {
			add(tp, t.parts[tp])
		}
	} else {
		for tp, p := range t.parts {
			add(tp, p)
		}
	}
	return out
}

// committed records a successful commit of offs.
func (t *tracker) committed(offs map[stream.TP]stream.Offset) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for tp, o := range offs {
		if p := t.parts[tp]; p != nil && p.next == o {
			p.dirty = false
		}
	}
}

// revoke stops accepting records of tps.
func (t *tracker) revoke(tps []stream.TP) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, tp := range tps {
		p := t.parts[tp]
		if p == nil {
			p = &partition{}
			t.parts[tp] = p
		}
		p.revoked = true
	}
}

// forget drops the state of revoked partitions (they stay revoked until assigned again).
func (t *tracker) forget(tps []stream.TP) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, tp := range tps {
		var a int64
		if p := t.parts[tp]; p != nil {
			a = p.assignment
		}
		t.parts[tp] = &partition{revoked: true, assignment: a}
	}
}

// assign accepts records of tps again, from a clean state.
func (t *tracker) assign(tps []stream.TP) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, tp := range tps {
		if p := t.parts[tp]; p == nil {
			t.parts[tp] = &partition{}
		} else if p.revoked {
			t.parts[tp] = &partition{assignment: p.assignment + 1}
		}
	}
}

// inFlight counts unfinished records, in tps only when given.
func (t *tracker) inFlight(tps ...stream.TP) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	n := 0
	if len(tps) > 0 {
		for _, tp := range tps {
			if p := t.parts[tp]; p != nil {
				n += p.inflight
			}
		}
		return n
	}
	for _, p := range t.parts {
		n += p.inflight
	}
	return n
}

// waitIdle waits until tps have no unfinished records, ctx ends or the timeout passes.
func (t *tracker) waitIdle(ctx context.Context, timeout time.Duration, tps ...stream.TP) bool {
	deadline := time.Now().Add(timeout)
	for t.inFlight(tps...) > 0 {
		if time.Now().After(deadline) || ctx.Err() != nil {
			return false
		}
		time.Sleep(5 * time.Millisecond)
	}
	return true
}

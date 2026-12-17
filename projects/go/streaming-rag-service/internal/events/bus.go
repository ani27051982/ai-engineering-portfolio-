// Producer and consumer interfaces for Kafka records, with an in-process memory
// bus stand-in.
//
// Author: Animesh Kumar Dubey

package events

import (
	"context"
	"errors"
	"maps"
	"sync"
	"time"
)

// Record is a transport neutral Kafka record.
type Record struct {
	Topic     string
	Partition int32
	Offset    int64
	Key       []byte
	Value     []byte
	Headers   map[string]string
	Timestamp time.Time

	raw any // the transport's own record, for commits
}

// Producer publishes one record and returns once the broker acknowledged it.
type Producer interface {
	Produce(ctx context.Context, r Record) (Record, error)
	Close()
}

// Consumer reads records of a consumer group. Commit marks a record processed:
// the next consumer of the group starts after it. AllowRebalance lets a pending
// group rebalance proceed once the polled records have been handled.
type Consumer interface {
	Poll(ctx context.Context) ([]Record, error)
	Commit(ctx context.Context, r Record) error
	AllowRebalance()
	Close()
}

// MemoryBus is an in-process, single partition per topic stand-in for Kafka,
// with consumer group offsets. A new Consumer starts at its group's committed
// offset, so dropping a consumer without committing and creating a new one is a
// faithful model of a crashed and restarted worker.
type MemoryBus struct {
	mu        sync.Mutex
	cond      *sync.Cond
	topics    map[string][]Record
	committed map[string]int64 // group|topic -> next offset
	// FailProduce, when set, is consulted before every append.
	FailProduce func(Record) error
}

// NewMemoryBus returns an empty bus.
func NewMemoryBus() *MemoryBus {
	b := &MemoryBus{topics: map[string][]Record{}, committed: map[string]int64{}}
	b.cond = sync.NewCond(&b.mu)
	return b
}

// Records returns a copy of a topic's records.
func (b *MemoryBus) Records(topic string) []Record {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]Record(nil), b.topics[topic]...)
}

// Committed returns the group's committed offset for topic.
func (b *MemoryBus) Committed(group, topic string) int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.committed[group+"|"+topic]
}

// Producer returns a producer for the bus.
func (b *MemoryBus) Producer() Producer { return memProducer{b} }

type memProducer struct{ b *MemoryBus }

func (p memProducer) Produce(_ context.Context, r Record) (Record, error) {
	b := p.b
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.FailProduce != nil {
		if err := b.FailProduce(r); err != nil {
			return r, err
		}
	}
	r.Offset = int64(len(b.topics[r.Topic]))
	r.Headers = maps.Clone(r.Headers)
	if r.Timestamp.IsZero() {
		r.Timestamp = time.Now().UTC()
	}
	b.topics[r.Topic] = append(b.topics[r.Topic], r)
	b.cond.Broadcast()
	return r, nil
}

func (memProducer) Close() {}

// Consumer returns a consumer of group on topic, positioned at the committed offset.
func (b *MemoryBus) Consumer(group, topic string) Consumer {
	b.mu.Lock()
	defer b.mu.Unlock()
	return &memConsumer{b: b, group: group, topic: topic, pos: b.committed[group+"|"+topic]}
}

type memConsumer struct {
	b      *MemoryBus
	group  string
	topic  string
	pos    int64
	closed bool
}

// ErrClosed is returned by Poll after Close.
var ErrClosed = errors.New("consumer closed")

func (c *memConsumer) Poll(ctx context.Context) ([]Record, error) {
	b := c.b
	stop := context.AfterFunc(ctx, func() {
		b.mu.Lock()
		b.cond.Broadcast()
		b.mu.Unlock()
	})
	defer stop()
	b.mu.Lock()
	defer b.mu.Unlock()
	for !c.closed && ctx.Err() == nil && int64(len(b.topics[c.topic])) <= c.pos {
		b.cond.Wait()
	}
	if c.closed {
		return nil, ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	recs := append([]Record(nil), b.topics[c.topic][c.pos:]...)
	c.pos += int64(len(recs))
	return recs, nil
}

func (c *memConsumer) Commit(_ context.Context, r Record) error {
	c.b.mu.Lock()
	defer c.b.mu.Unlock()
	key := c.group + "|" + c.topic
	if r.Offset+1 > c.b.committed[key] {
		c.b.committed[key] = r.Offset + 1
	}
	return nil
}

func (c *memConsumer) AllowRebalance() {}

func (c *memConsumer) Close() {
	c.b.mu.Lock()
	c.closed = true
	c.b.cond.Broadcast()
	c.b.mu.Unlock()
}

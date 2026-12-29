// Author: Animesh Kumar Dubey

// Package stream is the pipeline's view of Kafka: records, a Source that polls
// a consumer group and commits explicit offsets, a Producer, and two
// implementations of each: franz-go against real brokers, and an in-memory
// partitioned log (MemLog) with consumer group offsets for tests, replays and
// the benchmark.
package stream

import (
	"context"
	"errors"
	"hash/fnv"
	"maps"
	"sort"
	"sync"
	"time"
)

// Record is a transport neutral Kafka record.
type Record struct {
	Topic       string
	Partition   int32
	Offset      int64
	LeaderEpoch int32
	// Assignment is set by the pipeline: which assignment of the partition the
	// record was polled under (see the tracker).
	Assignment int64
	Key        []byte
	Value      []byte
	Headers    map[string]string
	Timestamp  time.Time
}

// TP is a topic partition.
type TP struct {
	Topic     string
	Partition int32
}

// TP returns the record's topic partition.
func (r Record) TP() TP { return TP{r.Topic, r.Partition} }

// Offset is a commit position: the offset of the next record to consume, and
// the leader epoch of the last consumed record (-1 if unknown).
type Offset struct {
	Next  int64
	Epoch int32
}

// Source is a consumer group member. Poll returns the next records (possibly
// none when a poll interval passes without data) in offset order per
// partition. Commit stores explicit positions. The rebalance handlers are
// called when partitions are assigned or taken away; onRevoked must return
// only once the caller has finished (and committed) what it will of the
// revoked partitions.
type Source interface {
	Poll(ctx context.Context) ([]Record, error)
	Commit(ctx context.Context, offsets map[TP]Offset) error
	OnRebalance(onAssigned, onRevoked func(ctx context.Context, tps []TP))
	Close()
}

// Producer publishes records and returns once every one is acknowledged.
type Producer interface {
	Produce(ctx context.Context, recs ...Record) error
	Close()
}

// ErrClosed is returned by Poll after Close.
var ErrClosed = errors.New("stream: source closed")

// ErrTooLarge is returned by Produce when a record is larger than the client or
// the topic accepts. Producing the same record again cannot succeed.
var ErrTooLarge = errors.New("stream: record too large for the topic")

// Header names of every record and the dead-letter headers.
const (
	HeaderEventType     = "event-type"
	HeaderSchemaVersion = "schema-version"
	HeaderContentType   = "content-type"
	HeaderProducer      = "producer"
	HeaderTenant        = "tenant-id"

	DLTReason       = "dlt-reason"
	DLTStage        = "dlt-stage"
	DLTErrorType    = "dlt-error-type"
	DLTErrorMessage = "dlt-error-message"
	DLTAttempts     = "dlt-attempts"
	DLTTopic        = "dlt-original-topic"
	DLTPartition    = "dlt-original-partition"
	DLTOffset       = "dlt-original-offset"
	DLTGroup        = "dlt-consumer-group"
	DLTFailedAt     = "dlt-failed-at"
	// Set when the original value did not fit on the dead-letter topic and was cut.
	DLTValueTruncated = "dlt-value-truncated"
	DLTValueSize      = "dlt-original-value-size"
)

// PartitionFor maps a key to a partition (FNV-1a). Kafka's default
// partitioner uses murmur2; the in-memory log only needs a stable spread.
func PartitionFor(key []byte, partitions int) int32 {
	h := fnv.New32a()
	h.Write(key)
	return int32(h.Sum32() % uint32(max(partitions, 1)))
}

// MemLog is an in-process partitioned log with consumer group offsets. Topics
// are created on first use with DefaultPartitions.
type MemLog struct {
	DefaultPartitions int
	// FailProduce, when set, is consulted before every append (fault injection).
	FailProduce func(Record) error
	// MaxPoll bounds the records one Poll returns (default 500).
	MaxPoll int

	mu        sync.Mutex
	cond      *sync.Cond
	topics    map[string][][]Record
	committed map[string]map[TP]int64 // group -> positions
}

// NewMemLog returns an empty log whose topics get partitions partitions.
func NewMemLog(partitions int) *MemLog {
	m := &MemLog{DefaultPartitions: max(partitions, 1), topics: map[string][][]Record{}, committed: map[string]map[TP]int64{}}
	m.cond = sync.NewCond(&m.mu)
	return m
}

// CreateTopic creates topic with n partitions if it does not exist.
func (m *MemLog) CreateTopic(topic string, n int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.topics[topic]; !ok {
		m.topics[topic] = make([][]Record, max(n, 1))
	}
}

func (m *MemLog) topicLocked(topic string) [][]Record {
	parts, ok := m.topics[topic]
	if !ok {
		parts = make([][]Record, m.DefaultPartitions)
		m.topics[topic] = parts
	}
	return parts
}

// Records returns a copy of every record of topic, partition by partition.
func (m *MemLog) Records(topic string) []Record {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []Record
	for _, p := range m.topics[topic] {
		out = append(out, p...)
	}
	return out
}

// End returns the next offset of every partition of topic.
func (m *MemLog) End(topic string) map[int32]int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := map[int32]int64{}
	for i, p := range m.topics[topic] {
		out[int32(i)] = int64(len(p))
	}
	return out
}

// Committed returns the group's committed positions on topic.
func (m *MemLog) Committed(group, topic string) map[int32]int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := map[int32]int64{}
	for tp, off := range m.committed[group] {
		if tp.Topic == topic {
			out[tp.Partition] = off
		}
	}
	return out
}

// Lag is the number of records of topic the group has not committed.
func (m *MemLog) Lag(group, topic string) int64 {
	end, com := m.End(topic), m.Committed(group, topic)
	var lag int64
	for p, e := range end {
		lag += e - com[p]
	}
	return lag
}

// Producer returns a producer that appends to the log.
func (m *MemLog) Producer() Producer { return memProducer{m} }

type memProducer struct{ m *MemLog }

func (p memProducer) Produce(_ context.Context, recs ...Record) error {
	m := p.m
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, r := range recs {
		if m.FailProduce != nil {
			if err := m.FailProduce(r); err != nil {
				return err
			}
		}
	}
	for _, r := range recs {
		parts := m.topicLocked(r.Topic)
		if r.Partition < 0 || int(r.Partition) >= len(parts) || r.Key != nil {
			r.Partition = PartitionFor(r.Key, len(parts))
		}
		r.Offset = int64(len(parts[r.Partition]))
		r.Headers = maps.Clone(r.Headers)
		if r.Timestamp.IsZero() {
			r.Timestamp = time.Now().UTC()
		}
		parts[r.Partition] = append(parts[r.Partition], r)
	}
	m.cond.Broadcast()
	return nil
}

func (memProducer) Close() {}

// Consumer returns a member of group reading topic from the group's committed
// positions. Creating a new consumer after dropping one without committing
// models a crashed and restarted process.
func (m *MemLog) Consumer(group, topic string) *MemConsumer {
	m.mu.Lock()
	defer m.mu.Unlock()
	parts := m.topicLocked(topic)
	pos := make([]int64, len(parts))
	for i := range parts {
		pos[i] = m.committed[group][TP{topic, int32(i)}]
	}
	return &MemConsumer{m: m, group: group, topic: topic, pos: pos}
}

// MemConsumer is a Source on a MemLog. It owns every partition of its topic.
type MemConsumer struct {
	m      *MemLog
	group  string
	topic  string
	pos    []int64
	next   int // round-robin start partition
	closed bool
	// PollWait bounds how long Poll waits for data (default 200ms).
	PollWait time.Duration

	onAssigned, onRevoked func(context.Context, []TP)
}

// OnRebalance implements Source. The in-memory consumer never rebalances, but
// Revoke can simulate one.
func (c *MemConsumer) OnRebalance(onAssigned, onRevoked func(context.Context, []TP)) {
	c.onAssigned, c.onRevoked = onAssigned, onRevoked
}

// Revoke simulates the loss of partitions in a rebalance: it calls the revoke
// handler, then rewinds the consumer to the committed positions, as a new
// owner would start.
func (c *MemConsumer) Revoke(ctx context.Context, partitions ...int32) {
	tps := make([]TP, len(partitions))
	for i, p := range partitions {
		tps[i] = TP{c.topic, p}
	}
	if c.onRevoked != nil {
		c.onRevoked(ctx, tps)
	}
	c.m.mu.Lock()
	for _, p := range partitions {
		c.pos[p] = c.m.committed[c.group][TP{c.topic, p}]
	}
	c.m.mu.Unlock()
	if c.onAssigned != nil {
		c.onAssigned(ctx, tps)
	}
}

// Poll implements Source: up to MaxPoll records, round-robin over partitions.
func (c *MemConsumer) Poll(ctx context.Context) ([]Record, error) {
	m := c.m
	wait := c.PollWait
	if wait <= 0 {
		wait = 200 * time.Millisecond
	}
	wctx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	stop := context.AfterFunc(wctx, func() {
		m.mu.Lock()
		m.cond.Broadcast()
		m.mu.Unlock()
	})
	defer stop()
	m.mu.Lock()
	defer m.mu.Unlock()
	maxPoll := m.MaxPoll
	if maxPoll <= 0 {
		maxPoll = 500
	}
	for {
		if c.closed {
			return nil, ErrClosed
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		parts := m.topics[c.topic]
		var out []Record
		for len(out) < maxPoll {
			progressed := false
			for i := range parts {
				p := (c.next + i) % len(parts)
				if c.pos[p] < int64(len(parts[p])) {
					n := min(int64(len(parts[p]))-c.pos[p], int64(max(maxPoll/len(parts), 1)), int64(maxPoll-len(out)))
					out = append(out, parts[p][c.pos[p]:c.pos[p]+n]...)
					c.pos[p] += n
					progressed = true
					if len(out) >= maxPoll {
						break
					}
				}
			}
			if !progressed {
				break
			}
		}
		c.next = (c.next + 1) % max(len(parts), 1)
		if len(out) > 0 {
			return out, nil
		}
		if wctx.Err() != nil {
			return nil, nil // poll interval passed with no data
		}
		m.cond.Wait()
	}
}

// Commit implements Source.
func (c *MemConsumer) Commit(_ context.Context, offsets map[TP]Offset) error {
	c.m.mu.Lock()
	defer c.m.mu.Unlock()
	g := c.m.committed[c.group]
	if g == nil {
		g = map[TP]int64{}
		c.m.committed[c.group] = g
	}
	for tp, o := range offsets {
		if o.Next > g[tp] {
			g[tp] = o.Next
		}
	}
	return nil
}

// Close implements Source.
func (c *MemConsumer) Close() {
	c.m.mu.Lock()
	c.closed = true
	c.m.cond.Broadcast()
	c.m.mu.Unlock()
}

// SortedTPs returns tps sorted by topic and partition (stable logs and tests).
func SortedTPs(tps []TP) []TP {
	out := append([]TP(nil), tps...)
	sort.Slice(out, func(i, j int) bool {
		if out[i].Topic != out[j].Topic {
			return out[i].Topic < out[j].Topic
		}
		return out[i].Partition < out[j].Partition
	})
	return out
}

// Author: Animesh Kumar Dubey

// Package dedup remembers the events the pipeline has applied, for a time
// window, so a redelivered or re-sent event is skipped before it costs an
// enrichment call. An id is marked only after the index write, so a crash
// between the two never loses an event: it is simply processed again, and the
// store's version check makes that harmless.
package dedup

import (
	"context"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// Key names one event: event ids are only unique within the source table they
// come from, so the entity (tenant/entity id) is part of it.
func Key(entity, eventID string) string { return entity + ":" + eventID }

// Window is a set of recently applied events (see Key).
type Window interface {
	Seen(ctx context.Context, key string) (bool, error)
	Mark(ctx context.Context, keys ...string) error
	Kind() string
}

// Memory is an in-process window.
type Memory struct {
	TTL time.Duration
	Now func() time.Time

	mu     sync.Mutex
	ids    map[string]time.Time // id -> expiry
	sweeps int
}

// NewMemory returns an empty window.
func NewMemory(ttl time.Duration) *Memory {
	return &Memory{TTL: ttl, Now: time.Now, ids: map[string]time.Time{}}
}

// Kind implements Window.
func (m *Memory) Kind() string { return "memory" }

// Seen implements Window.
func (m *Memory) Seen(_ context.Context, id string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	exp, ok := m.ids[id]
	return ok && m.Now().Before(exp), nil
}

// Mark implements Window. Expired ids are swept every 1024 marks.
func (m *Memory) Mark(_ context.Context, ids ...string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.Now()
	for _, id := range ids {
		m.ids[id] = now.Add(m.TTL)
	}
	m.sweeps += len(ids)
	if m.sweeps >= 1024 {
		m.sweeps = 0
		for id, exp := range m.ids {
			if !now.Before(exp) {
				delete(m.ids, id)
			}
		}
	}
	return nil
}

// Len returns the number of ids held (expired ones included until swept).
func (m *Memory) Len() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.ids)
}

// Redis keeps one key per id, <prefix>dedup:<id>, with the window as its TTL.
type Redis struct {
	Client redis.UniversalClient
	Prefix string
	TTL    time.Duration
}

// Kind implements Window.
func (r *Redis) Kind() string { return "redis" }

// Seen implements Window.
func (r *Redis) Seen(ctx context.Context, id string) (bool, error) {
	n, err := r.Client.Exists(ctx, r.Prefix+"dedup:"+id).Result()
	return n == 1, err
}

// Mark implements Window in one pipelined round trip.
func (r *Redis) Mark(ctx context.Context, ids ...string) error {
	if len(ids) == 0 {
		return nil
	}
	pipe := r.Client.Pipeline()
	for _, id := range ids {
		pipe.Set(ctx, r.Prefix+"dedup:"+id, 1, r.TTL)
	}
	_, err := pipe.Exec(ctx)
	return err
}

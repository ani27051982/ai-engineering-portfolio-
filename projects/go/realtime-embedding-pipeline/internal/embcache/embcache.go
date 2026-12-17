// Author: Animesh Kumar Dubey

// Package embcache caches embeddings by content hash, so text that did not
// change between versions (a ticket whose status moved, an article whose tags
// changed) is never embedded twice. The memory cache is an LRU; the Redis
// cache is shared by every pipeline replica and expires entries after a TTL.
package embcache

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// Cache stores vectors by key.
type Cache interface {
	GetMany(ctx context.Context, keys []string) (map[string][]float32, error)
	SetMany(ctx context.Context, entries map[string][]float32) error
	Kind() string
}

// Key is the cache key of text embedded by the named embedder.
func Key(embedder, text string) string {
	h := sha256.New()
	h.Write([]byte(embedder))
	h.Write([]byte{0})
	h.Write([]byte(text))
	return hex.EncodeToString(h.Sum(nil))
}

// Memory is a size-bounded LRU. Size 0 disables it.
type Memory struct {
	Size int

	mu    sync.Mutex
	ll    *list.List
	items map[string]*list.Element
}

type entry struct {
	key string
	vec []float32
}

// NewMemory returns an LRU of size entries.
func NewMemory(size int) *Memory {
	return &Memory{Size: size, ll: list.New(), items: map[string]*list.Element{}}
}

// Kind implements Cache.
func (m *Memory) Kind() string { return "memory" }

// GetMany implements Cache.
func (m *Memory) GetMany(_ context.Context, keys []string) (map[string][]float32, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := map[string][]float32{}
	for _, k := range keys {
		if el, ok := m.items[k]; ok {
			m.ll.MoveToFront(el)
			out[k] = el.Value.(*entry).vec
		}
	}
	return out, nil
}

// SetMany implements Cache.
func (m *Memory) SetMany(_ context.Context, entries map[string][]float32) error {
	if m.Size <= 0 {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for k, v := range entries {
		if el, ok := m.items[k]; ok {
			el.Value.(*entry).vec = v
			m.ll.MoveToFront(el)
			continue
		}
		m.items[k] = m.ll.PushFront(&entry{key: k, vec: v})
		for m.ll.Len() > m.Size {
			last := m.ll.Back()
			m.ll.Remove(last)
			delete(m.items, last.Value.(*entry).key)
		}
	}
	return nil
}

// Len returns the number of cached vectors.
func (m *Memory) Len() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.ll.Len()
}

// Redis keeps vectors as little-endian float32 bytes under <prefix>ec:<key>.
type Redis struct {
	Client redis.UniversalClient
	Prefix string
	TTL    time.Duration
}

// Kind implements Cache.
func (r *Redis) Kind() string { return "redis" }

// GetMany implements Cache with one MGET.
func (r *Redis) GetMany(ctx context.Context, keys []string) (map[string][]float32, error) {
	out := map[string][]float32{}
	if len(keys) == 0 {
		return out, nil
	}
	full := make([]string, len(keys))
	for i, k := range keys {
		full[i] = r.Prefix + "ec:" + k
	}
	vals, err := r.Client.MGet(ctx, full...).Result()
	if err != nil {
		return nil, err
	}
	for i, v := range vals {
		s, ok := v.(string)
		if !ok {
			continue
		}
		vec, err := Decode([]byte(s))
		if err != nil {
			continue // a corrupt entry is a miss; it will be overwritten
		}
		out[keys[i]] = vec
	}
	return out, nil
}

// SetMany implements Cache with one pipelined round trip.
func (r *Redis) SetMany(ctx context.Context, entries map[string][]float32) error {
	if len(entries) == 0 {
		return nil
	}
	pipe := r.Client.Pipeline()
	for k, v := range entries {
		pipe.Set(ctx, r.Prefix+"ec:"+k, Encode(v), r.TTL)
	}
	_, err := pipe.Exec(ctx)
	return err
}

// Encode packs a vector as little-endian float32s.
func Encode(v []float32) []byte {
	b := make([]byte, 4*len(v))
	for i, x := range v {
		binary.LittleEndian.PutUint32(b[4*i:], math.Float32bits(x))
	}
	return b
}

// Decode unpacks Encode's output.
func Decode(b []byte) ([]float32, error) {
	if len(b)%4 != 0 || len(b) == 0 {
		return nil, fmt.Errorf("embcache: %d bytes is not a float32 vector", len(b))
	}
	v := make([]float32, len(b)/4)
	for i := range v {
		v[i] = math.Float32frombits(binary.LittleEndian.Uint32(b[4*i:]))
	}
	return v, nil
}

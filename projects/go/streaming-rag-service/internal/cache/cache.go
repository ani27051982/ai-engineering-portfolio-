// Author: Animesh Kumar Dubey

// Package cache is the semantic answer cache. An entry stores the question's
// embedding and the finished answer for one tenant and one corpus revision; a
// later question is a hit when its embedding's cosine similarity to a stored one
// reaches the threshold and its request fingerprint (k, mode, filters) is equal.
// Every ingest bumps the revision, and entries are keyed by revision, so an
// answer is never served from a corpus that has changed since.
package cache

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/embed"
)

// Entry is one cached answer.
type Entry struct {
	Question    string          `json:"question"`
	Vector      []float32       `json:"-"`
	Fingerprint string          `json:"fingerprint"`
	Revision    int64           `json:"revision"`
	Payload     json.RawMessage `json:"payload"`
	CreatedAt   time.Time       `json:"created_at"`
}

// Cache is implemented in memory and in Redis.
type Cache interface {
	// Lookup returns the most similar entry at or above threshold.
	Lookup(ctx context.Context, tenant string, revision int64, fingerprint string, vec []float32, threshold float64) (Entry, float64, bool, error)
	Store(ctx context.Context, tenant string, e Entry) error
	Kind() string
}

func best(entries []Entry, fingerprint string, vec []float32, threshold float64) (Entry, float64, bool) {
	var hit Entry
	bestSim := -1.0
	for _, e := range entries {
		if e.Fingerprint != fingerprint {
			continue
		}
		if sim := embed.Cosine(vec, e.Vector); sim >= threshold && sim > bestSim {
			hit, bestSim = e, sim
		}
	}
	return hit, bestSim, bestSim >= threshold
}

// Memory is an in-process cache with a bounded number of entries per tenant
// and revision, and a TTL.
type Memory struct {
	MaxEntries int
	TTL        time.Duration
	Now        func() time.Time

	mu      sync.Mutex
	entries map[string][]Entry
}

// NewMemory returns an empty memory cache.
func NewMemory(maxEntries int, ttl time.Duration) *Memory {
	return &Memory{MaxEntries: maxEntries, TTL: ttl, Now: time.Now, entries: map[string][]Entry{}}
}

// Kind implements Cache.
func (m *Memory) Kind() string { return "memory" }

func memKey(tenant string, rev int64) string { return fmt.Sprintf("%s/%d", tenant, rev) }

// Lookup implements Cache.
func (m *Memory) Lookup(_ context.Context, tenant string, rev int64, fp string, vec []float32, threshold float64) (Entry, float64, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := memKey(tenant, rev)
	live := m.entries[key][:0]
	for _, e := range m.entries[key] {
		if m.TTL <= 0 || m.Now().Sub(e.CreatedAt) < m.TTL {
			live = append(live, e)
		}
	}
	m.entries[key] = live
	e, sim, ok := best(live, fp, vec, threshold)
	return e, sim, ok, nil
}

// Store implements Cache. Older revisions of the tenant are dropped.
func (m *Memory) Store(_ context.Context, tenant string, e Entry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if e.CreatedAt.IsZero() {
		e.CreatedAt = m.Now()
	}
	for r := e.Revision - 1; r >= 0 && r >= e.Revision-16; r-- {
		delete(m.entries, memKey(tenant, r))
	}
	key := memKey(tenant, e.Revision)
	list := append([]Entry{e}, m.entries[key]...)
	if m.MaxEntries > 0 && len(list) > m.MaxEntries {
		list = list[:m.MaxEntries]
	}
	m.entries[key] = list
	return nil
}

// Redis keeps entries in one list per tenant and revision:
// <prefix>cache:<tenant>:r<revision>, newest first, trimmed to MaxEntries and
// expiring TTL after the last write. Vectors are stored as little-endian float32.
type Redis struct {
	Client     redis.UniversalClient
	Prefix     string
	MaxEntries int
	TTL        time.Duration
}

// Kind implements Cache.
func (r *Redis) Kind() string { return "redis" }

func (r *Redis) key(tenant string, rev int64) string {
	return fmt.Sprintf("%scache:%s:r%d", r.Prefix, tenant, rev)
}

type redisEntry struct {
	Entry
	Vec string `json:"vec"`
}

// EncodeVector packs a vector as base64 of little-endian float32s.
func EncodeVector(v []float32) string {
	buf := make([]byte, 4*len(v))
	for i, x := range v {
		binary.LittleEndian.PutUint32(buf[4*i:], math.Float32bits(x))
	}
	return base64.StdEncoding.EncodeToString(buf)
}

// DecodeVector reverses EncodeVector.
func DecodeVector(s string) ([]float32, error) {
	buf, err := base64.StdEncoding.DecodeString(s)
	if err != nil || len(buf)%4 != 0 {
		return nil, fmt.Errorf("cache: bad vector encoding")
	}
	v := make([]float32, len(buf)/4)
	for i := range v {
		v[i] = math.Float32frombits(binary.LittleEndian.Uint32(buf[4*i:]))
	}
	return v, nil
}

// Lookup implements Cache.
func (r *Redis) Lookup(ctx context.Context, tenant string, rev int64, fp string, vec []float32, threshold float64) (Entry, float64, bool, error) {
	raw, err := r.Client.LRange(ctx, r.key(tenant, rev), 0, int64(max(r.MaxEntries, 1))-1).Result()
	if err != nil {
		return Entry{}, 0, false, err
	}
	entries := make([]Entry, 0, len(raw))
	for _, s := range raw {
		var re redisEntry
		if json.Unmarshal([]byte(s), &re) != nil {
			continue // a corrupt entry is skipped, never served
		}
		v, err := DecodeVector(re.Vec)
		if err != nil {
			continue
		}
		re.Entry.Vector = v
		entries = append(entries, re.Entry)
	}
	e, sim, ok := best(entries, fp, vec, threshold)
	return e, sim, ok, nil
}

// Store implements Cache with LPUSH, LTRIM and EXPIRE in one MULTI/EXEC.
func (r *Redis) Store(ctx context.Context, tenant string, e Entry) error {
	if e.CreatedAt.IsZero() {
		e.CreatedAt = time.Now().UTC()
	}
	data, err := json.Marshal(redisEntry{Entry: e, Vec: EncodeVector(e.Vector)})
	if err != nil {
		return err
	}
	key := r.key(tenant, e.Revision)
	_, err = r.Client.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.LPush(ctx, key, data)
		p.LTrim(ctx, key, 0, int64(max(r.MaxEntries, 1))-1)
		p.Expire(ctx, key, r.TTL)
		return nil
	})
	return err
}

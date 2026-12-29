// Author: Animesh Kumar Dubey

// Package cache is the semantic answer cache. An entry stores the question's
// embedding and the finished answer for one tenant and one corpus revision; a
// later question is a hit when its embedding's cosine similarity to a stored one
// reaches the threshold, its request fingerprint (k, mode, filters) is equal and
// the caller agrees that both ask the same thing: "reimbursed" and "not
// reimbursed" are close in every embedding.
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
	// Lookup returns the most similar entry at or above threshold whose question
	// same accepts.
	Lookup(ctx context.Context, tenant string, revision int64, fingerprint string, vec []float32, threshold float64, same func(question string) bool) (Entry, float64, bool, error)
	Store(ctx context.Context, tenant string, e Entry) error
	Kind() string
}

func best(entries []Entry, fingerprint string, vec []float32, threshold float64, same func(string) bool) (Entry, float64, bool) {
	var hit Entry
	bestSim := -1.0
	for _, e := range entries {
		if e.Fingerprint != fingerprint {
			continue
		}
		if sim := embed.Cosine(vec, e.Vector); sim >= threshold && sim > bestSim && same(e.Question) {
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
	entries map[string]map[int64][]Entry // tenant -> revision
}

// NewMemory returns an empty memory cache.
func NewMemory(maxEntries int, ttl time.Duration) *Memory {
	return &Memory{MaxEntries: maxEntries, TTL: ttl, Now: time.Now, entries: map[string]map[int64][]Entry{}}
}

// Kind implements Cache.
func (m *Memory) Kind() string { return "memory" }

// Lookup implements Cache.
func (m *Memory) Lookup(_ context.Context, tenant string, rev int64, fp string, vec []float32, threshold float64, same func(string) bool) (Entry, float64, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	list, found := m.entries[tenant][rev]
	if !found {
		return Entry{}, -1, false, nil
	}
	live := list[:0]
	for _, e := range list {
		if m.TTL <= 0 || m.Now().Sub(e.CreatedAt) < m.TTL {
			live = append(live, e)
		}
	}
	m.entries[tenant][rev] = live
	e, sim, ok := best(live, fp, vec, threshold, same)
	return e, sim, ok, nil
}

// Store implements Cache. Older revisions of the tenant are dropped.
func (m *Memory) Store(_ context.Context, tenant string, e Entry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if e.CreatedAt.IsZero() {
		e.CreatedAt = m.Now()
	}
	revs := m.entries[tenant]
	if revs == nil {
		revs = map[int64][]Entry{}
		m.entries[tenant] = revs
	}
	for r := range revs {
		if r < e.Revision {
			delete(revs, r)
		} else if r > e.Revision {
			return nil // the corpus changed while this answer was written
		}
	}
	list := append([]Entry{e}, revs[e.Revision]...)
	if m.MaxEntries > 0 && len(list) > m.MaxEntries {
		list = list[:m.MaxEntries]
	}
	revs[e.Revision] = list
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

// opTimeout bounds one cache operation: a Redis that accepts connections and does
// not answer must cost less than the answer it could save.
const opTimeout = 500 * time.Millisecond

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
func (r *Redis) Lookup(ctx context.Context, tenant string, rev int64, fp string, vec []float32, threshold float64, same func(string) bool) (Entry, float64, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()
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
	e, sim, ok := best(entries, fp, vec, threshold, same)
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
	ctx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()
	key := r.key(tenant, e.Revision)
	_, err = r.Client.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.LPush(ctx, key, data)
		p.LTrim(ctx, key, 0, int64(max(r.MaxEntries, 1))-1)
		p.Expire(ctx, key, r.TTL)
		return nil
	})
	return err
}

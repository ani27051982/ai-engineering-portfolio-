// Author: Animesh Kumar Dubey

// Package ratelimit limits query API requests per tenant with a token bucket:
// in process, or in Redis (one Lua script, so every API replica shares the
// tenant's bucket).
package ratelimit

import (
	"context"
	_ "embed"
	"math"
	"strconv"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// Decision is the outcome of one Allow call.
type Decision struct {
	Allowed bool
	// Remaining is the number of whole tokens left after this request.
	Remaining int
	// RetryAfter is how long until one token is available (when refused).
	RetryAfter time.Duration
}

// Limiter admits or refuses one request of a tenant.
type Limiter interface {
	Allow(ctx context.Context, tenant string) (Decision, error)
	Kind() string
}

// Memory is an in-process limiter.
type Memory struct {
	Rate  float64 // tokens per second
	Burst float64
	Now   func() time.Time

	mu      sync.Mutex
	buckets map[string]*bucket
}

type bucket struct {
	tokens float64
	at     time.Time
}

// NewMemory returns a limiter with rate tokens per second and the given burst.
func NewMemory(rate float64, burst int) *Memory {
	return &Memory{Rate: rate, Burst: float64(max(burst, 1)), Now: time.Now, buckets: map[string]*bucket{}}
}

// Kind implements Limiter.
func (m *Memory) Kind() string { return "memory" }

// Allow implements Limiter.
func (m *Memory) Allow(_ context.Context, tenant string) (Decision, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.Now()
	b := m.buckets[tenant]
	if b == nil {
		b = &bucket{tokens: m.Burst, at: now}
		m.buckets[tenant] = b
	}
	b.tokens = math.Min(m.Burst, b.tokens+now.Sub(b.at).Seconds()*m.Rate)
	b.at = now
	return take(&b.tokens, m.Rate), nil
}

func take(tokens *float64, rate float64) Decision {
	if *tokens >= 1 {
		*tokens--
		return Decision{Allowed: true, Remaining: int(*tokens)}
	}
	wait := time.Duration((1 - *tokens) / rate * float64(time.Second))
	return Decision{RetryAfter: wait}
}

//go:embed bucket.lua
var bucketLua string

var bucketScript = redis.NewScript(bucketLua)

// Redis is a limiter shared by every replica. Keys: <prefix>rl:<tenant>.
type Redis struct {
	Client redis.UniversalClient
	Prefix string
	Rate   float64
	Burst  int
}

// Kind implements Limiter.
func (r *Redis) Kind() string { return "redis" }

// Allow implements Limiter. The script uses the Redis server clock, so
// replicas with skewed clocks still share one bucket fairly.
func (r *Redis) Allow(ctx context.Context, tenant string) (Decision, error) {
	res, err := bucketScript.Run(ctx, r.Client, []string{r.Prefix + "rl:" + tenant},
		strconv.FormatFloat(r.Rate, 'f', -1, 64), r.Burst).Slice()
	if err != nil {
		return Decision{}, err
	}
	allowed, _ := res[0].(int64)
	remaining, _ := res[1].(int64)
	waitMS, _ := res[2].(int64)
	return Decision{Allowed: allowed == 1, Remaining: int(remaining), RetryAfter: time.Duration(waitMS) * time.Millisecond}, nil
}

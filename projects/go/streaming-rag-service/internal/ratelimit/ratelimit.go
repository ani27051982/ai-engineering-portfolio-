// Author: Animesh Kumar Dubey

// Package ratelimit is a per tenant token bucket: Burst tokens of capacity,
// refilled continuously at Rate tokens per second, each request taking one. The
// Redis implementation runs the whole read-refill-take-write step as one Lua
// script using the Redis server clock, so every API replica shares one bucket per
// tenant and clock skew between replicas does not matter.
package ratelimit

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// Decision is the outcome of one request.
type Decision struct {
	Allowed    bool
	Remaining  int
	RetryAfter time.Duration
	Limit      int
}

// Limiter decides whether a tenant may make a request.
type Limiter interface {
	Allow(ctx context.Context, tenant string, cost int) (Decision, error)
	Kind() string
}

// Params are the bucket size and refill rate.
type Params struct {
	Rate  float64 // tokens per second
	Burst int     // capacity
}

// Memory is an in-process token bucket per tenant.
type Memory struct {
	P   Params
	Now func() time.Time

	mu      sync.Mutex
	buckets map[string]*bucket
}

type bucket struct {
	tokens float64
	last   time.Time
}

// NewMemory returns a memory limiter.
func NewMemory(p Params) *Memory {
	return &Memory{P: p, Now: time.Now, buckets: map[string]*bucket{}}
}

// Kind implements Limiter.
func (m *Memory) Kind() string { return "memory" }

// Allow implements Limiter.
func (m *Memory) Allow(_ context.Context, tenant string, cost int) (Decision, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.Now()
	b := m.buckets[tenant]
	if b == nil {
		b = &bucket{tokens: float64(m.P.Burst), last: now}
		m.buckets[tenant] = b
	}
	elapsed := max(0, now.Sub(b.last).Seconds())
	b.tokens = math.Min(float64(m.P.Burst), b.tokens+elapsed*m.P.Rate)
	b.last = now
	d := Decision{Limit: m.P.Burst}
	if b.tokens >= float64(cost) {
		b.tokens -= float64(cost)
		d.Allowed = true
	} else {
		d.RetryAfter = time.Duration(math.Ceil((float64(cost)-b.tokens)/m.P.Rate*1000)) * time.Millisecond
	}
	d.Remaining = int(math.Floor(b.tokens))
	return d, nil
}

// tokenBucketScript: KEYS[1] = bucket hash; ARGV = capacity, rate per second, cost.
// Returns {allowed (0/1), remaining tokens (string), retry after in ms}.
const tokenBucketScript = `
local capacity = tonumber(ARGV[1])
local rate = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local state = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(state[1])
local ts = tonumber(state[2])
if tokens == nil or ts == nil then
  tokens = capacity
  ts = now
end
local elapsed = math.max(0, now - ts)
tokens = math.min(capacity, tokens + elapsed * rate / 1000)
local allowed = 0
local retry = 0
if tokens >= cost then
  tokens = tokens - cost
  allowed = 1
else
  retry = math.ceil((cost - tokens) * 1000 / rate)
end
redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', tostring(now))
redis.call('PEXPIRE', KEYS[1], math.ceil(capacity * 1000 / rate) + 1000)
return {allowed, tostring(tokens), retry}
`

var script = redis.NewScript(tokenBucketScript)

// Redis is the shared limiter. Keys: <prefix>rl:<tenant>.
type Redis struct {
	Client redis.UniversalClient
	Prefix string
	P      Params
}

// Kind implements Limiter.
func (r *Redis) Kind() string { return "redis" }

// opTimeout bounds one decision; the API lets the request through after it.
const opTimeout = 300 * time.Millisecond

// Allow implements Limiter. EVALSHA with a fallback to EVAL (go-redis Script.Run).
func (r *Redis) Allow(ctx context.Context, tenant string, cost int) (Decision, error) {
	ctx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()
	res, err := script.Run(ctx, r.Client, []string{r.Prefix + "rl:" + tenant},
		r.P.Burst, strconv.FormatFloat(r.P.Rate, 'f', -1, 64), cost).Slice()
	if err != nil {
		return Decision{}, err
	}
	if len(res) != 3 {
		return Decision{}, fmt.Errorf("ratelimit: unexpected script reply %v", res)
	}
	allowed, _ := res[0].(int64)
	remStr, _ := res[1].(string)
	retry, _ := res[2].(int64)
	rem, _ := strconv.ParseFloat(remStr, 64)
	return Decision{
		Allowed:    allowed == 1,
		Remaining:  int(math.Floor(rem)),
		RetryAfter: time.Duration(retry) * time.Millisecond,
		Limit:      r.P.Burst,
	}, nil
}

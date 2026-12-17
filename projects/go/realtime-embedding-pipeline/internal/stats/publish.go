// Publishes pipeline stats snapshots to Redis on an interval and reads recent
// ones back.
//
// Author: Animesh Kumar Dubey

package stats

import (
	"context"
	"encoding/json"
	"log/slog"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// Publisher writes a collector's snapshot to Redis every Interval, under
// <prefix>stats:<id> with a TTL, and registers the id in the sorted set
// <prefix>stats:instances scored by the time of the last write.
type Publisher struct {
	Client    redis.UniversalClient
	Prefix    string
	Collector *Collector
	Interval  time.Duration
	TTL       time.Duration
	Log       *slog.Logger
}

// Run publishes until ctx is done, then once more.
func (p *Publisher) Run(ctx context.Context) {
	iv := p.Interval
	if iv <= 0 {
		iv = 2 * time.Second
	}
	t := time.NewTicker(iv)
	defer t.Stop()
	for {
		if err := p.PublishOnce(ctx); err != nil && ctx.Err() == nil {
			p.Log.Warn("publish pipeline stats", "err", err)
		}
		select {
		case <-ctx.Done():
			fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
			_ = p.PublishOnce(fctx)
			cancel()
			return
		case <-t.C:
		}
	}
}

// PublishOnce writes one snapshot.
func (p *Publisher) PublishOnce(ctx context.Context) error {
	s := p.Collector.Snapshot()
	data, err := json.Marshal(s)
	if err != nil {
		return err
	}
	ttl := p.TTL
	if ttl <= 0 {
		ttl = time.Minute
	}
	pipe := p.Client.TxPipeline()
	pipe.Set(ctx, p.Prefix+"stats:"+s.ID, data, ttl)
	pipe.ZAdd(ctx, p.Prefix+"stats:instances", redis.Z{Score: float64(s.At.UnixMilli()), Member: s.ID})
	_, err = pipe.Exec(ctx)
	return err
}

// ReadRedis returns the snapshots written within maxAge, and prunes older ids.
func ReadRedis(ctx context.Context, c redis.UniversalClient, prefix string, maxAge time.Duration, now time.Time) ([]Snapshot, error) {
	set := prefix + "stats:instances"
	cutoff := strconv.FormatInt(now.Add(-maxAge).UnixMilli(), 10)
	if err := c.ZRemRangeByScore(ctx, set, "-inf", "("+cutoff).Err(); err != nil {
		return nil, err
	}
	ids, err := c.ZRange(ctx, set, 0, -1).Result()
	if err != nil || len(ids) == 0 {
		return nil, err
	}
	keys := make([]string, len(ids))
	for i, id := range ids {
		keys[i] = prefix + "stats:" + id
	}
	vals, err := c.MGet(ctx, keys...).Result()
	if err != nil {
		return nil, err
	}
	var out []Snapshot
	for _, v := range vals {
		s, ok := v.(string)
		if !ok {
			continue
		}
		var snap Snapshot
		if json.Unmarshal([]byte(s), &snap) == nil {
			out = append(out, snap)
		}
	}
	return out, nil
}

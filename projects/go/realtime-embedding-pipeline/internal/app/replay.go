// Runs the real pipeline over events through an in-process log and reports when
// every event has finished.
//
// Author: Animesh Kumar Dubey

package app

import (
	"context"
	"fmt"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/stats"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/stream"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/synth"
)

// ReplayResult is what an in-memory replay did.
type ReplayResult struct {
	Events   int            `json:"events"`
	Finished int64          `json:"finished"`
	Elapsed  time.Duration  `json:"elapsed_ns"`
	Stats    stats.Snapshot `json:"-"`
	Log      *stream.MemLog `json:"-"`
}

// ReplayInMemory runs the real pipeline over events through an in-process
// log with the configured number of partitions, into the app's store. With
// restamp, every event's source timestamp is set to the moment it is
// produced, so the measured lag is the pipeline's own. It returns when every
// event has left the pipeline.
func (a *App) ReplayInMemory(ctx context.Context, events []synth.Event, restamp bool, col *stats.Collector) (ReplayResult, error) {
	k := a.Cfg.Kafka
	log := stream.NewMemLog(k.Partitions)
	log.CreateTopic(k.EventsTopic(), k.Partitions)
	log.CreateTopic(k.UpdatedTopic(), k.Partitions)
	log.CreateTopic(k.DLTTopic(), 1)
	if col == nil {
		col = stats.NewCollector("replay")
	}
	cons := log.Consumer(k.ConsumerGroup, k.EventsTopic())
	cons.PollWait = 20 * time.Millisecond
	p := a.NewPipeline(a.PipelineConfig(k.ConsumerGroup), cons, log.Producer(), col)

	start := time.Now()
	recs := make([]stream.Record, len(events))
	now := time.Now()
	for i, e := range events {
		v := []byte(e.Value)
		if restamp {
			v = synth.Restamp(v, now)
		}
		recs[i] = stream.Record{Topic: k.EventsTopic(), Key: []byte(e.Key), Value: v, Headers: e.Headers}
	}
	if err := log.Producer().Produce(ctx, recs...); err != nil {
		return ReplayResult{}, err
	}
	res, err := run(ctx, p, int64(len(events)))
	res.Events, res.Elapsed, res.Stats, res.Log = len(events), time.Since(start), col.Snapshot(), log
	return res, err
}

type finisher interface {
	Run(ctx context.Context) error
	Finished() int64
}

func run(ctx context.Context, p finisher, n int64) (ReplayResult, error) {
	rctx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- p.Run(rctx) }()
	t := time.NewTicker(2 * time.Millisecond)
	defer t.Stop()
	for p.Finished() < n {
		select {
		case err := <-done:
			if err == nil {
				err = fmt.Errorf("pipeline stopped after %d of %d events", p.Finished(), n)
			}
			return ReplayResult{Finished: p.Finished()}, err
		case <-ctx.Done():
			cancel()
			<-done
			return ReplayResult{Finished: p.Finished()}, ctx.Err()
		case <-t.C:
		}
	}
	cancel()
	err := <-done
	return ReplayResult{Finished: p.Finished()}, err
}

// Benchmark phases that measure backlog drain speed and steady-rate event-to-
// searchable lag.
//
// Author: Animesh Kumar Dubey

package app

import (
	"context"
	"math"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/stats"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/stream"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/synth"
)

// PhaseReport is one benchmark phase.
type PhaseReport struct {
	Phase         string                   `json:"phase"`
	Events        int                      `json:"events"`
	TargetRate    float64                  `json:"target_rate_eps,omitempty"`
	ElapsedS      float64                  `json:"elapsed_s"`
	ThroughputEPS float64                  `json:"throughput_eps"`
	Lag           stats.Summary            `json:"event_to_searchable_lag"`
	Stages        map[string]stats.Summary `json:"stage_latency"`
	Counters      map[string]int64         `json:"counters"`
}

func phaseReport(name string, events int, elapsed time.Duration, snap stats.Snapshot) PhaseReport {
	r := PhaseReport{Phase: name, Events: events, ElapsedS: round3(elapsed.Seconds()), Lag: snap.Lag.Summarize(),
		Stages: map[string]stats.Summary{}, Counters: snap.Counters}
	if s := elapsed.Seconds(); s > 0 {
		r.ThroughputEPS = math.Round(float64(events) / s)
	}
	for k, h := range snap.Stages {
		r.Stages[k] = h.Summarize()
	}
	return r
}

func round3(x float64) float64 { return math.Round(x*1000) / 1000 }

// BenchBacklog produces every event at once and measures how fast the
// pipeline drains the backlog. The lag it reports includes queueing behind
// the backlog, so it is not the freshness of a steady stream.
func (a *App) BenchBacklog(ctx context.Context, events []synth.Event) (PhaseReport, error) {
	res, err := a.ReplayInMemory(ctx, events, true, stats.NewCollector("bench-backlog"))
	if err != nil {
		return PhaseReport{}, err
	}
	return phaseReport("backlog", len(events), res.Elapsed, res.Stats), nil
}

// BenchSteady produces events at rate per second, stamping each with the
// moment it is produced, and measures event-to-searchable lag under that load.
func (a *App) BenchSteady(ctx context.Context, events []synth.Event, rate float64) (PhaseReport, error) {
	return a.BenchSteadyWith(ctx, events, rate, stats.NewCollector("bench-steady"))
}

// BenchSteadyWith is BenchSteady recording into col (serve --demo shows it live).
func (a *App) BenchSteadyWith(ctx context.Context, events []synth.Event, rate float64, col *stats.Collector) (PhaseReport, error) {
	k := a.Cfg.Kafka
	log := stream.NewMemLog(k.Partitions)
	log.CreateTopic(k.EventsTopic(), k.Partitions)
	log.CreateTopic(k.UpdatedTopic(), k.Partitions)
	log.CreateTopic(k.DLTTopic(), 1)
	cons := log.Consumer(k.ConsumerGroup, k.EventsTopic())
	cons.PollWait = 5 * time.Millisecond
	p := a.NewPipeline(a.PipelineConfig(k.ConsumerGroup), cons, log.Producer(), col)

	pctx, cancel := context.WithCancel(ctx)
	defer cancel()
	prodErr := make(chan error, 1)
	start := time.Now()
	go func() {
		prod := log.Producer()
		interval := time.Duration(float64(time.Second) / rate)
		for i, e := range events {
			if d := time.Until(start.Add(time.Duration(i) * interval)); d > 0 {
				select {
				case <-time.After(d):
				case <-pctx.Done():
					prodErr <- pctx.Err()
					return
				}
			}
			v := synth.Restamp(e.Value, time.Now())
			if err := prod.Produce(pctx, stream.Record{Topic: k.EventsTopic(), Key: []byte(e.Key), Value: v, Headers: e.Headers}); err != nil {
				prodErr <- err
				return
			}
		}
		prodErr <- nil
	}()
	_, err := run(ctx, p, int64(len(events)))
	if err != nil {
		return PhaseReport{}, err
	}
	if err := <-prodErr; err != nil {
		return PhaseReport{}, err
	}
	r := phaseReport("steady", len(events), time.Since(start), col.Snapshot())
	r.TargetRate = rate
	return r, nil
}

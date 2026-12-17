//go:build integration

// Integration tests of the pipeline on Kafka, Postgres and Redis, covering
// store outages and rebalances.
//
// Author: Animesh Kumar Dubey

package app

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/api"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/config"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/domain"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/embed"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/stats"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/store"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/stream"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/synth"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/testenv"
)

type env struct {
	cfg config.Config
	k   config.Kafka
	ds  synth.Dataset
}

func setup(t *testing.T, tickets int) env {
	t.Helper()
	k := testenv.Kafka(t, 3)
	schema := testenv.Schema(t)
	_, prefix := testenv.Redis(t)
	vars := map[string]string{
		"DATABASE_URL": testenv.DatabaseURL(), "DB_SCHEMA": schema, "REDIS_URL": testenv.RedisURL(),
		"REDIS_KEY_PREFIX": prefix, "KAFKA_BOOTSTRAP_SERVERS": strings.Join(k.Brokers, ","),
		"KAFKA_TOPIC_PREFIX": k.TopicPrefix, "KAFKA_CONSUMER_GROUP": k.ConsumerGroup, "KAFKA_PARTITIONS": "3",
		"EMB_API_KEYS": "it-key-0001=demo,it-key-0002=other", "EMB_OPERATOR_TENANTS": "demo",
		"COMMIT_INTERVAL": "200ms", "RETRY_BASE": "10ms", "RETRY_MAX": "50ms", "RETRY_MAX_ATTEMPTS": "3",
		"LOG_LEVEL": "warn",
	}
	cfg, err := config.Load(func(k string) string { return vars[k] })
	if err != nil {
		t.Fatal(err)
	}
	opt := synth.DefaultOptions()
	opt.Tickets = tickets
	ds := synth.Generate(opt)
	prod, err := stream.NewKafkaProducer(cfg.Kafka, "it-gen")
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	var recs []stream.Record
	for _, e := range ds.Events {
		recs = append(recs, stream.Record{Topic: cfg.Kafka.EventsTopic(), Key: []byte(e.Key),
			Value: synth.Restamp(e.Value, time.Now()), Headers: e.Headers})
	}
	if err := prod.Produce(context.Background(), recs...); err != nil {
		t.Fatal(err)
	}
	return env{cfg: cfg, k: cfg.Kafka, ds: ds}
}

func build(t *testing.T, cfg config.Config, opt Options) *App {
	t.Helper()
	a, err := Build(context.Background(), cfg, slog.New(slog.DiscardHandler), opt)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(a.Close)
	return a
}

// runKafka runs a pipeline over Kafka until n records finished (n < 0: for d) and returns its collector.
func runKafka(t *testing.T, a *App, n int64, d time.Duration) (*stats.Collector, error) {
	t.Helper()
	k := a.Cfg.Kafka
	src, err := stream.NewKafkaSource(k, k.ConsumerGroup, []string{k.EventsTopic()})
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	prod, err := stream.NewKafkaProducer(k, "it-pipeline")
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	col := stats.NewCollector("it")
	p := a.NewPipeline(a.PipelineConfig(k.ConsumerGroup), src, prod, col)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- p.Run(ctx) }()
	deadline := time.After(d)
	for {
		if n >= 0 && p.Finished() >= n {
			cancel()
			return col, <-done
		}
		select {
		case err := <-done:
			return col, err
		case <-deadline:
			cancel()
			err := <-done
			if n >= 0 {
				t.Fatalf("finished %d of %d records in %v", p.Finished(), n, d)
			}
			return col, err
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func topicCount(t *testing.T, k config.Kafka, topic string) int64 {
	cl, err := kgo.NewClient(kgo.SeedBrokers(k.Brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ends, err := kadm.NewClient(cl).ListEndOffsets(context.Background(), topic)
	if err != nil {
		t.Fatal(err)
	}
	var n int64
	ends.Each(func(o kadm.ListedOffset) { n += o.Offset })
	return n
}

func TestEndToEndKafkaPostgresRedis(t *testing.T) {
	e := setup(t, 60)
	a := build(t, e.cfg, Options{})
	col, err := runKafka(t, a, int64(len(e.ds.Events)), 60*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	c := col.Snapshot().Counters
	written := c[stats.Upserted] + c[stats.Deleted]
	if c[stats.DeadLettered] != int64(e.ds.Stats.Poison) {
		t.Errorf("dead letters %d, want %d", c[stats.DeadLettered], e.ds.Stats.Poison)
	}
	if got := topicCount(t, e.k, e.k.UpdatedTopic()); got != written {
		t.Errorf("index.updated has %d records, want %d", got, written)
	}
	if got := topicCount(t, e.k, e.k.DLTTopic()); got != int64(e.ds.Stats.Poison) {
		t.Errorf("DLT has %d records, want %d", got, e.ds.Stats.Poison)
	}
	// every partition committed to its end
	cl, _ := kgo.NewClient(kgo.SeedBrokers(e.k.Brokers...))
	adm := kadm.NewClient(cl)
	ends, _ := adm.ListEndOffsets(context.Background(), e.k.EventsTopic())
	committed, err := adm.FetchOffsets(context.Background(), e.k.ConsumerGroup)
	cl.Close()
	if err != nil {
		t.Fatal(err)
	}
	ends.Each(func(o kadm.ListedOffset) {
		got, ok := committed.Lookup(o.Topic, o.Partition)
		if !ok || got.At != o.Offset {
			t.Errorf("partition %d committed %v, end %d", o.Partition, got.At, o.Offset)
		}
	})
	// the index matches the labels
	ctx := context.Background()
	for key := range e.ds.Labels.Kind {
		tenant, id, _ := strings.Cut(key, "/")
		ent, err := a.Store.Get(ctx, tenant, id)
		if err != nil || ent.Deleted != e.ds.Labels.Deleted[key] {
			t.Fatalf("%s: %+v %v", key, ent.Deleted, err)
		}
	}

	// a restarted member with the same group has nothing to redo
	col2, err := runKafka(t, build(t, e.cfg, Options{}), -1, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if got := col2.Get(stats.Received); got != 0 {
		t.Errorf("restart re-read %d committed records", got)
	}

	// the API over the same store and Redis
	pub := &stats.Publisher{Client: a.Redis, Prefix: e.cfg.RedisKeyPrefix, Collector: col, TTL: time.Minute}
	if err := pub.PublishOnce(ctx); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer((&api.Server{Query: a.Query, Store: a.Store, Limiter: a.Limiter, Metrics: a.Metrics,
		Log: slog.New(slog.DiscardHandler), APIKeys: e.cfg.APIKeys, Operator: e.cfg.OperatorTenants,
		Redis: a.Redis, RedisPrefix: e.cfg.RedisKeyPrefix}).Handler())
	defer srv.Close()
	call := func(method, path string, body any, out any) int {
		var rd *bytes.Reader
		if body != nil {
			b, _ := json.Marshal(body)
			rd = bytes.NewReader(b)
		} else {
			rd = bytes.NewReader(nil)
		}
		req, _ := http.NewRequest(method, srv.URL+path, rd)
		req.Header.Set("X-API-Key", "it-key-0001")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if out != nil {
			_ = json.NewDecoder(resp.Body).Decode(out)
		}
		return resp.StatusCode
	}
	var sr struct{ Hits []domain.Hit }
	if code := call("POST", "/v1/search", map[string]any{"query": "charged twice for the renewal", "filter": map[string]any{"category": "billing"}}, &sr); code != 200 || len(sr.Hits) == 0 {
		t.Fatalf("search %d %+v", code, sr)
	}
	var st api.StatsResponse
	if code := call("GET", "/v1/stats", nil, &st); code != 200 || st.Pipeline.Instances != 1 || st.Pipeline.Lag.Count == 0 || st.Index.Tickets == 0 {
		t.Fatalf("stats %d %+v", code, st)
	}
	var dl api.DLQList
	if code := call("GET", "/v1/dlq", nil, &dl); code != 200 || !dl.IncludesUnattributed {
		t.Fatalf("dlq %d %+v", code, dl)
	}
}

// outage fails every write until healed.
type outage struct {
	store.Store
	down bool
}

func (o *outage) Apply(ctx context.Context, r domain.IndexRecord) (domain.ApplyResult, error) {
	if o.down {
		return domain.ApplyResult{}, errors.New("connection refused")
	}
	return o.Store.Apply(ctx, r)
}

func TestStoreOutageStopsThePipelineAndTheNextMemberRedoesTheWork(t *testing.T) {
	e := setup(t, 20)
	healthy := build(t, e.cfg, Options{})
	broken := &outage{Store: healthy.Store, down: true}
	a := build(t, e.cfg, Options{Store: broken})
	if _, err := runKafka(t, a, -1, 30*time.Second); err == nil {
		t.Fatal("the pipeline kept running through a store outage")
	}
	cl, _ := kgo.NewClient(kgo.SeedBrokers(e.k.Brokers...))
	committed, _ := kadm.NewClient(cl).FetchOffsets(context.Background(), e.k.ConsumerGroup)
	cl.Close()
	committed.Each(func(o kadm.OffsetResponse) {
		if o.At > 0 {
			t.Errorf("committed %d on partition %d during the outage", o.At, o.Partition)
		}
	})
	col, err := runKafka(t, healthy, int64(len(e.ds.Events)), 60*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if col.Get(stats.Upserted) == 0 {
		t.Fatal("nothing was redone after the outage")
	}
}

type slowEmbedder struct {
	embed.Embedder
	d time.Duration
}

func (s slowEmbedder) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	time.Sleep(s.d * time.Duration(len(texts)))
	return s.Embedder.Embed(ctx, texts)
}

func TestTwoMembersRebalanceWithoutLosingRecords(t *testing.T) {
	e := setup(t, 300)
	a := build(t, e.cfg, Options{})
	b := build(t, e.cfg, Options{Store: a.Store})
	// slow the provider down (8 ms per text) so the second member joins while work is in flight
	a.Embedder = slowEmbedder{Embedder: a.Embedder, d: 30 * time.Millisecond}
	b.Embedder = slowEmbedder{Embedder: b.Embedder, d: 30 * time.Millisecond}
	k := e.k
	start := func(app *App) (*stats.Collector, func() error, func() int64) {
		// short heartbeats so the running member notices the join quickly
		src, err := stream.NewKafkaSource(k, k.ConsumerGroup, []string{k.EventsTopic()}, kgo.HeartbeatInterval(300*time.Millisecond))
		if err != nil {
			t.Fatal(err)
		}
		prod, err := stream.NewKafkaProducer(k, "it-pipeline")
		if err != nil {
			t.Fatal(err)
		}
		col := stats.NewCollector("it")
		p := app.NewPipeline(app.PipelineConfig(k.ConsumerGroup), src, prod, col)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- p.Run(ctx) }()
		return col, func() error {
			cancel()
			err := <-done
			src.Close()
			prod.Close()
			return err
		}, p.Finished
	}
	_, stopA, finA := start(a)
	for finA() < 20 {
		time.Sleep(5 * time.Millisecond)
	}
	_, stopB, finB := start(b) // joins mid-stream: partitions move while records are in flight
	deadline := time.Now().Add(60 * time.Second)
	cl, _ := kgo.NewClient(kgo.SeedBrokers(k.Brokers...))
	defer cl.Close()
	adm := kadm.NewClient(cl)
	ends, _ := adm.ListEndOffsets(context.Background(), k.EventsTopic())
	for {
		committed, _ := adm.FetchOffsets(context.Background(), k.ConsumerGroup)
		all := true
		ends.Each(func(o kadm.ListedOffset) {
			if got, ok := committed.Lookup(o.Topic, o.Partition); !ok || got.At != o.Offset {
				all = false
			}
		})
		if all {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("offsets not committed to the end; finished a=%d b=%d", finA(), finB())
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err := stopB(); err != nil {
		t.Fatal(err)
	}
	if err := stopA(); err != nil {
		t.Fatal(err)
	}
	if finA()+finB() < int64(len(e.ds.Events)) {
		t.Fatalf("finished %d+%d of %d", finA(), finB(), len(e.ds.Events))
	}
	ctx := context.Background()
	for key := range e.ds.Labels.Kind {
		tenant, id, _ := strings.Cut(key, "/")
		ent, err := a.Store.Get(ctx, tenant, id)
		if err != nil || ent.Deleted != e.ds.Labels.Deleted[key] {
			t.Fatalf("%s: deleted=%v %v", key, ent.Deleted, err)
		}
	}
	t.Logf("member a finished %d, member b finished %d (redelivered after the rebalance: %d)",
		finA(), finB(), finA()+finB()-int64(len(e.ds.Events)))
}

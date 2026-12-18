//go:build integration

// Tests for the commands that need the real services: migrate against
// Postgres, topics against Kafka, and the worker consuming from Kafka into
// Postgres while it serves /healthz and /metrics.
//
// Author: Animesh Kumar Dubey

package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/testenv"
)

func TestMigrateCommandAppliesThenReportsUpToDate(t *testing.T) {
	offline(t)
	t.Setenv("DATABASE_URL", testenv.DatabaseURL())
	t.Setenv("DB_SCHEMA", testenv.Schema(t))

	code, out, errOut := runCmd(t, "migrate")
	if code != 0 || !strings.HasPrefix(out, "migrations applied: [") {
		t.Fatalf("first migrate: %d %q %q", code, out, errOut)
	}
	code, out, errOut = runCmd(t, "migrate")
	if code != 0 || out != "migrations: up to date\n" {
		t.Fatalf("second migrate: %d %q %q", code, out, errOut)
	}
}

func TestTopicsCommandCreatesTheServiceTopics(t *testing.T) {
	offline(t)
	prefix := "rag.it-" + testenv.Suffix() + "."
	t.Setenv("KAFKA_BOOTSTRAP_SERVERS", strings.Join(testenv.KafkaBrokers(), ","))
	t.Setenv("KAFKA_TOPIC_PREFIX", prefix)
	t.Setenv("KAFKA_PARTITIONS", "1")
	t.Cleanup(func() {
		cl, err := kgo.NewClient(kgo.SeedBrokers(testenv.KafkaBrokers()...))
		if err != nil {
			t.Logf("cleanup: %v", err)
			return
		}
		defer cl.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		adm := kadm.NewClient(cl)
		topics, err := adm.ListTopics(ctx)
		if err != nil {
			t.Logf("cleanup: %v", err)
			return
		}
		var mine []string
		for _, name := range topics.Names() {
			if strings.HasPrefix(name, prefix) {
				mine = append(mine, name)
			}
		}
		if rs, err := adm.DeleteTopics(ctx, mine...); err == nil {
			if err := rs.Error(); err != nil && !errors.Is(err, kerr.UnknownTopicOrPartition) {
				t.Logf("delete topics: %v", err)
			}
		}
	})

	for i := 0; i < 2; i++ { // creating topics that exist already is not an error
		code, out, errOut := runCmd(t, "topics")
		if code != 0 {
			t.Fatalf("topics run %d: %d %q", i, code, errOut)
		}
		for _, name := range []string{"document.submitted", "document.indexed", "document.submitted.dlt"} {
			if !strings.Contains(out, "topic "+prefix+name+": 1 partitions") {
				t.Fatalf("topics run %d: %s missing in %q", i, name, out)
			}
		}
	}
}

func TestWorkerServesHealthAndStopsCleanly(t *testing.T) {
	offline(t)
	k := testenv.Kafka(t)
	t.Setenv("DATABASE_URL", testenv.DatabaseURL())
	t.Setenv("DB_SCHEMA", testenv.Schema(t))
	t.Setenv("DB_AUTO_MIGRATE", "true")
	t.Setenv("KAFKA_BOOTSTRAP_SERVERS", strings.Join(k.Brokers, ","))
	t.Setenv("KAFKA_TOPIC_PREFIX", k.TopicPrefix)
	t.Setenv("KAFKA_CONSUMER_GROUP", k.ConsumerGroup)
	addr := freeAddr(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan int, 1)
	var errOut strings.Builder
	go func() { done <- run(ctx, []string{"worker", "--addr", addr}, io.Discard, &errOut) }()

	get := func(path string) (int, string) {
		resp, err := http.Get("http://" + addr + path)
		if err != nil {
			return 0, ""
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(body)
	}
	testenv.Eventually(t, 60*time.Second, "worker /healthz", func() bool {
		code, body := get("/healthz")
		return code == http.StatusOK && body == "ok\n"
	})
	if code, body := get("/metrics"); code != http.StatusOK || !strings.Contains(body, "# TYPE") {
		t.Fatalf("/metrics: %d", code)
	}

	cancel()
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("worker exit %d: %s", code, errOut.String())
		}
	case <-time.After(30 * time.Second):
		t.Fatal("worker did not stop after cancel")
	}
}

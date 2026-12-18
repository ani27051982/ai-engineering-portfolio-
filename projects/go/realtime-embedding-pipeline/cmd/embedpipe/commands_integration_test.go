//go:build integration

// Integration tests for the service subcommands against the real Postgres,
// Redis and Kafka: migrate, topics, generate and replay to Kafka, and the
// pipeline consumer with its ops endpoints.
//
// Author: Animesh Kumar Dubey

package main

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/testenv"
)

func serviceEnv(t *testing.T) {
	t.Helper()
	clearEnv(t)
	k := testenv.Kafka(t, 2)
	_, prefix := testenv.Redis(t)
	t.Setenv("DATABASE_URL", testenv.DatabaseURL())
	t.Setenv("DB_SCHEMA", testenv.Schema(t))
	t.Setenv("REDIS_URL", testenv.RedisURL())
	t.Setenv("REDIS_KEY_PREFIX", prefix)
	t.Setenv("KAFKA_BOOTSTRAP_SERVERS", strings.Join(k.Brokers, ","))
	t.Setenv("KAFKA_TOPIC_PREFIX", k.TopicPrefix)
	t.Setenv("KAFKA_CONSUMER_GROUP", k.ConsumerGroup)
	t.Setenv("KAFKA_PARTITIONS", "2")
	t.Setenv("STATS_INTERVAL", "100ms")
}

func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

func TestMigrateAndTopicsCommands(t *testing.T) {
	serviceEnv(t)
	applied := func() []int {
		t.Helper()
		code, out, errs := runCLI(t, "migrate")
		var res struct{ Applied []int }
		if code != 0 || json.Unmarshal([]byte(out), &res) != nil {
			t.Fatalf("migrate %d %s %s", code, out, errs)
		}
		return res.Applied
	}
	if got := applied(); len(got) == 0 {
		t.Fatal("first migrate applied nothing")
	}
	if got := applied(); len(got) != 0 {
		t.Fatalf("second migrate applied %v", got)
	}
	if code, out, errs := runCLI(t, "topics"); code != 0 || !strings.Contains(out, "events") {
		t.Fatalf("topics %d %s %s", code, out, errs)
	}
	t.Setenv("DATABASE_URL", "postgresql://nobody@127.0.0.1:1/none?connect_timeout=1")
	if code, _, _ := runCLI(t, "migrate"); code != 1 {
		t.Fatal("unreachable database")
	}
}

func TestGenerateReplayAndPipelineThroughKafka(t *testing.T) {
	serviceEnv(t)
	t.Setenv("KAFKA_CREATE_TOPICS", "true")
	dir := t.TempDir()
	file := filepath.Join(dir, "s.jsonl")
	if code, _, errs := runCLI(t, "generate", "--tickets", "8", "--out", file, "--kafka"); code != 0 {
		t.Fatalf("generate --kafka: %s", errs)
	}
	if code, out, errs := runCLI(t, "replay", "--in", file, "--kafka", "--rate", "500"); code != 0 || !strings.Contains(out, `"produced"`) {
		t.Fatalf("replay --kafka: %d %s %s", code, out, errs)
	}

	addr := freeAddr(t)
	t.Setenv("EMB_PIPELINE_ADDR", addr)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan int, 1)
	var errb syncBuffer
	go func() { done <- run(ctx, []string{"pipeline"}, io.Discard, &errb) }()
	defer func() {
		cancel()
		select {
		case code := <-done:
			if code != 0 {
				t.Errorf("pipeline exited with %d: %s", code, errb.String())
			}
		case <-time.After(60 * time.Second):
			t.Error("pipeline did not stop")
		}
	}()

	get := func(path string) (int, string) {
		resp, err := http.Get("http://" + addr + path)
		if err != nil {
			return 0, err.Error()
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	deadline := time.Now().Add(90 * time.Second)
	for {
		code, out, _ := runCLI(t, "search", "--query", "charged twice", "--k", "3")
		if code == 0 && strings.Contains(out, `"entity_id"`) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("nothing indexed: %s / %s", out, errb.String())
		}
		time.Sleep(300 * time.Millisecond)
	}
	for _, path := range []string{"/healthz", "/readyz"} {
		if code, body := get(path); code != http.StatusOK || body != "ok\n" {
			t.Fatalf("%s: %d %s", path, code, body)
		}
	}
	if code, body := get("/metrics"); code != http.StatusOK || !strings.Contains(body, "go_goroutines") {
		t.Fatalf("metrics: %d", code)
	}
}

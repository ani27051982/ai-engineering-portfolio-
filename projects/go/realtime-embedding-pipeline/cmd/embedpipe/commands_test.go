// Tests for the serve, healthcheck and service subcommands without Kafka or
// Postgres: the demo server end to end, flag and setting errors, and the
// helpers that read and write stream files.
//
// Author: Animesh Kumar Dubey

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/config"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/synth"
)

// syncBuffer is a bytes.Buffer safe for the server goroutine and the test.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

var listeningRe = regexp.MustCompile(`"msg":"listening","addr":"([^"]+)"`)

// startServe runs the serve command in the background and returns its base URL.
func startServe(t *testing.T, args ...string) (string, *syncBuffer, <-chan int) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	var out, errb syncBuffer
	done := make(chan int, 1)
	go func() { done <- run(ctx, append([]string{"serve"}, args...), &out, &errb) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(30 * time.Second):
			t.Error("serve did not stop")
		}
	})
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if m := listeningRe.FindStringSubmatch(errb.String()); m != nil {
			return "http://" + m[1], &errb, done
		}
		select {
		case code := <-done:
			t.Fatalf("serve exited with %d: %s", code, errb.String())
		case <-time.After(20 * time.Millisecond):
		}
	}
	t.Fatalf("serve did not start: %s", errb.String())
	return "", nil, nil
}

func serveEnv(t *testing.T) {
	clearEnv(t)
	t.Setenv("LOG_LEVEL", "info")
	t.Setenv("EMB_HTTP_ADDR", "127.0.0.1:0")
	t.Setenv("EMB_API_KEYS", "test-key-0001=demo")
	t.Setenv("EMB_SHUTDOWN_TIMEOUT", "2s")
}

func TestServeDemoStreamAndHealthcheck(t *testing.T) {
	for _, rate := range []string{"0", "400"} {
		t.Run("rate "+rate, func(t *testing.T) {
			serveEnv(t)
			base, errb, _ := startServe(t, "--demo", "--demo-tickets", "20", "--demo-rate", rate)
			deadline := time.Now().Add(60 * time.Second)
			for !strings.Contains(errb.String(), "demo stream finished") {
				if time.Now().After(deadline) {
					t.Fatalf("demo stream did not finish: %s", errb.String())
				}
				time.Sleep(20 * time.Millisecond)
			}
			if code, _, errs := runCLI(t, "healthcheck", "--url", base+"/healthz"); code != 0 {
				t.Fatalf("healthcheck %d %s", code, errs)
			}
			req, _ := http.NewRequest(http.MethodGet, base+"/v1/stats", nil)
			req.Header.Set("Authorization", "Bearer test-key-0001")
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), `"stats_source":"local"`) {
				t.Fatalf("stats %d %s", resp.StatusCode, body)
			}
		})
	}
}

func TestServeWithoutDemo(t *testing.T) {
	serveEnv(t)
	base, _, _ := startServe(t)
	resp, err := http.Get(base + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatal(resp.Status)
	}
}

func TestServeErrors(t *testing.T) {
	serveEnv(t)
	if code, _, _ := runCLI(t, "serve", "--demo-tickets", "x"); code != 2 {
		t.Fatal("bad flag")
	}
	if code, _, _ := runCLI(t, "serve", "-h"); code != 0 {
		t.Fatal("help")
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	t.Setenv("EMB_HTTP_ADDR", ln.Addr().String())
	if code, _, errs := runCLI(t, "serve"); code != 1 || !strings.Contains(errs, "address already in use") {
		t.Fatalf("busy port: %d %s", code, errs)
	}
	t.Setenv("EMB_HTTP_ADDR", "127.0.0.1:0")
	t.Setenv("RATE_LIMIT_RPS", "nope")
	if code, _, errs := runCLI(t, "serve"); code != 1 || !strings.Contains(errs, "RATE_LIMIT_RPS") {
		t.Fatalf("bad setting: %d %s", code, errs)
	}
}

func TestServeHTTPStopsOnFatalError(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	fatal := make(chan error, 1)
	fatal <- errors.New("demo failed")
	err := serveHTTP(context.Background(), log, "127.0.0.1:0", http.NotFoundHandler(), time.Second, fatal)
	if err == nil || err.Error() != "demo failed" {
		t.Fatalf("got %v", err)
	}
}

func TestHealthcheckFailures(t *testing.T) {
	down := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "nope", http.StatusServiceUnavailable)
	}))
	defer down.Close()
	if code, _, errs := runCLI(t, "healthcheck", "--url", down.URL); code != 1 || !strings.Contains(errs, "503") {
		t.Fatalf("unhealthy: %d %s", code, errs)
	}
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := ln.Addr().String()
	ln.Close()
	if code, _, _ := runCLI(t, "healthcheck", "--url", "http://"+addr+"/healthz"); code != 1 {
		t.Fatal("closed port")
	}
	if code, _, _ := runCLI(t, "healthcheck", "--url", "://bad"); code != 1 {
		t.Fatal("bad url")
	}
	if code, _, _ := runCLI(t, "healthcheck", "extra"); code != 2 {
		t.Fatal("extra argument")
	}
}

func TestServiceCommandsNeedTheirServices(t *testing.T) {
	clearEnv(t)
	for _, c := range []struct {
		args []string
		want string
	}{
		{[]string{"pipeline"}, "KAFKA_BOOTSTRAP_SERVERS is empty"},
		{[]string{"topics"}, "KAFKA_BOOTSTRAP_SERVERS is empty"},
		{[]string{"migrate"}, "DATABASE_URL is empty"},
		{[]string{"generate", "--kafka"}, "KAFKA_BOOTSTRAP_SERVERS is empty"},
	} {
		if code, _, errs := runCLI(t, c.args...); code != 1 || !strings.Contains(errs, c.want) {
			t.Errorf("%v: %d %s", c.args, code, errs)
		}
	}
	for _, cmd := range []string{"pipeline", "topics", "migrate", "search", "bench", "eval", "replay"} {
		if code, _, _ := runCLI(t, cmd, "unexpected"); code != 2 {
			t.Errorf("%s with an argument: %d", cmd, code)
		}
	}
	t.Setenv("KAFKA_PARTITIONS", "0")
	for _, cmd := range []string{"pipeline", "topics", "migrate", "search", "bench", "eval"} {
		if code, _, errs := runCLI(t, cmd); code != 1 || !strings.Contains(errs, "KAFKA_PARTITIONS") {
			t.Errorf("%s with a bad setting: %d %s", cmd, code, errs)
		}
	}
}

func TestGenerateAndReplayErrors(t *testing.T) {
	clearEnv(t)
	dir := t.TempDir()
	if code, _, errs := runCLI(t, "generate"); code != 2 || !strings.Contains(errs, "--out") {
		t.Fatal(errs)
	}
	if code, _, _ := runCLI(t, "generate", "--tickets", "5", "--out", filepath.Join(dir, "missing", "s.jsonl")); code != 1 {
		t.Fatal("unwritable out")
	}
	if code, _, _ := runCLI(t, "generate", "--tickets", "5", "--out", filepath.Join(dir, "s.jsonl"), "--labels", filepath.Join(dir, "missing", "l.json")); code != 1 {
		t.Fatal("unwritable labels")
	}
	if code, _, errs := runCLI(t, "replay"); code != 2 || !strings.Contains(errs, "--in") {
		t.Fatal(errs)
	}
	if code, _, _ := runCLI(t, "replay", "--in", filepath.Join(dir, "nope.jsonl")); code != 1 {
		t.Fatal("missing file")
	}
	bad := filepath.Join(dir, "bad.jsonl")
	_ = os.WriteFile(bad, []byte("\n{not json}\n"), 0o644)
	if code, _, errs := runCLI(t, "replay", "--in", bad); code != 1 || !strings.Contains(errs, "line 2") {
		t.Fatal(errs)
	}
	good := filepath.Join(dir, "good.jsonl")
	if code, _, errs := runCLI(t, "generate", "--tickets", "5", "--out", good); code != 0 {
		t.Fatal(errs)
	}
	if code, _, errs := runCLI(t, "replay", "--in", good, "--kafka"); code != 1 || !strings.Contains(errs, "KAFKA_BOOTSTRAP_SERVERS") {
		t.Fatal(errs)
	}
	t.Setenv("KAFKA_PARTITIONS", "0")
	if code, _, _ := runCLI(t, "replay", "--in", good); code != 1 {
		t.Fatal("bad setting")
	}
	if code, _, _ := runCLI(t, "generate", "--tickets", "5", "--kafka"); code != 1 {
		t.Fatal("generate --kafka with a bad setting")
	}
}

func TestWriteHelpersReportErrors(t *testing.T) {
	dir := t.TempDir()
	if err := writeJSONFile(filepath.Join(dir, "x.json"), func() {}); err == nil {
		t.Fatal("unencodable value")
	}
	if err := writeEvents(filepath.Join(dir, "missing", "s.jsonl"), nil); err == nil {
		t.Fatal("unwritable path")
	}
	path := filepath.Join(dir, "s.jsonl")
	evs := synth.Generate(synth.Options{Seed: 1, Tickets: 3}).Events
	if err := writeEvents(path, evs); err != nil {
		t.Fatal(err)
	}
	back, err := readEvents(path)
	if err != nil || len(back) != len(evs) {
		t.Fatalf("%v %d/%d", err, len(back), len(evs))
	}
	if err := produceKafka(context.Background(), config.Kafka{}, evs, 0, false); err == nil {
		t.Fatal("no brokers")
	}
}

func TestBenchAndEvalWriteReports(t *testing.T) {
	clearEnv(t)
	dir := t.TempDir()
	benchOut, evalOut := filepath.Join(dir, "bench.json"), filepath.Join(dir, "eval.json")
	if code, _, errs := runCLI(t, "bench", "--tickets", "20", "--rate", "0", "--embed-tpm", "500000", "--json", benchOut); code != 0 {
		t.Fatal(errs)
	}
	if code, _, errs := runCLI(t, "eval", "--tickets", "40", "--json", evalOut, "--min-similar-p5", "1.01", "--min-similar-hit5", "1.01"); code != 1 ||
		!strings.Contains(errs, "precision@5") || !strings.Contains(errs, "hit@5") {
		t.Fatal(errs)
	}
	for _, p := range []string{benchOut, evalOut} {
		b, err := os.ReadFile(p)
		if err != nil || !json.Valid(b) {
			t.Fatalf("%s: %v", p, err)
		}
	}
	if code, _, _ := runCLI(t, "bench", "--tickets", "5", "--rate", "0", "--json", filepath.Join(dir, "missing", "b.json")); code != 1 {
		t.Fatal("unwritable bench report")
	}
	if code, _, _ := runCLI(t, "eval", "--tickets", "5", "--json", filepath.Join(dir, "missing", "e.json")); code != 1 {
		t.Fatal("unwritable eval report")
	}
	// --use-store evaluates the configured store as it is; a fresh in-memory one holds none of the labelled tickets.
	if code, _, errs := runCLI(t, "eval", "--tickets", "5", "--use-store"); code != 1 || !strings.Contains(errs, "not found") {
		t.Fatalf("%d %s", code, errs)
	}
}

func TestSearchFilters(t *testing.T) {
	clearEnv(t)
	code, out, errs := runCLI(t, "search", "--query", "refund", "--kind", "article", "--category", "billing")
	if code != 0 || !strings.Contains(out, `"hits"`) {
		t.Fatalf("%d %s %s", code, out, errs)
	}
	if code, _, _ := runCLI(t, "search", "--query", "x", "--kind", "bogus"); code != 1 {
		t.Fatal("bad kind")
	}
}

func TestNewLoggerFormats(t *testing.T) {
	var b bytes.Buffer
	newLogger(config.Config{LogLevel: "debug", LogFormat: "text"}, &b).Debug("hello")
	if !strings.Contains(b.String(), "msg=hello") {
		t.Fatal(b.String())
	}
}

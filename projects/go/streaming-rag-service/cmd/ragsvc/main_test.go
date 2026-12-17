// Tests for the ragsvc commands: dispatch, config errors, ask, ingest, eval,
// serve and healthcheck.
//
// Author: Animesh Kumar Dubey

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/eval"
)

const corpusDir = "../../data/corpus"

// offline clears any dependency the developer's shell may point at, so these
// tests always run in memory mode.
func offline(t *testing.T) {
	t.Helper()
	for _, k := range []string{"DATABASE_URL", "REDIS_URL", "KAFKA_BOOTSTRAP_SERVERS", "OPENAI_API_KEY", "ANTHROPIC_API_KEY",
		"EMBEDDINGS_PROVIDER", "LLM_PROVIDER", "QUERY_REWRITE", "RAG_SNAPSHOT_FILE", "INGEST_MODE"} {
		t.Setenv(k, "")
	}
	t.Setenv("LOG_LEVEL", "error")
}

func runCmd(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	var out, errOut bytes.Buffer
	code := run(context.Background(), args, &out, &errOut)
	return code, out.String(), errOut.String()
}

func TestRunDispatch(t *testing.T) {
	if code, out, _ := runCmd(t, "version"); code != 0 || !strings.HasPrefix(out, "ragsvc ") {
		t.Fatalf("version: %d %q", code, out)
	}
	if code, out, _ := runCmd(t); code != 2 || !strings.Contains(out, "Commands:") {
		t.Fatalf("no args: %d", code)
	}
	if code, _, _ := runCmd(t, "help"); code != 0 {
		t.Fatalf("help: %d", code)
	}
	if code, _, errOut := runCmd(t, "frobnicate"); code != 2 || !strings.Contains(errOut, `unknown command "frobnicate"`) {
		t.Fatalf("unknown: %d %q", code, errOut)
	}
	if code, _, _ := runCmd(t, "ask", "--no-such-flag"); code != 2 {
		t.Fatalf("bad flag: %d", code)
	}
	if code, _, _ := runCmd(t, "ask", "-h"); code != 0 {
		t.Fatalf("command help: %d", code)
	}
}

func TestConfigErrorsExitOne(t *testing.T) {
	offline(t)
	t.Setenv("MIN_SUPPORT", "2")
	code, _, errOut := runCmd(t, "ask", "--corpus", corpusDir, "anything")
	if code != 1 || !strings.Contains(errOut, "MIN_SUPPORT") {
		t.Fatalf("got %d %q", code, errOut)
	}
}

func TestAskCommand(t *testing.T) {
	offline(t)
	code, out, errOut := runCmd(t, "ask", "--corpus", corpusDir, "--stream=false", "--json",
		"How many approvals does a change to a tier 1 service need?")
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errOut)
	}
	var resp struct {
		Answer    string `json:"answer"`
		Refused   bool   `json:"refused"`
		Citations []struct {
			DocID string `json:"doc_id"`
		} `json:"citations"`
	}
	if err := json.Unmarshal([]byte(out), &resp); err != nil {
		t.Fatalf("output %q: %v", out, err)
	}
	if resp.Refused || len(resp.Citations) == 0 || !strings.Contains(resp.Answer, "[") {
		t.Fatalf("answer %+v", resp)
	}
	code, out, _ = runCmd(t, "ask", "--corpus", corpusDir, "Who is the chief executive officer of Larkspur?")
	if code != 0 || !strings.Contains(out, "I could not find this in the knowledge base.") {
		t.Fatalf("refusal: %d %q", code, out)
	}
	if code, _, _ := runCmd(t, "ask", "--corpus", corpusDir); code != 2 {
		t.Fatalf("missing question: %d", code)
	}
}

func TestIngestSavesSnapshot(t *testing.T) {
	offline(t)
	snap := filepath.Join(t.TempDir(), "kb.json")
	t.Setenv("RAG_SNAPSHOT_FILE", snap)
	code, out, errOut := runCmd(t, "ingest", "--corpus", corpusDir, "--tenant", "demo")
	if code != 0 || !strings.Contains(out, "35") {
		t.Fatalf("ingest: %d %q %q", code, out, errOut)
	}
	if fi, err := os.Stat(snap); err != nil || fi.Size() == 0 {
		t.Fatalf("snapshot: %v", err)
	}
	// ask reads the snapshot instead of a corpus.
	code, out, errOut = runCmd(t, "ask", "--tenant", "demo", "--stream=false", "On which days do backend release trains leave?")
	if code != 0 || strings.Contains(out, "could not find") {
		t.Fatalf("ask from snapshot: %d %q %q", code, out, errOut)
	}
}

// TestEvalCommand is the offline regression gate: it ingests the shipped corpus,
// scores the shipped question set and fails if quality drops below floors set
// well under the measured numbers in README.md.
func TestEvalCommand(t *testing.T) {
	if testing.Short() {
		t.Skip("eval runs the whole question set")
	}
	offline(t)
	report := filepath.Join(t.TempDir(), "report.json")
	code, out, errOut := runCmd(t, "eval", "--corpus", corpusDir, "--dataset", "../../data/eval/questions.json", "--out", report)
	if code != 0 {
		t.Fatalf("eval exit %d: %s", code, errOut)
	}
	if !strings.Contains(out, "hybrid+mmr") {
		t.Fatalf("table:\n%s", out)
	}
	b, err := os.ReadFile(report)
	if err != nil {
		t.Fatal(err)
	}
	var rep eval.Report
	if err := json.Unmarshal(b, &rep); err != nil {
		t.Fatal(err)
	}
	if rep.Documents != 35 || rep.Questions < 50 || len(rep.Retrieval) != 4 || rep.Answers == nil {
		t.Fatalf("report header %+v", rep)
	}
	for _, r := range rep.Retrieval {
		if r.RecallAt5 < 0.85 || r.RecallAt10 < 0.9 || r.MRR < 0.75 {
			t.Errorf("%s: recall@5 %.3f recall@10 %.3f mrr %.3f", r.Name, r.RecallAt5, r.RecallAt10, r.MRR)
		}
	}
	a := rep.Answers
	if a.CitationValidity < 0.99 || a.RefusalAccuracy < 0.85 || a.AnswerRate < 0.8 {
		t.Errorf("answers: validity %.3f refusal accuracy %.3f answer rate %.3f", a.CitationValidity, a.RefusalAccuracy, a.AnswerRate)
	}
}

func TestEvalRequiresSyncIngest(t *testing.T) {
	offline(t)
	t.Setenv("INGEST_MODE", "kafka")
	t.Setenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:1")
	code, _, errOut := runCmd(t, "eval", "--corpus", corpusDir, "--dataset", "../../data/eval/questions.json")
	if code != 1 || !strings.Contains(errOut, "INGEST_MODE=sync") {
		t.Fatalf("got %d %q", code, errOut)
	}
}

func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	return addr
}

func TestServeAnswersAndShutsDownGracefully(t *testing.T) {
	offline(t)
	addr := freeAddr(t)
	t.Setenv("RAG_HTTP_ADDR", addr)
	t.Setenv("RAG_API_KEYS", "serve-test-key-1=demo")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan int, 1)
	var errOut bytes.Buffer
	go func() { done <- run(ctx, []string{"serve", "--seed", corpusDir}, &bytes.Buffer{}, &errOut) }()

	base := "http://" + addr
	deadline := time.Now().Add(15 * time.Second)
	for {
		if code, _, _ := runCmd(t, "healthcheck", "--url", base+"/readyz"); code == 0 {
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("server did not become ready: %s", errOut.String())
		}
		time.Sleep(50 * time.Millisecond)
	}
	req, _ := http.NewRequest("POST", base+"/v1/ask", strings.NewReader(`{"question":"How much production traffic does the canary get and for how long?"}`))
	req.Header.Set("X-API-Key", "serve-test-key-1")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var body struct {
		Refused   bool  `json:"refused"`
		Citations []any `json:"citations"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&body)
	resp.Body.Close()
	if resp.StatusCode != 200 || body.Refused || len(body.Citations) == 0 {
		t.Fatalf("ask: %d %+v", resp.StatusCode, body)
	}
	cancel()
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("serve exited %d: %s", code, errOut.String())
		}
	case <-time.After(15 * time.Second):
		t.Fatal("serve did not shut down")
	}
}

func TestServeConfigChecks(t *testing.T) {
	offline(t)
	t.Setenv("RAG_API_KEYS", "")
	if code, _, errOut := runCmd(t, "serve"); code != 1 || !strings.Contains(errOut, "RAG_API_KEYS") {
		t.Fatalf("no keys: %d %q", code, errOut)
	}
	t.Setenv("RAG_API_KEYS", "serve-test-key-1=demo")
	if code, _, errOut := runCmd(t, "serve", "--with-worker"); code != 1 || !strings.Contains(errOut, "KAFKA_BOOTSTRAP_SERVERS") {
		t.Fatalf("worker without kafka: %d %q", code, errOut)
	}
	if code, _, errOut := runCmd(t, "worker"); code != 1 || !strings.Contains(errOut, "KAFKA") {
		t.Fatalf("worker command without kafka: %d %q", code, errOut)
	}
}

func TestHealthcheck(t *testing.T) {
	ok := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, "ok") }))
	defer ok.Close()
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(503) }))
	defer bad.Close()
	if code, _, _ := runCmd(t, "healthcheck", "--url", ok.URL); code != 0 {
		t.Fatalf("healthy: %d", code)
	}
	if code, _, _ := runCmd(t, "healthcheck", "--url", bad.URL); code != 1 {
		t.Fatalf("unhealthy: %d", code)
	}
	if code, _, _ := runCmd(t, "healthcheck", "--url", "http://"+freeAddr(t)); code != 1 {
		t.Fatalf("down: %d", code)
	}
}

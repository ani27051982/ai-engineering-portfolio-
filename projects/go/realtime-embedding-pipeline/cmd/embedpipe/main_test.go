// Tests for the embedpipe CLI: usage errors, generate, replay and search, the
// eval gate, bench and serve.
//
// Author: Animesh Kumar Dubey

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func runCLI(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	var out, errb bytes.Buffer
	code := run(context.Background(), args, &out, &errb)
	return code, out.String(), errb.String()
}

func clearEnv(t *testing.T) {
	for _, k := range []string{"DATABASE_URL", "REDIS_URL", "KAFKA_BOOTSTRAP_SERVERS", "OPENAI_API_KEY", "ANTHROPIC_API_KEY", "EMB_SNAPSHOT_FILE"} {
		t.Setenv(k, "")
	}
	t.Setenv("LOG_LEVEL", "error")
}

func TestUsageAndUnknownCommand(t *testing.T) {
	if code, out, _ := runCLI(t); code != 2 || !strings.Contains(out, "Commands:") {
		t.Fatal("usage")
	}
	if code, _, errs := runCLI(t, "nope"); code != 2 || !strings.Contains(errs, "unknown command") {
		t.Fatal("unknown command")
	}
	if code, out, _ := runCLI(t, "version"); code != 0 || !strings.HasPrefix(out, "embedpipe ") {
		t.Fatal("version")
	}
	if code, _, _ := runCLI(t, "generate", "--bogus"); code != 2 {
		t.Fatal("bad flag")
	}
}

func TestGenerateReplaySearch(t *testing.T) {
	clearEnv(t)
	dir := t.TempDir()
	stream, snap := filepath.Join(dir, "s.jsonl"), filepath.Join(dir, "index.json")
	code, out, errs := runCLI(t, "generate", "--tickets", "40", "--out", stream, "--labels", filepath.Join(dir, "l.json"))
	if code != 0 {
		t.Fatal(errs)
	}
	var st map[string]int
	_ = json.Unmarshal([]byte(out), &st)
	t.Setenv("EMB_SNAPSHOT_FILE", snap)
	code, out, errs = runCLI(t, "replay", "--in", stream)
	if code != 0 {
		t.Fatal(errs)
	}
	var rep struct {
		Events, Finished  int
		DeadLetterRecords int `json:"dead_letter_records"`
	}
	_ = json.Unmarshal([]byte(out), &rep)
	if rep.Events != st["events"] || rep.Finished != rep.Events || rep.DeadLetterRecords != st["poison"] {
		t.Fatalf("replay %+v vs %v", rep, st)
	}
	if _, err := os.Stat(snap); err != nil {
		t.Fatal("no snapshot")
	}
	code, out, errs = runCLI(t, "search", "--query", "charged twice", "--k", "3")
	if code != 0 || !strings.Contains(out, `"hits"`) || strings.Contains(out, `"hits": []`) {
		t.Fatalf("search %d %s %s", code, out, errs)
	}
}

func TestEvalGate(t *testing.T) {
	clearEnv(t)
	if code, out, errs := runCLI(t, "eval", "--tickets", "80", "--min-similar-hit5", "0.8", "--min-article-hit1", "0.7"); code != 0 {
		t.Fatalf("%s %s", out, errs)
	}
	if code, _, errs := runCLI(t, "eval", "--tickets", "80", "--min-article-hit1", "1.01"); code != 1 || !strings.Contains(errs, "quality gate failed") {
		t.Fatalf("gate did not fail: %s", errs)
	}
}

func TestBenchSmall(t *testing.T) {
	clearEnv(t)
	code, out, errs := runCLI(t, "bench", "--tickets", "40", "--rate", "400", "--steady-events", "40", "--chaos-every", "3")
	if code != 0 {
		t.Fatal(errs)
	}
	var rep BenchReport
	if err := json.Unmarshal([]byte(out), &rep); err != nil || len(rep.Phases) != 2 || rep.Phases[0].Counters["retries"] == 0 {
		t.Fatalf("%v %+v", err, rep)
	}
}

func TestServeNeedsAPIKeys(t *testing.T) {
	clearEnv(t)
	t.Setenv("EMB_API_KEYS", "")
	if code, _, errs := runCLI(t, "serve"); code != 1 || !strings.Contains(errs, "EMB_API_KEYS") {
		t.Fatal(errs)
	}
}

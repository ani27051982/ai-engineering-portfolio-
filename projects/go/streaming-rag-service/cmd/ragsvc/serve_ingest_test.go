// Tests for the serve and ingest commands' error paths and the snapshot they
// keep, in memory mode.
//
// Author: Animesh Kumar Dubey

package main

import (
	"bytes"
	"context"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestServeRejectsBadStartups(t *testing.T) {
	offline(t)
	t.Setenv("RAG_API_KEYS", "serve-test-key-1=demo")
	t.Setenv("RAG_HTTP_ADDR", freeAddr(t))
	if code, _, _ := runCmd(t, "serve", "--seed"); code != 2 {
		t.Fatalf("flag without value: %d", code)
	}
	if code, _, errOut := runCmd(t, "serve", "--seed", filepath.Join(t.TempDir(), "missing")); code != 1 || !strings.Contains(errOut, "seed:") {
		t.Fatalf("missing corpus: %d %q", code, errOut)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	t.Setenv("RAG_HTTP_ADDR", ln.Addr().String())
	if code, _, errOut := runCmd(t, "serve"); code != 1 || !strings.Contains(errOut, "address already in use") {
		t.Fatalf("busy port: %d %q", code, errOut)
	}
	t.Setenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:1")
	t.Setenv("INGEST_MODE", "kafka")
	if code, _, errOut := runCmd(t, "serve"); code != 1 || !strings.Contains(errOut, "needs --with-worker") {
		t.Fatalf("kafka ingest with the in-memory store: %d %q", code, errOut)
	}
}

func TestServeSavesTheSnapshotOnShutdown(t *testing.T) {
	offline(t)
	addr := freeAddr(t)
	snap := filepath.Join(t.TempDir(), "kb.json")
	t.Setenv("RAG_HTTP_ADDR", addr)
	t.Setenv("RAG_API_KEYS", "serve-test-key-1=demo")
	t.Setenv("RAG_SNAPSHOT_FILE", snap)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan int, 1)
	go func() { done <- run(ctx, []string{"serve", "--seed", corpusDir}, &bytes.Buffer{}, &bytes.Buffer{}) }()
	deadline := time.Now().Add(30 * time.Second)
	for {
		if code, _, _ := runCmd(t, "healthcheck", "--url", "http://"+addr+"/readyz"); code == 0 {
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatal("server did not become ready")
		}
		time.Sleep(50 * time.Millisecond)
	}
	cancel()
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("serve exited %d", code)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("serve did not stop")
	}
	if fi, err := os.Stat(snap); err != nil || fi.Size() == 0 {
		t.Fatalf("snapshot: %v", err)
	}
}

func TestIngestErrorsAndNotes(t *testing.T) {
	offline(t)
	if code, _, errOut := runCmd(t, "ingest", "--tenant", "Not A Tenant!"); code != 2 || !strings.Contains(errOut, "invalid tenant") {
		t.Fatalf("bad tenant: %d %q", code, errOut)
	}
	if code, _, _ := runCmd(t, "ingest", "--corpus", filepath.Join(t.TempDir(), "missing")); code != 1 {
		t.Fatal("missing corpus")
	}
	code, out, errOut := runCmd(t, "ingest", "--corpus", corpusDir)
	if code != 0 || !strings.Contains(out, "nothing was kept") {
		t.Fatalf("no snapshot file: %d %q %q", code, out, errOut)
	}
	notDir := filepath.Join(t.TempDir(), "file")
	_ = os.WriteFile(notDir, []byte("x"), 0o644)
	t.Setenv("RAG_SNAPSHOT_FILE", filepath.Join(notDir, "kb.json"))
	if code, _, _ := runCmd(t, "ingest", "--corpus", corpusDir); code != 1 {
		t.Fatal("snapshot under a file")
	}
	t.Setenv("RAG_SNAPSHOT_FILE", "")
	t.Setenv("CHUNK_MAX_TOKENS", "nope")
	if code, _, _ := runCmd(t, "ingest", "--corpus", corpusDir); code != 1 {
		t.Fatal("bad setting")
	}
}

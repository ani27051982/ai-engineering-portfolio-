// Tests for the hashing embedder, cosine edge cases, batching and the OpenAI
// embeddings client.
//
// Author: Animesh Kumar Dubey

package embed

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/httpx"
)

func norm(v []float32) float64 {
	var s float64
	for _, x := range v {
		s += float64(x) * float64(x)
	}
	return math.Sqrt(s)
}

func TestHashingIsDeterministicNormalisedAndSemanticish(t *testing.T) {
	h := NewHashing(256)
	vs, err := h.Embed(context.Background(), []string{
		"webhook deliveries are retried eight times",
		"how many times are webhook deliveries retried",
		"parental leave is twenty weeks",
		"",
	})
	if err != nil {
		t.Fatal(err)
	}
	again, _ := h.Embed(context.Background(), []string{"webhook deliveries are retried eight times"})
	if Cosine(vs[0], again[0]) < 0.999999 {
		t.Fatal("not deterministic")
	}
	if math.Abs(norm(vs[0])-1) > 1e-5 || len(vs[0]) != 256 {
		t.Fatalf("norm %.6f dim %d", norm(vs[0]), len(vs[0]))
	}
	if near, far := Cosine(vs[0], vs[1]), Cosine(vs[0], vs[2]); near <= far+0.2 {
		t.Fatalf("related %.3f vs unrelated %.3f", near, far)
	}
	if norm(vs[3]) != 0 {
		t.Fatal("empty text should embed to the zero vector")
	}
	if h.Name() != "hashing-stand-in-256" || h.Dim() != 256 {
		t.Fatal(h.Name())
	}
}

func TestCosineEdgeCases(t *testing.T) {
	if Cosine([]float32{0, 0}, []float32{1, 0}) != 0 {
		t.Fatal("zero vector")
	}
	if c := Cosine([]float32{1, 0}, []float32{-1, 0}); c != -1 {
		t.Fatalf("opposite = %v", c)
	}
	n := Normalize([]float32{3, 4})
	if n[0] != 0.6 || n[1] != 0.8 {
		t.Fatalf("Normalize = %v", n)
	}
}

// countingEmbedder records the largest number of concurrent calls.
type countingEmbedder struct {
	inFlight, peak atomic.Int32
	calls          atomic.Int32
	failOn         int32
	dim            int
}

func (c *countingEmbedder) Name() string { return "counting" }
func (c *countingEmbedder) Dim() int     { return c.dim }
func (c *countingEmbedder) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	n := c.inFlight.Add(1)
	defer c.inFlight.Add(-1)
	for {
		p := c.peak.Load()
		if n <= p || c.peak.CompareAndSwap(p, n) {
			break
		}
	}
	if call := c.calls.Add(1); call == c.failOn {
		return nil, errors.New("boom")
	}
	time.Sleep(2 * time.Millisecond)
	out := make([][]float32, len(texts))
	for i, s := range texts {
		var idx int
		fmt.Sscanf(s, "t%d", &idx)
		out[i] = []float32{float32(idx), 0}
	}
	return out, nil
}

func TestBatchPreservesOrderAndBoundsConcurrency(t *testing.T) {
	e := &countingEmbedder{dim: 2}
	texts := make([]string, 50)
	for i := range texts {
		texts[i] = fmt.Sprintf("t%d", i)
	}
	vs, err := Batch(context.Background(), e, texts, 4, 3)
	if err != nil {
		t.Fatal(err)
	}
	for i, v := range vs {
		if int(v[0]) != i {
			t.Fatalf("vector %d belongs to text %d", i, int(v[0]))
		}
	}
	if e.calls.Load() != 13 {
		t.Fatalf("calls = %d, want 13 batches", e.calls.Load())
	}
	if p := e.peak.Load(); p > 3 || p < 2 {
		t.Fatalf("peak concurrency %d, want 2..3", p)
	}
}

func TestBatchPropagatesErrorsAndDimensionMismatch(t *testing.T) {
	if _, err := Batch(context.Background(), &countingEmbedder{dim: 2, failOn: 2}, []string{"t0", "t1", "t2"}, 1, 1); err == nil {
		t.Fatal("error swallowed")
	}
	if _, err := Batch(context.Background(), &countingEmbedder{dim: 3}, []string{"t0"}, 1, 1); err == nil || !strings.Contains(err.Error(), "dimension") {
		t.Fatalf("dimension mismatch: %v", err)
	}
}

func TestOpenAIEmbeddings(t *testing.T) {
	var gotReq map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/embeddings" || r.Header.Get("Authorization") != "Bearer sk-test" {
			t.Errorf("path %s auth %q", r.URL.Path, r.Header.Get("Authorization"))
		}
		_ = json.NewDecoder(r.Body).Decode(&gotReq)
		// out of order on purpose: the client must place vectors by index
		_, _ = w.Write([]byte(`{"data":[{"index":1,"embedding":[0,2,0]},{"index":0,"embedding":[3,0,4]}],"usage":{"prompt_tokens":4}}`))
	}))
	defer srv.Close()
	o := &OpenAI{BaseURL: srv.URL + "/v1/", APIKey: "sk-test", Model: "text-embedding-3-small", D: 3, Poster: httpx.Poster{}}
	vs, err := o.Embed(context.Background(), []string{"a", "b"})
	if err != nil {
		t.Fatal(err)
	}
	if vs[0][0] != 0.6 || vs[0][2] != 0.8 || vs[1][1] != 1 {
		t.Fatalf("vectors %v", vs)
	}
	if gotReq["model"] != "text-embedding-3-small" || gotReq["dimensions"] != float64(3) || gotReq["encoding_format"] != "float" {
		t.Fatalf("request %v", gotReq)
	}
	if o.Name() != "openai:text-embedding-3-small" || o.Dim() != 3 {
		t.Fatal(o.Name())
	}
}

func TestOpenAIEmbeddingsRejectsMalformedResponses(t *testing.T) {
	for name, body := range map[string]string{
		"count":     `{"data":[{"index":0,"embedding":[1,0,0]}]}`,
		"dimension": `{"data":[{"index":0,"embedding":[1,0]},{"index":1,"embedding":[1,0]}]}`,
		"index":     `{"data":[{"index":0,"embedding":[1,0,0]},{"index":0,"embedding":[1,0,0]}]}`,
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(body)) }))
		o := &OpenAI{BaseURL: srv.URL, APIKey: "k", Model: "m", D: 3}
		if _, err := o.Embed(context.Background(), []string{"a", "b"}); err == nil {
			t.Errorf("%s: malformed response accepted", name)
		}
		srv.Close()
	}
}

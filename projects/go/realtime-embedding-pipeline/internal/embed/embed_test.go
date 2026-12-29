// Tests for embedders: deterministic hashing vectors, OpenAI response handling
// and token-limited waits.
//
// Author: Animesh Kumar Dubey

package embed

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/bucket"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/httpx"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/retry"
)

func TestHashingIsDeterministicNormalisedAndSemantic(t *testing.T) {
	h := Hashing{D: 384}
	v, _ := h.Embed(context.Background(), []string{"card charged twice refund", "card charged twice refund", "duplicate charge on my card", "SAML SSO login error"})
	if len(v[0]) != 384 || h.Name() != "hashing-stand-in-384" {
		t.Fatal("dimension or name")
	}
	var norm float64
	for _, x := range v[0] {
		norm += float64(x) * float64(x)
	}
	if math.Abs(norm-1) > 1e-5 {
		t.Fatalf("norm %v", norm)
	}
	if Cosine(v[0], v[1]) < 0.9999 {
		t.Fatal("not deterministic")
	}
	if Cosine(v[0], v[2]) <= Cosine(v[0], v[3]) {
		t.Fatalf("related %.3f <= unrelated %.3f", Cosine(v[0], v[2]), Cosine(v[0], v[3]))
	}
	m := Mean([][]float32{v[0], v[3]})
	if Cosine(m, v[0]) <= 0.5 || Mean(nil) != nil {
		t.Fatal("mean")
	}
}

func TestOpenAIEmbeddingsReorderAndValidate(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req openAIEmbeddingRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.Model != "text-embedding-3-small" || req.Dimensions == 0 || len(req.Input) != 2 {
			t.Errorf("request %+v", req)
		}
		_, _ = w.Write([]byte(`{"data":[{"index":1,"embedding":[0,3,4]},{"index":0,"embedding":[1,0,0]}]}`))
	}))
	defer srv.Close()
	o := &OpenAI{BaseURL: srv.URL, Model: "text-embedding-3-small", D: 3, Poster: httpx.Poster{}}
	v, err := o.Embed(context.Background(), []string{"a", "b"})
	if err != nil || v[0][0] != 1 || math.Abs(float64(v[1][2])-0.8) > 1e-6 {
		t.Fatalf("%v %v", v, err)
	}
	o.D = 4
	if _, err := o.Embed(context.Background(), []string{"a", "b"}); !retry.IsPermanent(err) {
		t.Fatalf("dimension mismatch: %v", err)
	}
}

func TestLimitedWaitsForTokens(t *testing.T) {
	b := bucket.New(10, 10)
	now := time.Unix(0, 0)
	b.Now = func() time.Time { return now }
	var waited time.Duration
	b.Sleep = func(_ context.Context, d time.Duration) error { waited += d; now = now.Add(d); return nil }
	l := Limited{Embedder: Hashing{D: 16}, Bucket: b}
	for range 3 {
		if _, err := l.Embed(context.Background(), []string{"one two three four five six seven eight"}); err != nil {
			t.Fatal(err)
		}
	}
	if waited == 0 {
		t.Fatal("the token bucket never made a call wait")
	}
}

func TestOpenAINameAndDim(t *testing.T) {
	o := &OpenAI{Model: "text-embedding-3-small", D: 256}
	if o.Name() != "openai:text-embedding-3-small" || o.Dim() != 256 {
		t.Fatal(o.Name(), o.Dim())
	}
	if v, err := o.Embed(t.Context(), nil); err != nil || v != nil {
		t.Fatal(v, err)
	}
}

func TestMisconfiguredIsAboutTheProviderNotTheText(t *testing.T) {
	for _, status := range []int{401, 403, 404} {
		if !Misconfigured(retry.Permanent(&httpx.APIError{Status: status})) {
			t.Errorf("HTTP %d", status)
		}
	}
	if !Misconfigured(fmt.Errorf("openai: %w", ErrDimension)) {
		t.Error("wrong dimension")
	}
	if Misconfigured(&httpx.APIError{Status: 400}) || Misconfigured(&httpx.APIError{Status: 503}) || Misconfigured(nil) {
		t.Error("a refused text or an outage is not a wrong configuration")
	}
}

// Author: Animesh Kumar Dubey

// Package embed turns text into vectors: a deterministic hashing stand-in that
// needs no model, an OpenAI adapter over plain HTTP, and a wrapper that keeps
// calls under the provider's tokens-per-minute limit with a token bucket.
package embed

import (
	"context"
	"errors"
	"hash/fnv"
	"math"
	"net/http"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/bucket"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/httpx"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/textproc"
)

// Embedder maps texts to unit vectors of a fixed dimension.
type Embedder interface {
	Name() string
	Dim() int
	Embed(ctx context.Context, texts []string) ([][]float32, error)
}

// ErrDimension marks vectors of another size than the index has: the model or
// EMBEDDING_DIM is wrong, not the text.
var ErrDimension = errors.New("unexpected vector dimension")

// Misconfigured reports whether err would fail every text alike: a refused API
// key, an unknown model or URL, or vectors of the wrong size.
func Misconfigured(err error) bool {
	return errors.Is(err, ErrDimension) || httpx.IsAPIError(err, http.StatusUnauthorized) ||
		httpx.IsAPIError(err, http.StatusForbidden) || httpx.IsAPIError(err, http.StatusNotFound)
}

// Hashing is the offline stand-in: a bag of stemmed words and word bigrams,
// hashed into D signed buckets with sub-linear term frequency, then
// normalised. It is lexical, not semantic: texts that share words are close.
type Hashing struct{ D int }

// Name implements Embedder.
func (h Hashing) Name() string { return "hashing-stand-in-" + itoa(h.Dim()) }

// Dim implements Embedder.
func (h Hashing) Dim() int {
	if h.D <= 0 {
		return 384
	}
	return h.D
}

// Embed implements Embedder.
func (h Hashing) Embed(_ context.Context, texts []string) ([][]float32, error) {
	out := make([][]float32, len(texts))
	for i, t := range texts {
		out[i] = h.vector(t)
	}
	return out, nil
}

func (h Hashing) vector(text string) []float32 {
	d := h.Dim()
	tf := map[string]float64{}
	toks := textproc.Tokens(text)
	for i, t := range toks {
		tf[t]++
		if i > 0 {
			tf[toks[i-1]+" "+t] += 0.5
		}
	}
	v := make([]float32, d)
	for term, n := range tf {
		f := fnv.New64a()
		f.Write([]byte(term))
		sum := f.Sum64()
		w := 1 + math.Log(n)
		if sum>>63 == 1 {
			w = -w
		}
		v[sum%uint64(d)] += float32(w)
	}
	return Normalize(v)
}

// Normalize scales v to unit length in place (a zero vector is returned as is).
func Normalize(v []float32) []float32 {
	var s float64
	for _, x := range v {
		s += float64(x) * float64(x)
	}
	if s == 0 {
		return v
	}
	inv := float32(1 / math.Sqrt(s))
	for i := range v {
		v[i] *= inv
	}
	return v
}

// Cosine returns the cosine similarity of two unit vectors (their dot product).
func Cosine(a, b []float32) float64 {
	n := min(len(a), len(b))
	var s float64
	for i := range n {
		s += float64(a[i]) * float64(b[i])
	}
	return s
}

// Mean returns the normalised mean of vectors (the entity vector of a
// multi-chunk entity), or nil for none.
func Mean(vs [][]float32) []float32 {
	if len(vs) == 0 {
		return nil
	}
	out := make([]float32, len(vs[0]))
	for _, v := range vs {
		for i := range out {
			out[i] += v[i]
		}
	}
	return Normalize(out)
}

// Limited wraps an Embedder with a token bucket on the provider: every call
// first waits for the estimated tokens of its batch.
type Limited struct {
	Embedder
	Bucket *bucket.Bucket
	// OnWait observes the time spent waiting for tokens (metrics); may be nil.
	OnWait func(waitSeconds float64)
}

// Embed implements Embedder.
func (l Limited) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	n := 0
	for _, t := range texts {
		n += textproc.EstimateTokens(t)
	}
	waited, err := l.Bucket.Wait(ctx, n)
	if err != nil {
		return nil, err
	}
	if l.OnWait != nil {
		l.OnWait(waited.Seconds())
	}
	return l.Embedder.Embed(ctx, texts)
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}

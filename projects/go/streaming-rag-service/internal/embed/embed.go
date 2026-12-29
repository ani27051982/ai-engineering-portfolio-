// Author: Animesh Kumar Dubey

// Package embed turns text into vectors. The offline default is a hashing
// embedder, a deterministic stand-in for an embedding model; OpenAIEmbedder calls
// the OpenAI embeddings endpoint over plain HTTP. Batch embeds many texts with a
// bounded worker pool.
package embed

import (
	"context"
	"fmt"
	"hash/fnv"
	"math"

	"golang.org/x/sync/errgroup"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/textproc"
)

// Embedder maps texts to unit-length vectors of a fixed dimension.
type Embedder interface {
	// Name identifies the model; it is stored with the vectors.
	Name() string
	Dim() int
	Embed(ctx context.Context, texts []string) ([][]float32, error)
}

// Hashing is the offline stand-in: it is NOT a trained model. Stemmed word
// unigrams, word bigrams and character trigrams are hashed (FNV-1a) into Dim
// signed buckets, weighted by 1+log(tf) and L2 normalised. It captures surface
// overlap only, so it cannot match synonyms the way a real embedding model does.
type Hashing struct {
	D int
}

// NewHashing returns a hashing stand-in embedder of dimension d.
func NewHashing(d int) *Hashing { return &Hashing{D: d} }

// Name implements Embedder.
func (h *Hashing) Name() string { return fmt.Sprintf("hashing-stand-in-%d", h.D) }

// Dim implements Embedder.
func (h *Hashing) Dim() int { return h.D }

// Embed implements Embedder. It never fails and ignores ctx.
func (h *Hashing) Embed(_ context.Context, texts []string) ([][]float32, error) {
	out := make([][]float32, len(texts))
	for i, t := range texts {
		out[i] = h.vector(t)
	}
	return out, nil
}

func (h *Hashing) vector(text string) []float32 {
	counts := map[string]float64{}
	toks := textproc.Tokens(text)
	for i, t := range toks {
		counts["w:"+t] += 1
		if i > 0 {
			counts["b:"+toks[i-1]+"_"+t] += 0.5
		}
		padded := "#" + t + "#"
		for j := 0; j+3 <= len(padded); j++ {
			counts["c:"+padded[j:j+3]] += 0.25
		}
	}
	vec := make([]float64, h.D)
	for feat, c := range counts {
		f := fnv.New64a()
		f.Write([]byte(feat))
		sum := f.Sum64()
		idx := int(sum % uint64(h.D))
		sign := 1.0
		if (sum>>63)&1 == 1 {
			sign = -1
		}
		vec[idx] += sign * (1 + math.Log(c+1))
	}
	return normalize64(vec)
}

func normalize64(v []float64) []float32 {
	var n float64
	for _, x := range v {
		n += x * x
	}
	out := make([]float32, len(v))
	if n == 0 {
		return out
	}
	n = math.Sqrt(n)
	for i, x := range v {
		out[i] = float32(x / n)
	}
	return out
}

// Normalize scales v to unit length in place and returns it.
func Normalize(v []float32) []float32 {
	var n float64
	for _, x := range v {
		n += float64(x) * float64(x)
	}
	if n == 0 {
		return v
	}
	inv := float32(1 / math.Sqrt(n))
	for i := range v {
		v[i] *= inv
	}
	return v
}

// IsZero reports whether every component of v is 0, as in the hashing stand-in's
// vector of a text that has only stopwords.
func IsZero(v []float32) bool {
	for _, x := range v {
		if x != 0 {
			return false
		}
	}
	return true
}

// Cosine returns the cosine similarity of a and b (0 when either is zero or the
// lengths differ).
func Cosine(a, b []float32) float64 {
	if len(a) != len(b) || len(a) == 0 {
		return 0
	}
	var dot, na, nb float64
	for i := range a {
		x, y := float64(a[i]), float64(b[i])
		dot += x * y
		na += x * x
		nb += y * y
	}
	if na == 0 || nb == 0 {
		return 0
	}
	return dot / math.Sqrt(na*nb)
}

// Batch embeds texts in batches of batchSize with at most workers batches in
// flight, preserving input order. The first error cancels the rest.
func Batch(ctx context.Context, e Embedder, texts []string, batchSize, workers int) ([][]float32, error) {
	if batchSize <= 0 {
		batchSize = 32
	}
	if workers <= 0 {
		workers = 1
	}
	out := make([][]float32, len(texts))
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(workers)
	for start := 0; start < len(texts); start += batchSize {
		end := min(start+batchSize, len(texts))
		g.Go(func() error {
			vecs, err := e.Embed(gctx, texts[start:end])
			if err != nil {
				return err
			}
			if len(vecs) != end-start {
				return fmt.Errorf("embed: %s returned %d vectors for %d texts", e.Name(), len(vecs), end-start)
			}
			for i, v := range vecs {
				if len(v) != e.Dim() {
					return fmt.Errorf("embed: %s returned dimension %d, want %d", e.Name(), len(v), e.Dim())
				}
				out[start+i] = v
			}
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	return out, nil
}

// Embedder that calls the OpenAI embeddings endpoint over HTTP and checks the
// returned vectors.
//
// Author: Animesh Kumar Dubey

package embed

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/httpx"
)

// OpenAI calls POST {BaseURL}/embeddings over plain HTTP.
type OpenAI struct {
	BaseURL string
	APIKey  string
	Model   string
	D       int
	Poster  httpx.Poster
}

// Name implements Embedder.
func (o *OpenAI) Name() string { return "openai:" + o.Model }

// Dim implements Embedder.
func (o *OpenAI) Dim() int { return o.D }

type openAIEmbeddingRequest struct {
	Model          string   `json:"model"`
	Input          []string `json:"input"`
	EncodingFormat string   `json:"encoding_format"`
	Dimensions     int      `json:"dimensions,omitempty"`
}

type openAIEmbeddingResponse struct {
	Data []struct {
		Index     int       `json:"index"`
		Embedding []float32 `json:"embedding"`
	} `json:"data"`
}

// Embed implements Embedder. Vectors are re-normalised so cosine and dot product agree.
func (o *OpenAI) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	if len(texts) == 0 {
		return nil, nil
	}
	req := openAIEmbeddingRequest{Model: o.Model, Input: texts, EncodingFormat: "float", Dimensions: o.D}
	resp, err := o.Poster.PostJSON(ctx, strings.TrimRight(o.BaseURL, "/")+"/embeddings",
		map[string]string{"Authorization": "Bearer " + o.APIKey}, req)
	if err != nil {
		return nil, fmt.Errorf("openai embeddings: %w", err)
	}
	defer resp.Body.Close()
	var body openAIEmbeddingResponse
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return nil, fmt.Errorf("openai embeddings: decode: %w", err)
	}
	if len(body.Data) != len(texts) {
		return nil, fmt.Errorf("openai embeddings: got %d vectors for %d inputs", len(body.Data), len(texts))
	}
	out := make([][]float32, len(texts))
	for _, d := range body.Data {
		if d.Index < 0 || d.Index >= len(texts) || out[d.Index] != nil {
			return nil, fmt.Errorf("openai embeddings: bad index %d", d.Index)
		}
		if len(d.Embedding) != o.D {
			return nil, fmt.Errorf("openai embeddings: dimension %d, want %d", len(d.Embedding), o.D)
		}
		out[d.Index] = Normalize(d.Embedding)
	}
	return out, nil
}

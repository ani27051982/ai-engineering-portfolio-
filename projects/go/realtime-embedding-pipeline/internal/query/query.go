// Author: Animesh Kumar Dubey

// Package query answers the read side of the index: semantic search with
// filters, similar tickets, suggested knowledge articles with a cited answer,
// and entity version history.
package query

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/chunk"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/domain"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/embcache"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/embed"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/store"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/textproc"
)

// ErrInvalid marks a request the caller must fix.
var ErrInvalid = errors.New("invalid request")

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalid, fmt.Sprintf(format, args...))
}

// Service runs queries against a store.
type Service struct {
	Store      store.Store
	Embedder   embed.Embedder
	Cache      embcache.Cache // optional
	Chunker    chunk.Chunker
	Answerer   Answerer
	Candidates int // chunks considered by text search
	// MinArticleScore drops suggested articles below this cosine similarity.
	MinArticleScore float64
}

// SearchRequest is POST /v1/search.
type SearchRequest struct {
	Query  string        `json:"query"`
	Filter domain.Filter `json:"filter"`
	K      int           `json:"k"`
}

// SearchResponse lists the best entities.
type SearchResponse struct {
	Query    string       `json:"query"`
	Hits     []domain.Hit `json:"hits"`
	Embedder string       `json:"embedder"`
	TookMS   float64      `json:"took_ms"`
}

func clampK(k, def int) int {
	if k <= 0 {
		return def
	}
	return min(k, 50)
}

func validFilter(f domain.Filter) error {
	for _, k := range f.Kinds {
		if k != domain.KindTicket && k != domain.KindArticle {
			return invalid("kind %q (want ticket or article)", k)
		}
	}
	if f.Category != "" && !domain.ValidCategory(f.Category) {
		return invalid("category %q (want one of %s)", f.Category, strings.Join(domain.Categories, ", "))
	}
	if f.Sentiment != "" && !domain.ValidSentiment(f.Sentiment) {
		return invalid("sentiment %q (want one of %s)", f.Sentiment, strings.Join(domain.Sentiments, ", "))
	}
	if !f.From.IsZero() && !f.To.IsZero() && !f.From.Before(f.To) {
		return invalid("from must be before to")
	}
	return nil
}

// cacheTimeout bounds each call to the embedding cache, which only saves work.
const cacheTimeout = time.Second

// embedTexts embeds through the cache.
func (s *Service) embedTexts(ctx context.Context, texts []string) ([][]float32, error) {
	keys := make([]string, len(texts))
	for i, t := range texts {
		keys[i] = embcache.Key(s.Embedder.Name(), t)
	}
	got := map[string][]float32{}
	if s.Cache != nil {
		cctx, cancel := context.WithTimeout(ctx, cacheTimeout)
		if m, err := s.Cache.GetMany(cctx, keys); err == nil {
			got = m
		}
		cancel()
	}
	var miss []string
	var missIdx []int
	out := make([][]float32, len(texts))
	for i, k := range keys {
		if v, ok := got[k]; ok && len(v) == s.Embedder.Dim() {
			out[i] = v
		} else {
			miss = append(miss, texts[i])
			missIdx = append(missIdx, i)
		}
	}
	if len(miss) > 0 {
		vs, err := s.Embedder.Embed(ctx, miss)
		if err != nil {
			return nil, fmt.Errorf("embed: %w", err)
		}
		if len(vs) != len(miss) {
			return nil, fmt.Errorf("embed: %d vectors for %d texts", len(vs), len(miss))
		}
		fresh := map[string][]float32{}
		for j, i := range missIdx {
			out[i] = vs[j]
			fresh[keys[i]] = vs[j]
		}
		if s.Cache != nil {
			cctx, cancel := context.WithTimeout(ctx, cacheTimeout)
			_ = s.Cache.SetMany(cctx, fresh)
			cancel()
		}
	}
	return out, nil
}

// Search ranks chunks by similarity to the query and returns the best chunk of each entity.
func (s *Service) Search(ctx context.Context, tenant string, req SearchRequest) (SearchResponse, error) {
	start := time.Now()
	q := strings.TrimSpace(req.Query)
	if q == "" {
		return SearchResponse{}, invalid("query is empty")
	}
	if len([]rune(q)) > 2000 {
		return SearchResponse{}, invalid("query is longer than 2000 characters")
	}
	if err := validFilter(req.Filter); err != nil {
		return SearchResponse{}, err
	}
	q, _ = textproc.Redact(q)
	vecs, err := s.embedTexts(ctx, []string{q})
	if err != nil {
		return SearchResponse{}, err
	}
	k := clampK(req.K, 10)
	hits, err := s.Store.SearchChunks(ctx, tenant, vecs[0], req.Filter, k, max(s.Candidates, k*4))
	if err != nil {
		return SearchResponse{}, err
	}
	return SearchResponse{Query: q, Hits: nonNil(hits), Embedder: s.Embedder.Name(), TookMS: ms(time.Since(start))}, nil
}

func nonNil(h []domain.Hit) []domain.Hit {
	if h == nil {
		return []domain.Hit{}
	}
	return h
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

// SimilarResponse lists the tickets most like one ticket.
type SimilarResponse struct {
	EntityID string       `json:"entity_id"`
	Hits     []domain.Hit `json:"hits"`
	TookMS   float64      `json:"took_ms"`
}

// Similar returns the tickets whose entity vectors are closest to ticket id's.
func (s *Service) Similar(ctx context.Context, tenant, id string, k int) (SimilarResponse, error) {
	start := time.Now()
	vec, err := s.ticketVector(ctx, tenant, id)
	if err != nil {
		return SimilarResponse{}, err
	}
	hits, err := s.Store.SearchEntities(ctx, tenant, vec,
		domain.Filter{Kinds: []string{domain.KindTicket}, ExcludeID: id}, clampK(k, 5))
	if err != nil {
		return SimilarResponse{}, err
	}
	return SimilarResponse{EntityID: id, Hits: nonNil(hits), TookMS: ms(time.Since(start))}, nil
}

func (s *Service) ticketVector(ctx context.Context, tenant, id string) ([]float32, error) {
	e, err := s.Store.Get(ctx, tenant, id)
	if err != nil {
		return nil, err
	}
	if e.Deleted {
		return nil, domain.ErrNotFound
	}
	if e.Kind != domain.KindTicket {
		return nil, invalid("%s is a %s, not a ticket", id, e.Kind)
	}
	return s.Store.EntityVector(ctx, tenant, id)
}

// SuggestRequest is POST /v1/suggest: a ticket that is not indexed yet.
type SuggestRequest struct {
	Title string `json:"title"`
	Body  string `json:"body"`
	K     int    `json:"k"`
}

// Suggestions are knowledge articles for a ticket and an answer that cites them.
type Suggestions struct {
	EntityID string       `json:"entity_id,omitempty"`
	Articles []domain.Hit `json:"articles"`
	Answer   Answer       `json:"answer"`
	TookMS   float64      `json:"took_ms"`
}

// SuggestForTicket suggests articles for an indexed ticket.
func (s *Service) SuggestForTicket(ctx context.Context, tenant, id string, k int) (Suggestions, error) {
	start := time.Now()
	vec, err := s.ticketVector(ctx, tenant, id)
	if err != nil {
		return Suggestions{}, err
	}
	e, err := s.Store.Get(ctx, tenant, id)
	if err != nil {
		return Suggestions{}, err
	}
	out, err := s.suggest(ctx, tenant, vec, e.Title, e.Body, k)
	out.EntityID = id
	out.TookMS = ms(time.Since(start))
	return out, err
}

// Suggest suggests articles for a new ticket text. The text is redacted and
// embedded exactly as the pipeline would index it.
func (s *Service) Suggest(ctx context.Context, tenant string, req SuggestRequest) (Suggestions, error) {
	start := time.Now()
	title, body := strings.TrimSpace(req.Title), strings.TrimSpace(req.Body)
	if title == "" && body == "" {
		return Suggestions{}, invalid("title and body are empty")
	}
	if len([]rune(title)) > 300 || len([]rune(body)) > 20000 {
		return Suggestions{}, invalid("title is limited to 300 and body to 20000 characters")
	}
	if title == "" {
		title = textproc.Truncate(body, 80)
	}
	title, _ = textproc.Redact(title)
	body, _ = textproc.Redact(body)
	chunks := s.Chunker.Split(body)
	if len(chunks) == 0 {
		chunks = []domain.Chunk{{Text: title}}
	}
	texts := make([]string, len(chunks))
	for i, c := range chunks {
		texts[i] = chunk.EmbedText(title, c)
	}
	vecs, err := s.embedTexts(ctx, texts)
	if err != nil {
		return Suggestions{}, err
	}
	out, err := s.suggest(ctx, tenant, embed.Mean(vecs), title, body, req.K)
	out.TookMS = ms(time.Since(start))
	return out, err
}

func (s *Service) suggest(ctx context.Context, tenant string, vec []float32, title, body string, k int) (Suggestions, error) {
	hits, err := s.Store.SearchEntities(ctx, tenant, vec, domain.Filter{Kinds: []string{domain.KindArticle}}, clampK(k, 3))
	if err != nil {
		return Suggestions{}, err
	}
	var kept []domain.Hit
	for _, h := range hits {
		if h.Score >= s.MinArticleScore {
			kept = append(kept, h)
		}
	}
	out := Suggestions{Articles: nonNil(kept)}
	var sources []Source
	for i, h := range kept {
		e, err := s.Store.Get(ctx, tenant, h.EntityID)
		if err != nil {
			return out, err
		}
		sources = append(sources, Source{N: i + 1, EntityID: e.EntityID, Title: e.Title, Body: e.Body})
	}
	ans := s.answerer().Answer(ctx, Question{Title: title, Body: body}, sources)
	out.Answer = ans
	return out, nil
}

func (s *Service) answerer() Answerer {
	if s.Answerer == nil {
		return Extractive{}
	}
	return s.Answerer
}

// History returns the applied versions of an entity, newest first.
func (s *Service) History(ctx context.Context, tenant, id string, limit int) ([]domain.VersionEntry, error) {
	if _, err := s.Store.Get(ctx, tenant, id); err != nil {
		return nil, err
	}
	h, err := s.Store.History(ctx, tenant, id, clampLimit(limit))
	if h == nil {
		h = []domain.VersionEntry{}
	}
	return h, err
}

func clampLimit(n int) int {
	if n <= 0 {
		return 50
	}
	return min(n, 200)
}

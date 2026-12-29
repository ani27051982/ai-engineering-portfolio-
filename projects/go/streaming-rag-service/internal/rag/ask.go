// Search and ask service methods: retrieval, cached or streamed answers,
// citation guarding and refusals.
//
// Author: Animesh Kumar Dubey

package rag

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/cache"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/domain"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/guard"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/llm"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/prompt"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/retrieve"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/textproc"
)

// MaxQuestionRunes bounds a question.
const MaxQuestionRunes = 2000

// SearchRequest is a retrieval request.
type SearchRequest struct {
	Query  string        `json:"query"`
	K      int           `json:"k"`
	Mode   string        `json:"mode"`
	MMR    *bool         `json:"mmr"`
	Filter domain.Filter `json:"filter"`
}

// SourceView is a retrieved chunk as returned to clients.
type SourceView struct {
	N         int            `json:"n,omitempty"`
	DocID     string         `json:"doc_id"`
	ChunkID   string         `json:"chunk_id"`
	Title     string         `json:"title"`
	Heading   string         `json:"heading"`
	Start     int            `json:"start"`
	End       int            `json:"end"`
	Score     float64        `json:"score"`
	Keyword   *domain.Signal `json:"keyword,omitempty"`
	Vector    *domain.Signal `json:"vector,omitempty"`
	Untrusted bool           `json:"untrusted,omitempty"`
	Snippet   string         `json:"snippet"`
}

func view(n int, h domain.Hit) SourceView {
	return SourceView{
		N: n, DocID: h.Chunk.DocID, ChunkID: h.Chunk.ID(), Title: h.Chunk.Title, Heading: h.Chunk.Heading(),
		Start: h.Chunk.Start, End: h.Chunk.End, Score: round(h.Score, 6), Keyword: roundSig(h.Keyword),
		Vector: roundSig(h.Vector), Snippet: snippet(h.Chunk.Text, 240),
	}
}

func roundSig(s *domain.Signal) *domain.Signal {
	if s == nil {
		return nil
	}
	return &domain.Signal{Rank: s.Rank, Score: round(s.Score, 6)}
}

func round(f float64, digits int) float64 {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return 0 // neither has a JSON form
	}
	p := 1.0
	for range digits {
		p *= 10
	}
	if f >= 0 {
		return float64(int64(f*p+0.5)) / p
	}
	return -float64(int64(-f*p+0.5)) / p
}

func snippet(s string, n int) string {
	s = strings.Join(strings.Fields(s), " ")
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	r := []rune(s)
	return string(r[:n]) + "..."
}

// SearchResponse is the result of Search.
type SearchResponse struct {
	Query    string         `json:"query"`
	Mode     string         `json:"mode"`
	MMR      bool           `json:"mmr"`
	Revision int64          `json:"revision"`
	Results  []SourceView   `json:"results"`
	Timings  map[string]int `json:"timings_us"`
}

func (s *Service) resolve(mode string, mmr *bool, k int) (retrieve.Mode, bool, int, error) {
	m := s.Opts.Mode
	if mode != "" {
		var err error
		if m, err = retrieve.ParseMode(mode); err != nil {
			return "", false, 0, invalid("%v", err)
		}
	}
	useMMR := s.Opts.MMR
	if mmr != nil {
		useMMR = *mmr
	}
	if k == 0 {
		k = s.Opts.AnswerK
	}
	if k < 1 || k > 50 {
		return "", false, 0, invalid("k must be between 1 and 50")
	}
	return m, useMMR, k, nil
}

// Search runs retrieval only.
func (s *Service) Search(ctx context.Context, tenant string, req SearchRequest) (SearchResponse, error) {
	q := strings.TrimSpace(req.Query)
	if q == "" || utf8.RuneCountInString(q) > MaxQuestionRunes {
		return SearchResponse{}, invalid("query must have 1 to %d characters", MaxQuestionRunes)
	}
	if !plainText(q) {
		return SearchResponse{}, invalid("query must be valid UTF-8 without NUL characters")
	}
	if err := validateFilter(req.Filter); err != nil {
		return SearchResponse{}, err
	}
	mode, mmr, k, err := s.resolve(req.Mode, req.MMR, req.K)
	if err != nil {
		return SearchResponse{}, err
	}
	rev, err := s.Store.Revision(ctx, tenant)
	if err != nil {
		return SearchResponse{}, err
	}
	t := time.Now()
	res, err := s.Retriever.Search(ctx, retrieve.Query{Tenant: tenant, Text: q, K: k, Mode: mode, MMR: mmr, Filter: req.Filter})
	if err != nil {
		return SearchResponse{}, err
	}
	if s.Metrics != nil {
		s.Metrics.RetrievalDuration.WithLabelValues(string(mode)).Observe(time.Since(t).Seconds())
	}
	out := SearchResponse{Query: q, Mode: string(mode), MMR: mmr, Revision: rev, Results: []SourceView{}, Timings: micros(res.Timings)}
	for i, h := range res.Hits {
		out.Results = append(out.Results, view(i+1, h))
	}
	return out, nil
}

func micros(m map[string]time.Duration) map[string]int {
	out := make(map[string]int, len(m))
	for k, v := range m {
		out[k] = int(v.Microseconds())
	}
	return out
}

// AskRequest is a question.
type AskRequest struct {
	Question string        `json:"question"`
	K        int           `json:"k"`
	Mode     string        `json:"mode"`
	MMR      *bool         `json:"mmr"`
	Filter   domain.Filter `json:"filter"`
	// Rewrite turns query rewriting on or off for this request (default: configured).
	Rewrite *bool `json:"rewrite"`
	// NoCache skips the semantic cache lookup (the answer is still stored).
	NoCache bool `json:"no_cache"`
}

// Citation maps a cited source number to its chunk.
type Citation struct {
	N       int    `json:"n"`
	DocID   string `json:"doc_id"`
	ChunkID string `json:"chunk_id"`
	Title   string `json:"title"`
	Heading string `json:"heading"`
	Start   int    `json:"start"`
	End     int    `json:"end"`
	Snippet string `json:"snippet"`
}

// AskResponse is the full answer (POST /v1/ask, and the cache payload).
type AskResponse struct {
	Question       string `json:"question"`
	RetrievalQuery string `json:"retrieval_query"`
	Answer         string `json:"answer"`
	Refused        bool   `json:"refused"`
	// Reason says why the question was refused, or why an answer is incomplete.
	Reason          string           `json:"reason,omitempty"`
	Support         float64          `json:"support"`
	Mode            string           `json:"mode"`
	MMR             bool             `json:"mmr"`
	Generator       string           `json:"generator"`
	Revision        int64            `json:"revision"`
	Cached          bool             `json:"cached"`
	CacheSimilarity float64          `json:"cache_similarity,omitempty"`
	Sources         []SourceView     `json:"sources"`
	Citations       []Citation       `json:"citations"`
	Dropped         []guard.Sentence `json:"dropped_sentences"`
	Usage           llm.Usage        `json:"usage"`
	Timings         map[string]int   `json:"timings_us"`
}

// Event is one step of an answer, streamed as a Server-Sent Event.
type Event struct {
	Type string
	Data any
}

// Event types, in the order they are emitted.
const (
	EventRetrieval = "retrieval"
	EventToken     = "token"
	EventCitations = "citations"
	EventDone      = "done"
)

// RetrievalEvent is the data of the retrieval event.
type RetrievalEvent struct {
	Question       string       `json:"question"`
	RetrievalQuery string       `json:"retrieval_query"`
	Mode           string       `json:"mode"`
	Revision       int64        `json:"revision"`
	Cached         bool         `json:"cached"`
	Support        float64      `json:"support"`
	Sources        []SourceView `json:"sources"`
}

// TokenEvent is the data of a token event.
type TokenEvent struct {
	Text string `json:"text"`
}

// CitationsEvent is the data of the citations event.
type CitationsEvent struct {
	Answer    string           `json:"answer"`
	Citations []Citation       `json:"citations"`
	Dropped   []guard.Sentence `json:"dropped_sentences"`
}

// DoneEvent is the data of the done event.
type DoneEvent struct {
	Refused         bool           `json:"refused"`
	Reason          string         `json:"reason,omitempty"`
	Cached          bool           `json:"cached"`
	CacheSimilarity float64        `json:"cache_similarity,omitempty"`
	Generator       string         `json:"generator"`
	Usage           llm.Usage      `json:"usage"`
	Timings         map[string]int `json:"timings_us"`
}

// fingerprint covers what changes the answer besides the question and the
// revision: the request's settings, the service's own (a replica restarted with a
// higher MIN_SUPPORT must not repeat answers given under the old one), the models,
// and the store the revision belongs to (two stores can share one Redis).
func (s *Service) fingerprint(storeID string, mode retrieve.Mode, mmr bool, k int, rewrite bool, f domain.Filter) string {
	fj, _ := json.Marshal(f) // a Filter always marshals; map keys are sorted
	o := s.Opts
	h := sha256.Sum256([]byte(fmt.Sprintf("%s|%s|%t|%d|%t|%s|%s|%s|%g|%d|%d|%d|%t", storeID, mode, mmr, k, rewrite, fj,
		s.Generator.Name(), s.Embedder.Name(), o.MinSupport, o.SupportTopN, o.ContextBudget, o.MaxAnswerTokens, o.DropInjected)))
	return hex.EncodeToString(h[:12])
}

// Ask answers a question, calling emit for every event (emit may be nil). The
// returned response is complete in every case, refusals included; an error is
// returned only for invalid requests and failed dependencies.
func (s *Service) Ask(ctx context.Context, tenant string, req AskRequest, emit func(Event) error) (AskResponse, error) {
	start := time.Now()
	if emit == nil {
		emit = func(Event) error { return nil }
	}
	timings := map[string]time.Duration{}
	question := strings.TrimSpace(req.Question)
	if question == "" || utf8.RuneCountInString(question) > MaxQuestionRunes {
		return AskResponse{}, invalid("question must have 1 to %d characters", MaxQuestionRunes)
	}
	if !plainText(question) {
		return AskResponse{}, invalid("question must be valid UTF-8 without NUL characters")
	}
	if err := validateFilter(req.Filter); err != nil {
		return AskResponse{}, err
	}
	mode, mmr, k, err := s.resolve(req.Mode, req.MMR, req.K)
	if err != nil {
		return AskResponse{}, err
	}
	useRewrite := s.Rewriter != nil
	if req.Rewrite != nil {
		useRewrite = *req.Rewrite && s.Rewriter != nil
		if *req.Rewrite && s.Rewriter == nil {
			return AskResponse{}, invalid("query rewriting is not configured (QUERY_REWRITE=off)")
		}
	}
	resp := AskResponse{
		Question: question, RetrievalQuery: question, Mode: string(mode), MMR: mmr, Generator: s.Generator.Name(),
		Sources: []SourceView{}, Citations: []Citation{}, Dropped: []guard.Sentence{},
	}
	rev, err := s.Store.Revision(ctx, tenant)
	if err != nil {
		return resp, err
	}
	resp.Revision = rev

	// 1. Embed the question (cache key, and the vector query unless rewritten).
	t := time.Now()
	qvecs, err := s.Embedder.Embed(ctx, []string{question})
	if err != nil {
		return resp, fmt.Errorf("embed question: %w", err)
	}
	qvec := qvecs[0]
	timings["embed"] = time.Since(t)
	s.observe("embed", timings["embed"])

	// 2. Semantic cache.
	answers, fp := s.Cache, ""
	if answers != nil {
		id, err := s.Store.ID(ctx)
		if err != nil {
			s.countCache("error")
			s.Log.Warn("no store id; answering without the cache", "err", err)
			answers = nil
		}
		fp = s.fingerprint(id, mode, mmr, k, useRewrite, req.Filter)
	}
	if answers != nil && !req.NoCache {
		hit, sim, ok, err := answers.Lookup(ctx, tenant, rev, fp, qvec, s.Opts.CacheSimilarity, s.sameQuestion(question))
		switch {
		case err != nil:
			s.countCache("error")
			s.Log.Warn("cache lookup failed; answering uncached", "err", err)
		case ok:
			var cached AskResponse
			if json.Unmarshal(hit.Payload, &cached) == nil {
				s.countCache("hit")
				return s.replay(cached, question, sim, start, emit)
			}
			s.countCache("error")
		default:
			s.countCache("miss")
		}
	}

	// 3. Optional query rewrite.
	retrievalQuery, rvec := question, qvec
	if useRewrite {
		t := time.Now()
		rq, err := s.Rewriter.Rewrite(ctx, question)
		timings["rewrite"] = time.Since(t)
		s.observe("rewrite", timings["rewrite"])
		if err != nil {
			s.Log.Warn("query rewrite failed; using the question", "err", err)
		} else if rq != question {
			retrievalQuery, rvec = rq, nil
		}
	}
	resp.RetrievalQuery = retrievalQuery

	// 4. Retrieve.
	t = time.Now()
	res, err := s.Retriever.Search(ctx, retrieve.Query{
		Tenant: tenant, Text: retrievalQuery, Vector: rvec, K: k, Mode: mode, MMR: mmr, Filter: req.Filter,
	})
	if err != nil {
		return resp, err
	}
	retrievalTime := time.Since(t)
	if s.Metrics != nil {
		s.Metrics.RetrievalDuration.WithLabelValues(string(mode)).Observe(retrievalTime.Seconds())
	}
	for k, v := range res.Timings {
		timings[k] = v
	}
	timings["retrieval"] = retrievalTime

	// 5. Prompt with budget and injection policy; sources are numbered as shown to the model.
	p := prompt.Build(question, res.Hits, prompt.Options{Budget: s.Opts.ContextBudget, DropInjected: s.Opts.DropInjected})
	for _, src := range p.Sources {
		v := view(src.N, src.Hit)
		v.Untrusted = src.Untrusted
		resp.Sources = append(resp.Sources, v)
		if src.Untrusted && s.Metrics != nil {
			s.Metrics.InjectionFlags.Inc()
		}
	}

	// 6. Support gate (before any model call).
	hits := make([]domain.Hit, len(p.Sources))
	for i, src := range p.Sources {
		hits[i] = src.Hit
	}
	stats, err := s.Store.TermStats(ctx, tenant, textproc.UniqueTokens(question))
	if err != nil {
		return resp, err
	}
	resp.Support = round(guard.Support(question, hits, stats, max(s.Opts.SupportTopN, 1)), 4)
	if err := emit(Event{EventRetrieval, RetrievalEvent{
		Question: question, RetrievalQuery: retrievalQuery, Mode: string(mode), Revision: rev,
		Support: resp.Support, Sources: resp.Sources,
	}}); err != nil {
		return resp, err
	}
	if len(hits) == 0 {
		return s.refuse(resp, "no chunk matched the question", timings, start, emit)
	}
	if resp.Support < s.Opts.MinSupport {
		return s.refuse(resp, fmt.Sprintf("support %.3f is below MIN_SUPPORT %.2f", resp.Support, s.Opts.MinSupport), timings, start, emit)
	}

	// 7. Generate, releasing only sentences that pass the citation check.
	firstToken := true
	gate := &guard.Gate{NSources: len(p.Sources), Emit: func(piece string) error {
		if firstToken {
			firstToken = false
			if s.Metrics != nil {
				s.Metrics.TimeToFirstToken.Observe(time.Since(start).Seconds())
			}
		}
		return emit(Event{EventToken, TokenEvent{Text: piece}})
	}}
	llmSources := make([]llm.Source, len(p.Sources))
	for i, src := range p.Sources {
		c := src.Hit.Chunk
		llmSources[i] = llm.Source{N: src.N, Text: "## " + c.Title + " > " + c.Heading() + "\n" + c.Text}
	}
	t = time.Now()
	usage, genErr := s.Generator.Stream(ctx, llm.Request{
		System: p.System, User: p.User, MaxTokens: s.Opts.MaxAnswerTokens, Question: question, Sources: llmSources,
	}, gate.Write)
	timings["generate"] = time.Since(t)
	s.observe("generate", timings["generate"])
	resp.Usage = usage
	if s.Metrics != nil {
		s.Metrics.Tokens.WithLabelValues(s.Generator.Name(), "input").Add(float64(usage.InputTokens))
		s.Metrics.Tokens.WithLabelValues(s.Generator.Name(), "output").Add(float64(usage.OutputTokens))
	}
	refused, truncated := errors.Is(genErr, llm.ErrRefused), errors.Is(genErr, llm.ErrTruncated)
	if genErr != nil && !refused && !truncated {
		return resp, fmt.Errorf("generate: %w", genErr)
	}
	closeGate := gate.Close
	if refused || truncated {
		closeGate = gate.CloseCut // the last sentence may be half of one
	}
	if err := closeGate(); err != nil {
		return resp, err
	}
	resp.Dropped = append(resp.Dropped, gate.Dropped...)
	if s.Metrics != nil {
		s.Metrics.DroppedSentences.Add(float64(len(gate.Dropped)))
	}
	if refused && len(gate.Kept) == 0 {
		return s.refuse(resp, "the model declined to answer", timings, start, emit)
	}
	if truncated && len(gate.Kept) == 0 {
		return s.refuse(resp, "the answer was cut off by the token limit before one cited sentence was complete", timings, start, emit)
	}
	if len(gate.Kept) == 0 {
		reason := "no answer sentence cited a retrieved source"
		if len(gate.Dropped) > 0 && gate.Dropped[0].Issue == "refusal" {
			reason = "the generator found no answer in the sources"
		}
		return s.refuse(resp, reason, timings, start, emit)
	}
	switch {
	case truncated:
		resp.Reason = "the answer was cut off by the token limit"
	case refused:
		resp.Reason = "the model stopped before the end of its answer"
	}
	resp.Answer = gate.Answer()
	resp.Citations = citationsFor(gate.Kept, p.Sources)
	if err := emit(Event{EventCitations, CitationsEvent{Answer: resp.Answer, Citations: resp.Citations, Dropped: resp.Dropped}}); err != nil {
		return resp, err
	}
	resp.Timings = micros(timings)
	resp.Timings["total"] = int(time.Since(start).Microseconds())
	if s.Metrics != nil {
		s.Metrics.Answers.WithLabelValues("answered", "").Inc()
	}

	// 8. Cache the answer for this revision, unless the model stopped in the middle.
	if answers != nil && genErr == nil {
		if payload, err := json.Marshal(resp); err == nil {
			if err := answers.Store(ctx, tenant, cache.Entry{Question: question, Vector: qvec, Fingerprint: fp, Revision: rev, Payload: payload}); err != nil {
				s.Log.Warn("cache store failed", "err", err)
			}
		}
	}
	return resp, emit(Event{EventDone, DoneEvent{Reason: resp.Reason, Generator: resp.Generator, Usage: usage, Timings: resp.Timings}})
}

func (s *Service) countCache(result string) {
	if s.Metrics != nil {
		s.Metrics.CacheLookups.WithLabelValues(result).Inc()
	}
}

// refuse finishes a request with the refusal sentence.
func (s *Service) refuse(resp AskResponse, reason string, timings map[string]time.Duration, start time.Time,
	emit func(Event) error) (AskResponse, error) {
	resp.Refused, resp.Reason, resp.Answer = true, reason, guard.Refusal
	resp.Citations = []Citation{}
	resp.Timings = micros(timings)
	resp.Timings["total"] = int(time.Since(start).Microseconds())
	if s.Metrics != nil {
		s.Metrics.Answers.WithLabelValues("refused", refusalLabel(reason)).Inc()
	}
	if err := emit(Event{EventToken, TokenEvent{Text: guard.Refusal}}); err != nil {
		return resp, err
	}
	if err := emit(Event{EventCitations, CitationsEvent{Answer: resp.Answer, Citations: resp.Citations, Dropped: resp.Dropped}}); err != nil {
		return resp, err
	}
	return resp, emit(Event{EventDone, DoneEvent{Refused: true, Reason: reason, Generator: resp.Generator, Usage: resp.Usage, Timings: resp.Timings}})
}

// refusalLabel keeps the metric label set small.
func refusalLabel(reason string) string {
	switch {
	case strings.HasPrefix(reason, "support"):
		return "low_support"
	case strings.HasPrefix(reason, "no chunk"):
		return "no_hits"
	case strings.Contains(reason, "cut off"):
		return "truncated"
	case strings.Contains(reason, "declined"):
		return "model_declined"
	case strings.Contains(reason, "found no answer"):
		return "model_refusal"
	default:
		return "no_valid_citation"
	}
}

// replay streams a cached answer.
func (s *Service) replay(cached AskResponse, question string, sim float64, start time.Time, emit func(Event) error) (AskResponse, error) {
	cached.Question = question
	cached.Cached = true
	cached.CacheSimilarity = round(sim, 4)
	cached.Usage = llm.Usage{}
	cached.Timings = map[string]int{"total": int(time.Since(start).Microseconds())}
	if err := emit(Event{EventRetrieval, RetrievalEvent{
		Question: question, RetrievalQuery: cached.RetrievalQuery, Mode: cached.Mode, Revision: cached.Revision,
		Cached: true, Support: cached.Support, Sources: cached.Sources,
	}}); err != nil {
		return cached, err
	}
	for i, w := range strings.Fields(cached.Answer) {
		if i > 0 {
			w = " " + w
		}
		if err := emit(Event{EventToken, TokenEvent{Text: w}}); err != nil {
			return cached, err
		}
	}
	if err := emit(Event{EventCitations, CitationsEvent{Answer: cached.Answer, Citations: cached.Citations, Dropped: cached.Dropped}}); err != nil {
		return cached, err
	}
	if s.Metrics != nil {
		s.Metrics.Answers.WithLabelValues("answered", "").Inc()
	}
	return cached, emit(Event{EventDone, DoneEvent{
		Refused: cached.Refused, Reason: cached.Reason, Cached: true, CacheSimilarity: cached.CacheSimilarity,
		Generator: cached.Generator, Timings: cached.Timings,
	}})
}

func citationsFor(kept []guard.Sentence, sources []prompt.Source) []Citation {
	seen := map[int]bool{}
	out := []Citation{}
	for _, sent := range kept {
		for _, n := range sent.Citations {
			if seen[n] || n < 1 || n > len(sources) {
				continue
			}
			seen[n] = true
			c := sources[n-1].Hit.Chunk
			out = append(out, Citation{
				N: n, DocID: c.DocID, ChunkID: c.ID(), Title: c.Title, Heading: c.Heading(),
				Start: c.Start, End: c.End, Snippet: snippet(c.Text, 240),
			})
		}
	}
	return out
}

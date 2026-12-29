// Author: Animesh Kumar Dubey

// Package rag is the service layer: document submission and indexing, search,
// and the question answering pipeline (rewrite, cache, retrieve, guard, prompt,
// generate, check citations). The HTTP API, the Kafka worker, the CLI and the
// evaluation all call this package; none of them talks to a store directly.
package rag

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/cache"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/chunk"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/domain"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/embed"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/events"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/httpx"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/llm"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/metrics"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/retrieve"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/rewrite"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/store"
)

// Options are the tunables of the pipeline.
type Options struct {
	AnswerK         int
	Mode            retrieve.Mode
	MMR             bool
	MinSupport      float64
	SupportTopN     int
	ContextBudget   int
	MaxAnswerTokens int
	DropInjected    bool
	CacheSimilarity float64
	EmbedBatchSize  int
	EmbedWorkers    int
	// IngestMode is "sync" (index inside the request) or "kafka" (publish and return).
	IngestMode string
}

// DefaultOptions match the configuration defaults.
func DefaultOptions() Options {
	return Options{
		AnswerK: 5, Mode: retrieve.Hybrid, MinSupport: 0.45, SupportTopN: 3, ContextBudget: 2000,
		MaxAnswerTokens: 400, CacheSimilarity: 0.95, EmbedBatchSize: 32, EmbedWorkers: 4, IngestMode: "sync",
	}
}

// Publisher sends document.submitted events (Kafka mode).
type Publisher interface {
	Produce(ctx context.Context, r events.Record) (events.Record, error)
}

// Service is the RAG service.
type Service struct {
	Store     store.Store
	Embedder  embed.Embedder
	Retriever *retrieve.Retriever
	Generator llm.Generator
	Splitter  chunk.Splitter
	Rewriter  rewrite.Rewriter // nil: no rewriting unless requested and available
	Cache     cache.Cache      // nil: no cache
	Publisher Publisher        // required in kafka mode
	Validator *events.Validator
	Topic     string // document.submitted topic
	Metrics   *metrics.Metrics
	Log       *slog.Logger
	Opts      Options
	Now       func() time.Time
}

func (s *Service) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

func (s *Service) observe(stage string, d time.Duration) {
	if s.Metrics != nil {
		s.Metrics.StageDuration.WithLabelValues(stage).Observe(d.Seconds())
	}
}

// ValidationError is a client error (HTTP 400).
type ValidationError struct{ Msg string }

func (e *ValidationError) Error() string { return e.Msg }

func invalid(format string, args ...any) error {
	return &ValidationError{Msg: fmt.Sprintf(format, args...)}
}

// plainText reports whether every string can be stored: PostgreSQL has no NUL
// character in text or jsonb, although JSON and UTF-8 allow it.
func plainText(ss ...string) bool {
	for _, s := range ss {
		if !utf8.ValidString(s) || strings.Contains(s, "\x00") {
			return false
		}
	}
	return true
}

func validateFilter(f domain.Filter) error {
	for k, v := range f.Metadata {
		if !plainText(k, v) {
			return invalid("filter must be valid UTF-8 without NUL characters")
		}
	}
	if !plainText(f.DocIDs...) {
		return invalid("filter must be valid UTF-8 without NUL characters")
	}
	return nil
}

// ErrUnavailable means a dependency (the event bus) did not accept the work.
var ErrUnavailable = errors.New("service unavailable")

// DocumentInput is a document submission.
type DocumentInput struct {
	ID       string            `json:"id"`
	Title    string            `json:"title"`
	Text     string            `json:"text"`
	Source   string            `json:"source,omitempty"`
	Metadata map[string]string `json:"metadata,omitempty"`
}

// Limits on submissions.
const (
	MaxDocumentBytes = 1 << 20
	MaxTitleRunes    = 300
	MaxMetadataKeys  = 20
	MaxMetadataRunes = 200
)

// Validate checks a submission and fills a content-derived id when absent.
func (in *DocumentInput) Validate() error {
	in.Title = strings.TrimSpace(in.Title)
	switch {
	case in.Title == "":
		return invalid("title is required")
	case utf8.RuneCountInString(in.Title) > MaxTitleRunes:
		return invalid("title is longer than %d characters", MaxTitleRunes)
	case strings.TrimSpace(in.Text) == "":
		return invalid("text is required")
	case len(in.Text) > MaxDocumentBytes:
		return invalid("text is larger than %d bytes", MaxDocumentBytes)
	case !plainText(in.Text, in.Title, in.Source):
		return invalid("title, text and source must be valid UTF-8 without NUL characters")
	case len(in.Metadata) > MaxMetadataKeys:
		return invalid("metadata has more than %d keys", MaxMetadataKeys)
	}
	for k, v := range in.Metadata {
		if k == "" || utf8.RuneCountInString(k) > MaxMetadataRunes || utf8.RuneCountInString(v) > MaxMetadataRunes {
			return invalid("metadata keys must be non-empty and keys and values at most %d characters", MaxMetadataRunes)
		}
		if !plainText(k, v) {
			return invalid("metadata must be valid UTF-8 without NUL characters")
		}
	}
	if in.ID == "" {
		in.ID = "doc-" + domain.ContentHash(in.Title, in.Text, in.Metadata)[:16]
	}
	if !domain.ValidDocID(in.ID) {
		return invalid("id must match [A-Za-z0-9][A-Za-z0-9._-]{0,127}")
	}
	return nil
}

// SubmitResult reports what a submission did.
type SubmitResult struct {
	Document domain.Document  `json:"document"`
	Outcome  store.PutOutcome `json:"outcome"`
	// Queued is true in Kafka mode when an event was published.
	Queued bool `json:"queued"`
	// Indexed is set in sync mode when the document was indexed in the request.
	Indexed *events.IndexOutcome `json:"indexed,omitempty"`
	Event   *EventRef            `json:"event,omitempty"`
}

// EventRef locates a published event.
type EventRef struct {
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"`
	Offset    int64  `json:"offset"`
}

// Submit stores a document and indexes it (sync mode) or publishes
// document.submitted for the worker (kafka mode). Resubmitting identical content
// that is already indexed does nothing.
func (s *Service) Submit(ctx context.Context, tenant string, in DocumentInput, requestID string) (SubmitResult, error) {
	if err := in.Validate(); err != nil {
		return SubmitResult{}, err
	}
	// Checked before anything is stored: a refused submission must not replace the
	// body of a document that is indexed.
	if len(s.Splitter.Split(in.Text)) == 0 {
		return SubmitResult{}, invalid("text has no content to index, only headings")
	}
	doc := domain.Document{
		TenantID: tenant, ID: in.ID, Title: in.Title, Source: in.Source, Body: in.Text,
		Metadata: in.Metadata, ContentHash: domain.ContentHash(in.Title, in.Text, in.Metadata),
	}
	outcome, stored, err := s.Store.PutDocument(ctx, doc)
	if err != nil {
		return SubmitResult{}, fmt.Errorf("store document: %w", err)
	}
	res := SubmitResult{Document: stored, Outcome: outcome}
	mode := s.Opts.IngestMode
	defer func() {
		if s.Metrics != nil {
			s.Metrics.Ingested.WithLabelValues(mode, string(res.Outcome)).Inc()
		}
	}()
	if !outcome.NeedsIndexing() {
		return res, nil
	}
	if mode == "kafka" {
		ref, err := s.publish(ctx, doc, requestID)
		if err != nil {
			// The cause can name brokers, so it goes to the log and not to the tenant.
			s.Log.Error("publish failed", "tenant", tenant, "doc", doc.ID, "request_id", requestID, "err", err)
			if mErr := s.MarkFailed(context.WithoutCancel(ctx), tenant, doc.ID, doc.ContentHash, "event bus unavailable"); mErr != nil {
				s.Log.Warn("mark failed; the worker republishes the document later", "err", mErr)
			}
			return res, fmt.Errorf("%w: the document was stored but not queued, submit it again", ErrUnavailable)
		}
		res.Queued, res.Event = true, ref
		return res, nil
	}
	out, err := s.IndexDocument(ctx, tenant, doc.ID, doc.ContentHash)
	if err != nil {
		reason := "indexing failed"
		if errors.Is(err, events.ErrPermanent) {
			reason = err.Error()
		}
		if mErr := s.MarkFailed(context.WithoutCancel(ctx), tenant, doc.ID, doc.ContentHash, reason); mErr != nil && !errors.Is(mErr, domain.ErrStale) {
			s.Log.Warn("mark failed", "err", mErr)
		}
		if errors.Is(err, events.ErrPermanent) {
			return res, invalid("document could not be indexed: %v", err)
		}
		return res, err
	}
	res.Indexed = &out
	if d, err := s.Store.GetDocument(ctx, tenant, doc.ID); err == nil {
		d.Body = ""
		res.Document = d
	}
	return res, nil
}

// RepublishQueued publishes document.submitted again for documents that have been
// queued for at least age: the process died, or lost the store and the event bus
// at once, between storing the document and publishing its event. The worker calls
// it now and then. A document that is only waiting its turn gets a second event,
// which the content hash makes harmless.
func (s *Service) RepublishQueued(ctx context.Context, age time.Duration) (int, error) {
	const batch = 100
	total := 0
	for {
		docs, err := s.Store.ClaimQueued(ctx, age, batch)
		if err != nil {
			return total, fmt.Errorf("claim queued documents: %w", err)
		}
		for _, d := range docs {
			if _, err := s.publish(ctx, d, ""); err != nil {
				return total, fmt.Errorf("republish %s/%s: %w", d.TenantID, d.ID, err)
			}
			s.Log.Warn("republished a document that stayed queued", "tenant", d.TenantID, "doc", d.ID)
			total++
		}
		if len(docs) < batch {
			return total, nil
		}
	}
}

func (s *Service) publish(ctx context.Context, doc domain.Document, requestID string) (*EventRef, error) {
	if s.Publisher == nil || s.Validator == nil {
		return nil, errors.New("no event publisher configured")
	}
	ev := events.Submitted{
		EventID: events.NewEventID(), EventType: events.TypeSubmitted, TenantID: doc.TenantID, DocID: doc.ID,
		ContentHash: doc.ContentHash, SubmittedAt: s.now().UTC(), RequestID: requestID,
	}
	value, err := s.Validator.Encode(events.TypeSubmitted, ev)
	if err != nil {
		return nil, err
	}
	rec, err := s.Publisher.Produce(ctx, events.Record{
		Topic: s.Topic, Key: []byte(events.Key(doc.TenantID, doc.ID)), Value: value,
		Headers: events.Headers(events.TypeSubmitted, doc.TenantID, requestID, "ragsvc-api"),
	})
	if err != nil {
		return nil, err
	}
	return &EventRef{Topic: rec.Topic, Partition: rec.Partition, Offset: rec.Offset}, nil
}

// IndexDocument chunks, embeds and stores one document version. It implements
// events.Indexer, so the sync path and the Kafka worker share it.
func (s *Service) IndexDocument(ctx context.Context, tenant, docID, contentHash string) (events.IndexOutcome, error) {
	start := time.Now()
	defer func() { s.observe("index", time.Since(start)) }()
	doc, err := s.Store.GetDocument(ctx, tenant, docID)
	if errors.Is(err, domain.ErrNotFound) {
		return events.IndexOutcome{}, fmt.Errorf("%w: document %s/%s does not exist", events.ErrPermanent, tenant, docID)
	}
	if err != nil {
		return events.IndexOutcome{}, err
	}
	if doc.ContentHash != contentHash {
		return events.IndexOutcome{Stale: true}, nil
	}
	if doc.Status == domain.StatusIndexed {
		rev, err := s.Store.Revision(ctx, tenant)
		return events.IndexOutcome{Revision: rev, Chunks: doc.ChunkCount, Embedder: doc.Embedder, AlreadyIndexed: true}, err
	}
	chunks := s.Chunk(doc)
	if len(chunks) == 0 {
		return events.IndexOutcome{}, fmt.Errorf("%w: document %s has no text to index", events.ErrPermanent, docID)
	}
	texts := make([]string, len(chunks))
	for i, c := range chunks {
		texts[i] = c.IndexText()
	}
	t := time.Now()
	vecs, err := embed.Batch(ctx, s.Embedder, texts, s.Opts.EmbedBatchSize, s.Opts.EmbedWorkers)
	s.observe("embed", time.Since(t))
	if err != nil {
		return events.IndexOutcome{}, fmt.Errorf("%w %s: %w", errEmbed, docID, err)
	}
	for i := range chunks {
		chunks[i].Embedding = vecs[i]
	}
	res, err := s.Store.ReplaceChunks(ctx, tenant, docID, contentHash, s.Embedder.Name(), chunks)
	switch {
	case errors.Is(err, domain.ErrStale):
		return events.IndexOutcome{Stale: true}, nil
	case errors.Is(err, domain.ErrNotFound), errors.Is(err, domain.ErrDimension):
		return events.IndexOutcome{}, fmt.Errorf("%w: %v", events.ErrPermanent, err)
	case err != nil:
		return events.IndexOutcome{}, err
	}
	s.Log.Debug("indexed document", "tenant", tenant, "doc", docID, "chunks", res.Chunks, "revision", res.Revision)
	return events.IndexOutcome{Revision: res.Revision, Chunks: res.Chunks, Embedder: s.Embedder.Name()}, nil
}

// errEmbed marks an error of the embedder, as opposed to the store.
var errEmbed = errors.New("embed")

// Unavailable implements events.Indexer. An error counts as an outage when it says
// so itself or when the store, or the embedder for an embedding error, does not
// answer a trivial call either. If they do answer, the document is the cause.
func (s *Service) Unavailable(ctx context.Context, err error) bool {
	if errors.Is(err, store.ErrUnavailable) || httpx.IsAPIError(err, http.StatusTooManyRequests) {
		return true
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if s.Store.Ping(ctx) != nil {
		return true
	}
	if errors.Is(err, errEmbed) {
		_, err := s.Embedder.Embed(ctx, []string{"ping"})
		return err != nil
	}
	return false
}

// MarkFailed implements events.Indexer. The reason may quote a cut off response, so
// it is made storable first.
func (s *Service) MarkFailed(ctx context.Context, tenant, docID, contentHash, reason string) error {
	reason = strings.ReplaceAll(strings.ToValidUTF8(reason, "?"), "\x00", "?")
	return s.Store.MarkFailed(ctx, tenant, docID, contentHash, reason)
}

// Chunk splits a document into chunks (without embeddings).
func (s *Service) Chunk(doc domain.Document) []domain.Chunk {
	pieces := s.Splitter.Split(doc.Body)
	out := make([]domain.Chunk, len(pieces))
	for i, p := range pieces {
		out[i] = domain.Chunk{
			TenantID: doc.TenantID, DocID: doc.ID, Ord: i, Title: doc.Title, HeadingPath: p.HeadingPath,
			Text: doc.Body[p.Start:p.End], Start: p.Start, End: p.End, Tokens: p.Tokens, Metadata: doc.Metadata,
		}
	}
	return out
}

// Delete removes a document.
func (s *Service) Delete(ctx context.Context, tenant, docID string) (int64, error) {
	return s.Store.DeleteDocument(ctx, tenant, docID)
}

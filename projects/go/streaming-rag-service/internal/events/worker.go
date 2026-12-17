// Worker that consumes document submissions, indexes them, retries with backoff
// and dead-letters failures.
//
// Author: Animesh Kumar Dubey

package events

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"
)

// IndexOutcome is what indexing one submission did.
type IndexOutcome struct {
	Revision       int64
	Chunks         int
	Embedder       string
	AlreadyIndexed bool
	// Stale: the document has newer content than the event; its own event will
	// index it, so this one is acknowledged without work.
	Stale bool
}

// Indexer chunks, embeds and stores one document version.
type Indexer interface {
	IndexDocument(ctx context.Context, tenant, docID, contentHash string) (IndexOutcome, error)
	MarkFailed(ctx context.Context, tenant, docID, contentHash, reason string) error
}

// ErrPermanent marks an indexing error that a retry cannot fix (the document is
// gone, its text yields no chunks, the embedder does not match the index).
var ErrPermanent = errors.New("permanent failure")

// Outcomes counted by the worker.
const (
	OutcomeIndexed        = "indexed"
	OutcomeAlreadyIndexed = "already_indexed"
	OutcomeStale          = "stale"
	OutcomeRetry          = "retry"
	OutcomeDeadLettered   = "dead_lettered"
	OutcomePoison         = "poison"
)

// Worker consumes document.submitted and indexes each document.
//
// For every record it: decodes and validates the value (a poison record goes
// straight to the dead-letter topic); calls the Indexer, retrying possibly
// transient errors with exponential backoff up to MaxAttempts; publishes
// document.indexed (or the dead letter) and waits for the acknowledgement; and
// only then commits the record's offset. A crash at any point before the commit
// redelivers the record, and the content hash makes the redelivery a no-op.
type Worker struct {
	Consumer  Consumer
	Producer  Producer
	Indexer   Indexer
	Validator *Validator
	Log       *slog.Logger

	Group        string
	IndexedTopic string
	DLTTopic     string
	MaxAttempts  int
	Backoff      time.Duration
	MaxBackoff   time.Duration
	// Count is called once per outcome (metrics hook); may be nil.
	Count func(outcome string)
	// Heartbeat is called on every poll loop pass (liveness file); may be nil.
	Heartbeat func()
	// sleep is replaceable in tests.
	sleep func(context.Context, time.Duration) error
}

func (w *Worker) count(outcome string) {
	if w.Count != nil {
		w.Count(outcome)
	}
}

func (w *Worker) wait(ctx context.Context, d time.Duration) error {
	if w.sleep != nil {
		return w.sleep(ctx, d)
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// Run polls until ctx is cancelled (returns nil) or a record cannot be
// acknowledged downstream (returns the error; the caller should exit so the
// record is redelivered to a fresh process).
func (w *Worker) Run(ctx context.Context) error {
	for {
		if w.Heartbeat != nil {
			w.Heartbeat()
		}
		recs, err := w.Consumer.Poll(ctx)
		if ctx.Err() != nil || errors.Is(err, ErrClosed) {
			return nil
		}
		if err != nil {
			w.Log.Warn("poll error", "err", err)
		}
		for _, r := range recs {
			if err := w.Handle(ctx, r); err != nil {
				if ctx.Err() != nil {
					return nil // shutting down mid-record: leave it uncommitted
				}
				return err
			}
		}
		w.Consumer.AllowRebalance()
	}
}

type poisonError struct{ err error }

func (p poisonError) Error() string { return p.err.Error() }
func (p poisonError) Unwrap() error { return p.err }

// decode validates a submitted record: headers, schema and key.
func (w *Worker) decode(r Record) (Submitted, error) {
	var s Submitted
	if t := r.Headers[HeaderEventType]; t != "" && t != TypeSubmitted {
		return s, poisonError{fmt.Errorf("unexpected event-type %q", t)}
	}
	version := r.Headers[HeaderSchemaVersion]
	if version == "" {
		version = "1"
	}
	if err := w.Validator.Validate(TypeSubmitted, version, r.Value); err != nil {
		return s, poisonError{err}
	}
	if err := json.Unmarshal(r.Value, &s); err != nil {
		return s, poisonError{err}
	}
	if string(r.Key) != Key(s.TenantID, s.DocID) {
		return s, poisonError{fmt.Errorf("record key %q does not match %q", r.Key, Key(s.TenantID, s.DocID))}
	}
	return s, nil
}

// Handle processes one record to completion, commit included.
func (w *Worker) Handle(ctx context.Context, r Record) error {
	log := w.Log.With("topic", r.Topic, "partition", r.Partition, "offset", r.Offset, "key", string(r.Key))
	sub, err := w.decode(r)
	if err != nil {
		w.count(OutcomePoison)
		log.Warn("poison record, dead-lettering", "err", err)
		if err := w.deadLetter(ctx, r, "poison", err, 1); err != nil {
			return err
		}
		return w.commit(ctx, r, log)
	}
	log = log.With("tenant", sub.TenantID, "doc", sub.DocID)

	start := time.Now()
	var out IndexOutcome
	attempts := 0
	for {
		attempts++
		out, err = w.Indexer.IndexDocument(ctx, sub.TenantID, sub.DocID, sub.ContentHash)
		if err == nil || errors.Is(err, ErrPermanent) || attempts >= max(w.MaxAttempts, 1) || ctx.Err() != nil {
			break
		}
		w.count(OutcomeRetry)
		delay := min(w.Backoff<<(attempts-1), w.MaxBackoff)
		log.Warn("indexing failed, retrying", "attempt", attempts, "backoff", delay, "err", err)
		if werr := w.wait(ctx, delay); werr != nil {
			return werr
		}
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil {
		reason := "max-attempts"
		if errors.Is(err, ErrPermanent) {
			reason = "non-retriable"
		}
		if mErr := w.Indexer.MarkFailed(ctx, sub.TenantID, sub.DocID, sub.ContentHash, err.Error()); mErr != nil {
			log.Warn("could not mark document failed", "err", mErr)
		}
		w.count(OutcomeDeadLettered)
		log.Error("indexing failed, dead-lettering", "reason", reason, "attempts", attempts, "err", err)
		if err := w.deadLetter(ctx, r, reason, err, attempts); err != nil {
			return err
		}
		return w.commit(ctx, r, log)
	}

	if out.Stale {
		w.count(OutcomeStale)
		log.Info("superseded by newer content, skipped")
		return w.commit(ctx, r, log)
	}
	ev := Indexed{
		EventID: NewEventID(), EventType: TypeIndexed, TenantID: sub.TenantID, DocID: sub.DocID,
		ContentHash: sub.ContentHash, Revision: out.Revision, Chunks: out.Chunks, Embedder: out.Embedder,
		AlreadyIndexed: out.AlreadyIndexed, IndexedAt: time.Now().UTC(),
		DurationMS: time.Since(start).Milliseconds(), RequestID: sub.RequestID,
	}
	value, err := w.Validator.Encode(TypeIndexed, ev)
	if err != nil {
		return err
	}
	if _, err := w.Producer.Produce(ctx, Record{
		Topic: w.IndexedTopic, Key: r.Key, Value: value,
		Headers: Headers(TypeIndexed, sub.TenantID, r.Headers[HeaderCorrelationID], "ragsvc-worker"),
	}); err != nil {
		return fmt.Errorf("publish %s: %w", TypeIndexed, err)
	}
	if out.AlreadyIndexed {
		w.count(OutcomeAlreadyIndexed)
	} else {
		w.count(OutcomeIndexed)
	}
	log.Info("indexed", "chunks", out.Chunks, "revision", out.Revision, "already_indexed", out.AlreadyIndexed,
		"attempts", attempts, "duration", time.Since(start))
	return w.commit(ctx, r, log)
}

func (w *Worker) commit(ctx context.Context, r Record, log *slog.Logger) error {
	if err := w.Consumer.Commit(ctx, r); err != nil {
		// a failed commit (for example during a rebalance) only means the record
		// is delivered again, which the content hash makes harmless
		log.Warn("commit failed; the record will be redelivered", "err", err)
	}
	return nil
}

// deadLetter publishes the original record with the failure in its headers.
func (w *Worker) deadLetter(ctx context.Context, r Record, reason string, cause error, attempts int) error {
	h := make(map[string]string, len(r.Headers)+9)
	for k, v := range r.Headers {
		h[k] = v
	}
	errType := fmt.Sprintf("%T", cause)
	var pe poisonError
	if errors.As(cause, &pe) {
		errType = fmt.Sprintf("%T", pe.err)
	}
	msg := cause.Error()
	if len(msg) > 1000 {
		msg = msg[:1000]
	}
	h[DLTReason] = reason
	h[DLTErrorType] = errType
	h[DLTErrorMessage] = msg
	h[DLTAttempts] = strconv.Itoa(attempts)
	h[DLTTopic] = r.Topic
	h[DLTPartition] = strconv.Itoa(int(r.Partition))
	h[DLTOffset] = strconv.FormatInt(r.Offset, 10)
	h[DLTGroup] = w.Group
	h[DLTFailedAt] = time.Now().UTC().Format(time.RFC3339Nano)
	if _, err := w.Producer.Produce(ctx, Record{Topic: w.DLTTopic, Key: r.Key, Value: r.Value, Headers: h}); err != nil {
		return fmt.Errorf("publish dead letter: %w", err)
	}
	return nil
}

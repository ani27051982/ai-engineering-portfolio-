// Author: Animesh Kumar Dubey

// Package domain holds the types shared by the pipeline, the stores and the
// query API: the change event envelope, the enriched index record, and the
// read models the API returns.
package domain

import (
	"errors"
	"regexp"
	"slices"
	"time"
)

// Entity kinds.
const (
	KindTicket  = "ticket"
	KindArticle = "article"
)

// Change operations (Debezium's op field).
const (
	OpCreate = "c"
	OpUpdate = "u"
	OpDelete = "d"
	OpRead   = "r" // a row read by the initial snapshot; indexed as a create
)

// Enrichment sources.
const (
	EnrichLLM      = "llm"      // a language model, output validated
	EnrichStandIn  = "standin"  // the deterministic stand-in, by configuration
	EnrichFallback = "fallback" // the stand-in, because the model failed or broke the schema
	EnrichNone     = "none"     // deletes are not enriched
)

// Categories a ticket or article can be classified into.
var Categories = []string{"billing", "authentication", "integrations", "performance", "data", "notifications", "account", "other"}

// Sentiments a ticket or article can be classified into.
var Sentiments = []string{"negative", "neutral", "positive"}

// ValidCategory reports whether c is a known category.
func ValidCategory(c string) bool { return slices.Contains(Categories, c) }

// ValidSentiment reports whether s is a known sentiment.
func ValidSentiment(s string) bool { return slices.Contains(Sentiments, s) }

// ErrNotFound is returned when an entity does not exist (or belongs to another tenant).
var ErrNotFound = errors.New("not found")

var tenantRE = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)

// ValidTenantID reports whether s is a lower case slug.
func ValidTenantID(s string) bool { return tenantRE.MatchString(s) }

// Key is the Kafka record key of every event about one entity: all its
// versions land on one partition, in order.
func Key(tenant, entityID string) string { return tenant + "/" + entityID }

// Source is the origin of a change (Debezium's source block).
type Source struct {
	System string `json:"system"`
	DB     string `json:"db,omitempty"`
	Table  string `json:"table"`
	TsMS   int64  `json:"ts_ms"`
	LSN    int64  `json:"lsn,omitempty"`
}

// State is one version of a ticket or an article as the source system stores it.
// Tickets use Status, Priority and Channel; articles use Tags.
type State struct {
	ID        string    `json:"id"`
	Title     string    `json:"title"`
	Body      string    `json:"body"`
	Product   string    `json:"product,omitempty"`
	Status    string    `json:"status,omitempty"`
	Priority  string    `json:"priority,omitempty"`
	Channel   string    `json:"channel,omitempty"`
	Tags      []string  `json:"tags,omitempty"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// Envelope is the value of a cdc.event record.
type Envelope struct {
	SchemaVersion int    `json:"schema_version"`
	EventID       string `json:"event_id"`
	Op            string `json:"op"`
	TenantID      string `json:"tenant_id"`
	Kind          string `json:"kind"`
	EntityID      string `json:"entity_id"`
	Version       int64  `json:"version"`
	Before        *State `json:"before"`
	After         *State `json:"after"`
	Source        Source `json:"source"`
	TsMS          int64  `json:"ts_ms"`
}

// Key returns the record key of the envelope.
func (e Envelope) Key() string { return Key(e.TenantID, e.EntityID) }

// SourceTime is when the change happened in the source system.
func (e Envelope) SourceTime() time.Time { return time.UnixMilli(e.Source.TsMS).UTC() }

// Enrichment is what the enrichment stage adds to a ticket or article.
type Enrichment struct {
	Summary   string `json:"summary"`
	Category  string `json:"category"`
	Sentiment string `json:"sentiment"`
	// PII counts the redactions made in code, by type (email, phone, card, ip).
	PII map[string]int `json:"pii,omitempty"`
	// Source is llm, standin, fallback or none.
	Source string `json:"source"`
	Model  string `json:"model"`
	// Error explains a fallback.
	Error string `json:"error,omitempty"`
}

// Chunk is one embedded piece of an entity's text.
type Chunk struct {
	Ord    int    `json:"ord"`
	Text   string `json:"text"`
	Tokens int    `json:"tokens"`
}

// IndexRecord is one entity version ready to be applied to the index. For a
// delete only the identity, Version, Op and timestamps are set.
type IndexRecord struct {
	TenantID     string
	EntityID     string
	Kind         string
	Version      int64
	Op           string
	State        State // PII redacted
	Enrichment   Enrichment
	ContentHash  string
	Chunks       []Chunk
	Vectors      [][]float32 // one per chunk
	EntityVector []float32   // normalised mean of Vectors
	Embedder     string
	EventID      string
	SourceTime   time.Time
}

// Deleted reports whether the record removes the entity.
func (r IndexRecord) Deleted() bool { return r.Op == OpDelete }

// Announcement is what downstream systems are told about one index write
// (emb.index.updated). The store keeps it with the write until it is published.
type Announcement struct {
	TenantID   string    `json:"tenant_id"`
	EntityID   string    `json:"entity_id"`
	Kind       string    `json:"kind"`
	Version    int64     `json:"version"`
	Op         string    `json:"op"`
	EventID    string    `json:"event_id"` // of the change event
	Chunks     int       `json:"chunks"`
	Embedder   string    `json:"embedder"`
	Enrichment string    `json:"enrichment"`
	Category   string    `json:"category,omitempty"`
	Sentiment  string    `json:"sentiment,omitempty"`
	SourceTime time.Time `json:"source_time"`
	IndexedAt  time.Time `json:"indexed_at"`
}

// Announcement describes the write of r, done at the given time.
func (r IndexRecord) Announcement(at time.Time) Announcement {
	return Announcement{TenantID: r.TenantID, EntityID: r.EntityID, Kind: r.Kind, Version: r.Version, Op: r.Op,
		EventID: r.EventID, Chunks: len(r.Chunks), Embedder: r.Embedder, Enrichment: r.Enrichment.Source,
		Category: r.Enrichment.Category, Sentiment: r.Enrichment.Sentiment, SourceTime: r.SourceTime, IndexedAt: at.UTC()}
}

// ApplyResult is what applying an IndexRecord did.
type ApplyResult struct {
	// Applied is false when the store already had this or a newer version.
	Applied bool
	// Previous is the version that was stored before (0 for none).
	Previous int64
}

// Entity is the read model of an indexed ticket or article.
type Entity struct {
	TenantID         string         `json:"tenant_id"`
	EntityID         string         `json:"entity_id"`
	Kind             string         `json:"kind"`
	Version          int64          `json:"version"`
	Deleted          bool           `json:"deleted"`
	Title            string         `json:"title"`
	Body             string         `json:"body"`
	Product          string         `json:"product,omitempty"`
	Status           string         `json:"status,omitempty"`
	Priority         string         `json:"priority,omitempty"`
	Channel          string         `json:"channel,omitempty"`
	Tags             []string       `json:"tags,omitempty"`
	Category         string         `json:"category,omitempty"`
	Sentiment        string         `json:"sentiment,omitempty"`
	Summary          string         `json:"summary,omitempty"`
	EnrichmentSource string         `json:"enrichment_source,omitempty"`
	EnrichmentModel  string         `json:"enrichment_model,omitempty"`
	PII              map[string]int `json:"pii,omitempty"`
	ContentHash      string         `json:"content_hash,omitempty"`
	ChunkCount       int            `json:"chunk_count"`
	Embedder         string         `json:"embedder,omitempty"`
	CreatedAt        time.Time      `json:"created_at"`
	UpdatedAt        time.Time      `json:"updated_at"`
	SourceTime       time.Time      `json:"source_time"`
	IndexedAt        time.Time      `json:"indexed_at"`
}

// EraseText removes everything a deleted entity's row said, and keeps what the
// tombstone needs: the ids, the kind, the version and the times.
func (e *Entity) EraseText() {
	*e = Entity{TenantID: e.TenantID, EntityID: e.EntityID, Kind: e.Kind, Version: e.Version, Deleted: e.Deleted,
		CreatedAt: e.CreatedAt, UpdatedAt: e.UpdatedAt, SourceTime: e.SourceTime, IndexedAt: e.IndexedAt}
}

// VersionEntry is one applied version in an entity's history.
type VersionEntry struct {
	Version     int64     `json:"version"`
	Op          string    `json:"op"`
	Title       string    `json:"title,omitempty"`
	Status      string    `json:"status,omitempty"`
	Category    string    `json:"category,omitempty"`
	Sentiment   string    `json:"sentiment,omitempty"`
	Summary     string    `json:"summary,omitempty"`
	ContentHash string    `json:"content_hash,omitempty"`
	EventID     string    `json:"event_id"`
	SourceTime  time.Time `json:"source_time"`
	AppliedAt   time.Time `json:"applied_at"`
	LagMS       int64     `json:"lag_ms"`
}

// Filter narrows a search.
type Filter struct {
	Kinds     []string  `json:"kinds,omitempty"`
	Category  string    `json:"category,omitempty"`
	Sentiment string    `json:"sentiment,omitempty"`
	From      time.Time `json:"from,omitzero"` // entity updated_at >= From
	To        time.Time `json:"to,omitzero"`   // entity updated_at < To
	ExcludeID string    `json:"-"`
}

// Matches reports whether an entity passes the filter (memory store and tests).
func (f Filter) Matches(e Entity) bool {
	if e.Deleted {
		return false
	}
	if len(f.Kinds) > 0 && !slices.Contains(f.Kinds, e.Kind) {
		return false
	}
	if f.Category != "" && e.Category != f.Category {
		return false
	}
	if f.Sentiment != "" && e.Sentiment != f.Sentiment {
		return false
	}
	if !f.From.IsZero() && e.UpdatedAt.Before(f.From) {
		return false
	}
	if !f.To.IsZero() && !e.UpdatedAt.Before(f.To) {
		return false
	}
	return f.ExcludeID == "" || e.EntityID != f.ExcludeID
}

// Hit is one entity in a search result, represented by its best chunk.
type Hit struct {
	EntityID  string    `json:"entity_id"`
	Kind      string    `json:"kind"`
	Title     string    `json:"title"`
	Category  string    `json:"category,omitempty"`
	Sentiment string    `json:"sentiment,omitempty"`
	Status    string    `json:"status,omitempty"`
	Summary   string    `json:"summary,omitempty"`
	Version   int64     `json:"version"`
	UpdatedAt time.Time `json:"updated_at"`
	Score     float64   `json:"score"`
	ChunkOrd  int       `json:"chunk_ord"`
	Snippet   string    `json:"snippet"`
}

// ListQuery pages through entities, newest first.
type ListQuery struct {
	Kind           string
	Limit          int
	Offset         int
	IncludeDeleted bool
}

// DeadLetter is a record the pipeline gave up on, as kept for the DLQ browser
// (the canonical copy is on the dead-letter topic).
type DeadLetter struct {
	ID           int64             `json:"id"`
	TenantID     string            `json:"tenant_id,omitempty"`
	EntityID     string            `json:"entity_id,omitempty"`
	Topic        string            `json:"topic"`
	Partition    int32             `json:"partition"`
	Offset       int64             `json:"offset"`
	Key          string            `json:"key"`
	Reason       string            `json:"reason"`
	Stage        string            `json:"stage"`
	ErrorType    string            `json:"error_type"`
	ErrorMessage string            `json:"error_message"`
	Attempts     int               `json:"attempts"`
	Payload      string            `json:"payload"`
	Headers      map[string]string `json:"headers"`
	FailedAt     time.Time         `json:"failed_at"`
}

// StoreStats counts what the index holds for a tenant.
type StoreStats struct {
	Tickets     int64 `json:"tickets"`
	Articles    int64 `json:"articles"`
	Deleted     int64 `json:"deleted"`
	Chunks      int64 `json:"chunks"`
	Versions    int64 `json:"versions"`
	DeadLetters int64 `json:"dead_letters"`
}

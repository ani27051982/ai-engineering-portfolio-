// Author: Animesh Kumar Dubey

// Package domain holds the types shared by every layer of the service: documents,
// chunks, retrieval hits and filters. It has no dependencies on storage or transport.
package domain

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"
)

// Document statuses.
const (
	StatusQueued  = "queued"
	StatusIndexed = "indexed"
	StatusFailed  = "failed"
)

// Errors shared by the stores and the service.
var (
	ErrNotFound = errors.New("not found")
	// ErrStale means a document changed while it was being indexed; the newer
	// version will be (or has been) indexed by its own request or event.
	ErrStale = errors.New("document changed while indexing")
	// ErrDimension means the configured embedder does not match the stored vectors.
	ErrDimension = errors.New("embedding dimension mismatch")
)

// Document is one source document of a tenant's knowledge base.
type Document struct {
	TenantID    string            `json:"tenant_id"`
	ID          string            `json:"id"`
	Title       string            `json:"title"`
	Source      string            `json:"source,omitempty"`
	Body        string            `json:"body,omitempty"`
	ContentHash string            `json:"content_hash"`
	Metadata    map[string]string `json:"metadata,omitempty"`
	Status      string            `json:"status"`
	Error       string            `json:"error,omitempty"`
	ChunkCount  int               `json:"chunk_count"`
	Embedder    string            `json:"embedder,omitempty"`
	CreatedAt   time.Time         `json:"created_at"`
	UpdatedAt   time.Time         `json:"updated_at"`
	IndexedAt   *time.Time        `json:"indexed_at,omitempty"`
}

// Chunk is a contiguous span of a document's body. Body[Start:End] == Text.
type Chunk struct {
	TenantID    string            `json:"tenant_id"`
	DocID       string            `json:"doc_id"`
	Ord         int               `json:"ord"`
	Title       string            `json:"title"`
	HeadingPath []string          `json:"heading_path"`
	Text        string            `json:"text"`
	Start       int               `json:"start"`
	End         int               `json:"end"`
	Tokens      int               `json:"tokens"`
	Metadata    map[string]string `json:"metadata,omitempty"`
	Embedding   []float32         `json:"-"`
}

// ID is the stable chunk identifier "<doc id>#<ord>".
func (c Chunk) ID() string { return ChunkID(c.DocID, c.Ord) }

// ChunkID formats a chunk identifier.
func ChunkID(docID string, ord int) string { return fmt.Sprintf("%s#%d", docID, ord) }

// Heading joins the heading path with " > ".
func (c Chunk) Heading() string { return strings.Join(c.HeadingPath, " > ") }

// IndexText is what gets embedded and keyword indexed: the title and heading path
// give a chunk the context a reader would have (a "contextual chunk header").
func (c Chunk) IndexText() string {
	var b strings.Builder
	b.WriteString(c.Title)
	if h := c.Heading(); h != "" {
		b.WriteString(" > ")
		b.WriteString(h)
	}
	b.WriteString("\n")
	b.WriteString(c.Text)
	return b.String()
}

// Hit is one retrieved chunk with the scores that explain its rank.
type Hit struct {
	Chunk   Chunk   `json:"chunk"`
	Score   float64 `json:"score"`
	Keyword *Signal `json:"keyword,omitempty"`
	Vector  *Signal `json:"vector,omitempty"`
}

// Signal is one retriever's rank (1-based) and raw score for a hit.
type Signal struct {
	Rank  int     `json:"rank"`
	Score float64 `json:"score"`
}

// Filter restricts retrieval to chunks whose document metadata contains every
// key/value pair, and (when DocIDs is not empty) to the listed documents.
type Filter struct {
	Metadata map[string]string `json:"metadata,omitempty"`
	DocIDs   []string          `json:"doc_ids,omitempty"`
}

// Match reports whether a chunk passes the filter.
func (f Filter) Match(c Chunk) bool {
	for k, v := range f.Metadata {
		if c.Metadata[k] != v {
			return false
		}
	}
	if len(f.DocIDs) == 0 {
		return true
	}
	for _, id := range f.DocIDs {
		if id == c.DocID {
			return true
		}
	}
	return false
}

// ContentHash is the SHA-256 (hex) of a document's title, body and metadata, so a
// change to any of them re-indexes the document and an identical resubmission does not.
func ContentHash(title, body string, metadata map[string]string) string {
	h := sha256.New()
	h.Write([]byte(title))
	h.Write([]byte{0})
	h.Write([]byte(body))
	h.Write([]byte{0})
	for _, k := range sortedKeys(metadata) {
		h.Write([]byte(k))
		h.Write([]byte{1})
		h.Write([]byte(metadata[k]))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))
}

func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

var (
	idPattern     = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)
	tenantPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)
)

// ValidDocID reports whether s is an acceptable document id.
func ValidDocID(s string) bool { return idPattern.MatchString(s) }

// ValidTenantID reports whether s is an acceptable tenant id.
func ValidTenantID(s string) bool { return tenantPattern.MatchString(s) }

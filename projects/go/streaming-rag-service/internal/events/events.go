// Author: Animesh Kumar Dubey

// Package events carries document ingestion over Kafka: the event types and
// their JSON Schemas, a transport interface with an in-memory implementation
// (tests, offline runs) and a franz-go implementation, and the indexing worker
// that consumes document.submitted with retries, dead letters and offsets
// committed only after the database write.
package events

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"time"

	"github.com/santhosh-tekuri/jsonschema/v6"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/schemas"
)

// Event types and the header names every record carries.
const (
	TypeSubmitted = "document.submitted"
	TypeIndexed   = "document.indexed"

	HeaderEventType     = "event-type"
	HeaderSchemaVersion = "schema-version"
	HeaderContentType   = "content-type"
	HeaderCorrelationID = "correlation-id"
	HeaderProducer      = "producer"
	HeaderTenant        = "tenant-id"
)

// Dead-letter headers added to the original record.
const (
	DLTReason       = "dlt-reason"
	DLTErrorType    = "dlt-error-type"
	DLTErrorMessage = "dlt-error-message"
	DLTAttempts     = "dlt-attempts"
	DLTTopic        = "dlt-original-topic"
	DLTPartition    = "dlt-original-partition"
	DLTOffset       = "dlt-original-offset"
	DLTGroup        = "dlt-consumer-group"
	DLTFailedAt     = "dlt-failed-at"
)

// Submitted is the value of document.submitted v1.
type Submitted struct {
	EventID     string    `json:"event_id"`
	EventType   string    `json:"event_type"`
	TenantID    string    `json:"tenant_id"`
	DocID       string    `json:"doc_id"`
	ContentHash string    `json:"content_hash"`
	SubmittedAt time.Time `json:"submitted_at"`
	RequestID   string    `json:"request_id,omitempty"`
}

// Indexed is the value of document.indexed v1.
type Indexed struct {
	EventID        string    `json:"event_id"`
	EventType      string    `json:"event_type"`
	TenantID       string    `json:"tenant_id"`
	DocID          string    `json:"doc_id"`
	ContentHash    string    `json:"content_hash"`
	Revision       int64     `json:"revision"`
	Chunks         int       `json:"chunks"`
	Embedder       string    `json:"embedder"`
	AlreadyIndexed bool      `json:"already_indexed"`
	IndexedAt      time.Time `json:"indexed_at"`
	DurationMS     int64     `json:"duration_ms"`
	RequestID      string    `json:"request_id,omitempty"`
}

// Key is the record key of every document event: all events of one document
// land in one partition, in order.
func Key(tenant, docID string) string { return tenant + "/" + docID }

// NewEventID returns a random UUID v4.
func NewEventID() string {
	var b [16]byte
	_, _ = rand.Read(b[:]) // crypto/rand.Read never fails on supported platforms
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// Validator validates message values against the embedded schemas.
type Validator struct {
	schemas map[string]*jsonschema.Schema // "<type>.v<n>"
}

// NewValidator compiles every schema in schemas.FS.
func NewValidator() (*Validator, error) {
	v := &Validator{schemas: map[string]*jsonschema.Schema{}}
	entries, err := fs.Glob(schemas.FS, "*.json")
	if err != nil {
		return nil, err
	}
	c := jsonschema.NewCompiler()
	c.AssertFormat()
	for _, name := range entries {
		data, err := fs.ReadFile(schemas.FS, name)
		if err != nil {
			return nil, err
		}
		doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(data))
		if err != nil {
			return nil, fmt.Errorf("schema %s: %w", name, err)
		}
		if err := c.AddResource(name, doc); err != nil {
			return nil, fmt.Errorf("schema %s: %w", name, err)
		}
		sch, err := c.Compile(name)
		if err != nil {
			return nil, fmt.Errorf("schema %s: %w", name, err)
		}
		v.schemas[strings.TrimSuffix(name, ".json")] = sch
	}
	return v, nil
}

// Versions lists the schema keys ("document.submitted.v1", ...).
func (v *Validator) Versions() []string {
	out := make([]string, 0, len(v.schemas))
	for k := range v.schemas {
		out = append(out, k)
	}
	return out
}

// ErrUnknownSchema is returned for an event type and version without a schema file.
var ErrUnknownSchema = errors.New("no schema for this event type and version")

// Validate checks value against the schema of eventType at version ("1").
func (v *Validator) Validate(eventType, version string, value []byte) error {
	sch := v.schemas[eventType+".v"+version]
	if sch == nil {
		return fmt.Errorf("%w: %s v%s", ErrUnknownSchema, eventType, version)
	}
	inst, err := jsonschema.UnmarshalJSON(bytes.NewReader(value))
	if err != nil {
		return fmt.Errorf("value is not JSON: %w", err)
	}
	return sch.Validate(inst)
}

// Encode marshals an event and validates it before it can leave the process:
// an invalid outgoing event is a bug.
func (v *Validator) Encode(eventType string, event any) ([]byte, error) {
	data, err := json.Marshal(event)
	if err != nil {
		return nil, err
	}
	if err := v.Validate(eventType, "1", data); err != nil {
		return nil, fmt.Errorf("outgoing %s event is invalid: %w", eventType, err)
	}
	return data, nil
}

// Headers builds the standard headers of an event record.
func Headers(eventType, tenant, correlationID, producer string) map[string]string {
	h := map[string]string{
		HeaderEventType:     eventType,
		HeaderSchemaVersion: "1",
		HeaderContentType:   "application/json",
		HeaderProducer:      producer,
		HeaderTenant:        tenant,
	}
	if correlationID != "" {
		h[HeaderCorrelationID] = correlationID
	}
	return h
}

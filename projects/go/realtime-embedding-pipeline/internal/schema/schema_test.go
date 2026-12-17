// Tests for schema validation: readable event errors, refused outgoing messages
// and schema loading.
//
// Author: Animesh Kumar Dubey

package schema

import (
	"strings"
	"testing"
)

func TestInvalidEventsGiveReadableErrors(t *testing.T) {
	v := MustNew()
	err := v.Validate(CDCEvent, "1", []byte(`{"schema_version":1,"op":"x"}`))
	if err == nil || !strings.Contains(err.Error(), "cdc.event v1") || strings.Contains(err.Error(), "%!") {
		t.Fatalf("err %v", err)
	}
	if err := v.Validate(CDCEvent, "1", []byte(`{`)); err == nil || !strings.Contains(err.Error(), "not JSON") {
		t.Fatalf("err %v", err)
	}
	if err := v.Validate(CDCEvent, "9", []byte(`{}`)); err == nil {
		t.Fatal("unknown version accepted")
	}
}

func TestEncodeRefusesInvalidOutgoingMessages(t *testing.T) {
	v := MustNew()
	if _, err := v.Encode(Enrichment, map[string]any{"summary": "x", "category": "nope", "sentiment": "neutral", "contains_pii": false}); err == nil {
		t.Fatal("invalid category encoded")
	}
	b, err := v.Encode(Enrichment, map[string]any{"summary": "Card charged twice.", "category": "billing", "sentiment": "negative", "contains_pii": false})
	if err != nil || len(b) == 0 {
		t.Fatal(err)
	}
}

func TestEverySchemaLoads(t *testing.T) {
	if got := len(MustNew().Names()); got != 4 {
		t.Fatalf("%d schemas", got)
	}
}

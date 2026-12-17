// Tests for the synthetic event generator: determinism, validity, version order
// and restamping.
//
// Author: Animesh Kumar Dubey

package synth

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/domain"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/schema"
)

func TestGenerateIsDeterministic(t *testing.T) {
	a, b := Generate(DefaultOptions()), Generate(DefaultOptions())
	if len(a.Events) != len(b.Events) {
		t.Fatal("lengths differ")
	}
	for i := range a.Events {
		if !bytes.Equal(a.Events[i].Value, b.Events[i].Value) || a.Events[i].Key != b.Events[i].Key {
			t.Fatalf("event %d differs", i)
		}
	}
	opt := DefaultOptions()
	opt.Seed = 8
	if c := Generate(opt); bytes.Equal(c.Events[len(c.Events)-1].Value, a.Events[len(a.Events)-1].Value) {
		t.Fatal("seed ignored")
	}
}

func TestEventsAreValidExceptPoison(t *testing.T) {
	v := schema.MustNew()
	ds := Generate(DefaultOptions())
	poison := 0
	for _, e := range ds.Events {
		err := v.Validate(schema.CDCEvent, "1", e.Value)
		var env domain.Envelope
		keyOK := json.Unmarshal(e.Value, &env) == nil && env.Key() == e.Key
		if e.Kind == KindPoison {
			poison++
			if err == nil && keyOK {
				t.Fatalf("poison event is valid: %s", e.Value)
			}
			continue
		}
		if err != nil || !keyOK {
			t.Fatalf("%s event invalid (%v): %s", e.Kind, err, e.Value)
		}
		if e.Headers["tenant-id"] != env.TenantID {
			t.Fatal("tenant header")
		}
	}
	s := ds.Stats
	if poison != s.Poison || s.Duplicates == 0 || s.Stale == 0 || s.Deletes == 0 || s.Updates == 0 || s.Articles != 48 {
		t.Fatalf("stats %+v", s)
	}
	for key, kind := range ds.Labels.Kind {
		if kind == domain.KindTicket && ds.Labels.Issue[key] == "" {
			t.Fatalf("%s has no issue label", key)
		}
	}
}

func TestPerKeyVersionsIncreaseExceptInjectedStale(t *testing.T) {
	ds := Generate(DefaultOptions())
	last := map[string]int64{}
	for _, e := range ds.Events {
		if e.Kind != KindNormal {
			continue
		}
		var env domain.Envelope
		_ = json.Unmarshal(e.Value, &env)
		if env.Version <= last[e.Key] {
			t.Fatalf("%s version %d after %d", e.Key, env.Version, last[e.Key])
		}
		last[e.Key] = env.Version
	}
}

func TestRestampSetsSourceTime(t *testing.T) {
	ds := Generate(DefaultOptions())
	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	var env domain.Envelope
	_ = json.Unmarshal(Restamp(ds.Events[0].Value, now), &env)
	if !env.SourceTime().Equal(now) {
		t.Fatalf("source time %v", env.SourceTime())
	}
	if got := Restamp([]byte("{"), now); string(got) != "{" {
		t.Fatal("poison changed")
	}
}

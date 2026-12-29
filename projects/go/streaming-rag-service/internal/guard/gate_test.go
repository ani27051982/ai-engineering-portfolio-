// Tests for the citation gate: releasing cited sentences and dropping refusals
// and uncited tails.
//
// Author: Animesh Kumar Dubey

package guard

import (
	"strings"
	"testing"
)

// feed streams text in small pieces, like a model would.
func feed(t *testing.T, g *Gate, text string, size int) {
	t.Helper()
	for i := 0; i < len(text); i += size {
		if err := g.Write(text[i:min(i+size, len(text))]); err != nil {
			t.Fatal(err)
		}
	}
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestGateReleasesOnlyCitedSentences(t *testing.T) {
	var out strings.Builder
	g := &Gate{NSources: 2, Emit: func(s string) error { out.WriteString(s); return nil }}
	feed(t, g, "Leave is 28 days [1]. I think it is generous. Carry-over is 5 days [2]. Ask source three [3].", 3)
	want := "Leave is 28 days [1]. Carry-over is 5 days [2]."
	if out.String() != want || g.Answer() != want {
		t.Fatalf("emitted %q, answer %q", out.String(), g.Answer())
	}
	if len(g.Kept) != 2 || len(g.Dropped) != 2 {
		t.Fatalf("kept %d dropped %d", len(g.Kept), len(g.Dropped))
	}
	if g.Dropped[0].Issue != "no citation" || !strings.Contains(g.Dropped[1].Issue, "source 3") {
		t.Fatalf("dropped %+v", g.Dropped)
	}
	if !strings.Contains(g.Raw(), "generous") {
		t.Fatal("Raw must keep everything the model produced")
	}
}

func TestGateWaitsForACitationArrivingAfterThePeriod(t *testing.T) {
	var pieces []string
	g := &Gate{NSources: 1, Emit: func(s string) error { pieces = append(pieces, s); return nil }}
	for _, d := range []string{"Backfills reach back 30 days.", " ", "[1]", " Done [1]."} {
		if err := g.Write(d); err != nil {
			t.Fatal(err)
		}
		if d == "Backfills reach back 30 days." && len(pieces) != 0 {
			t.Fatal("released a sentence before its citation could arrive")
		}
	}
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(pieces, ""); got != "Backfills reach back 30 days. [1] Done [1]." {
		t.Fatalf("got %q", got)
	}
}

func TestGateDropsRefusalMixedIntoAnAnswer(t *testing.T) {
	g := &Gate{NSources: 1}
	feed(t, g, "Tokens expire after a year [1]. "+Refusal, 7)
	if g.Answer() != "Tokens expire after a year [1]." || len(g.Dropped) != 1 || g.Dropped[0].Issue != "refusal" {
		t.Fatalf("answer %q dropped %+v", g.Answer(), g.Dropped)
	}
}

func TestGateDropsUnterminatedUncitedTail(t *testing.T) {
	g := &Gate{NSources: 1}
	feed(t, g, "Fact one [1]. And then the model trails off", 4)
	if g.Answer() != "Fact one [1]." || len(g.Dropped) != 1 {
		t.Fatalf("answer %q dropped %v", g.Answer(), g.Dropped)
	}
}

func TestCloseCutDropsHalfASentence(t *testing.T) {
	for _, c := range []struct{ text, answer, dropped string }{
		{"Fact one [1]. The limit [1] does not apply to", "Fact one [1].", "The limit [1] does not apply to"},
		{"Fact one [1]. Fact two. [1]", "Fact one [1]. Fact two. [1]", ""},
		{"Fact one [1].", "Fact one [1].", ""},
		{"Fact one [1]. By policy [1] the limit is 1.", "Fact one [1].", "By policy [1] the limit is 1."}, // of 1.5
	} {
		g := &Gate{NSources: 1}
		if err := g.Write(c.text); err != nil {
			t.Fatal(err)
		}
		if err := g.CloseCut(); err != nil {
			t.Fatal(err)
		}
		dropped := ""
		if len(g.Dropped) == 1 && g.Dropped[0].Issue == "cut off" {
			dropped = g.Dropped[0].Text
		}
		if g.Answer() != c.answer || dropped != c.dropped {
			t.Errorf("%q: answer %q dropped %+v", c.text, g.Answer(), g.Dropped)
		}
	}
}

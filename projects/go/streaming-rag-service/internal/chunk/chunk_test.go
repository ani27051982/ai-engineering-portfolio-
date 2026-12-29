// Tests for the Markdown chunker: heading paths, offsets, token budget, overlap
// and validation.
//
// Author: Animesh Kumar Dubey

package chunk

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/textproc"
)

const doc = "Intro paragraph about the handbook.\n\n" +
	"## Rotation\n\nShifts last one week.\n\n" +
	"### Handover\n\nWrite a summary of open issues.\n\n" +
	"## Paging\n\n```\n# not a heading inside a fence\n```\nAcknowledge within five minutes.\n"

func TestSplitTracksHeadingPaths(t *testing.T) {
	ps := Splitter{MaxTokens: 200, OverlapTokens: 0}.Split(doc)
	var paths []string
	for _, p := range ps {
		paths = append(paths, strings.Join(p.HeadingPath, " > "))
	}
	want := []string{"", "Rotation", "Rotation > Handover", "Paging"}
	if !slices.Equal(paths, want) {
		t.Fatalf("paths = %q, want %q", paths, want)
	}
	last := doc[ps[3].Start:ps[3].End]
	if !strings.Contains(last, "# not a heading inside a fence") || strings.HasPrefix(last, "##") {
		t.Fatalf("fenced line treated as heading or heading kept in text: %q", last)
	}
}

func TestSplitOffsetsPointIntoTheBody(t *testing.T) {
	ps := Splitter{MaxTokens: 200}.Split(doc)
	for _, p := range ps {
		text := doc[p.Start:p.End]
		if text != strings.TrimSpace(text) || text == "" {
			t.Fatalf("piece %+v is not trimmed: %q", p, text)
		}
		if p.Tokens != textproc.EstimateTokens(text) {
			t.Fatalf("token count %d for %q", p.Tokens, text)
		}
	}
}

func longSection(n int) string {
	var b strings.Builder
	b.WriteString("## Long\n\n")
	for i := range n {
		b.WriteString("Sentence number ")
		b.WriteString(strings.Repeat("x", i%7+1))
		b.WriteString(" talks about retries and backoff in detail. ")
		if i%5 == 4 {
			b.WriteString("\n\n")
		}
	}
	return b.String()
}

func TestSplitRespectsBudgetAndOverlaps(t *testing.T) {
	body := longSection(60)
	s := Splitter{MaxTokens: 80, OverlapTokens: 20}
	ps := s.Split(body)
	if len(ps) < 4 {
		t.Fatalf("expected several pieces, got %d", len(ps))
	}
	for i, p := range ps {
		if p.Tokens > s.MaxTokens {
			t.Fatalf("piece %d has %d tokens > %d", i, p.Tokens, s.MaxTokens)
		}
		if i > 0 && p.Start >= ps[i-1].End {
			t.Fatalf("piece %d does not overlap the previous one (%d >= %d)", i, p.Start, ps[i-1].End)
		}
		if i > 0 && p.Start <= ps[i-1].Start {
			t.Fatalf("piece %d does not advance", i)
		}
	}
	if ps[len(ps)-1].End != len(strings.TrimRight(body, " \n")) {
		t.Fatal("the end of the body was lost")
	}
}

func TestSplitHardCutsAGiantWord(t *testing.T) {
	body := "## Blob\n\n" + strings.Repeat("a", 3000)
	ps := Splitter{MaxTokens: 100, OverlapTokens: 10}.Split(body)
	if len(ps) < 7 {
		t.Fatalf("expected the word to be cut into pieces, got %d", len(ps))
	}
	for _, p := range ps {
		if p.Tokens > 100 {
			t.Fatalf("piece of %d tokens", p.Tokens)
		}
	}
}

func TestNoChunkLiesInsideAnother(t *testing.T) {
	short := "This is a short sentence of ten words or so here. "
	long := strings.Repeat("word ", 125) + "end."
	s := Splitter{MaxTokens: 180, OverlapTokens: 30}
	ps := s.Split(short + short + long + " " + short + short + short + long)
	for i := 1; i < len(ps); i++ {
		if ps[i].Start >= ps[i-1].Start && ps[i].End <= ps[i-1].End {
			t.Errorf("chunk %d (%d-%d) is contained in chunk %d (%d-%d)", i, ps[i].Start, ps[i].End, i-1, ps[i-1].Start, ps[i-1].End)
		}
	}
	if len(ps) < 3 {
		t.Fatalf("%d chunks", len(ps))
	}
}

func TestAHugeHeadingIsShortened(t *testing.T) {
	ps := Splitter{MaxTokens: 60, OverlapTokens: 10}.Split("# " + strings.Repeat("ä", 50000) + "\n\nBody.")
	if len(ps) != 1 || utf8.RuneCountInString(ps[0].HeadingPath[0]) != maxHeadingRunes+3 {
		t.Fatalf("%d chunks, heading of %d bytes", len(ps), len(ps[0].HeadingPath[0]))
	}
}

func TestSplitIsDeterministicAndEmptySafe(t *testing.T) {
	s := Splitter{MaxTokens: 60, OverlapTokens: 10}
	if !slices.EqualFunc(s.Split(doc), s.Split(doc), func(a, b Piece) bool { return a.Start == b.Start && a.End == b.End }) {
		t.Fatal("split is not deterministic")
	}
	if ps := s.Split("   \n\n  "); len(ps) != 0 {
		t.Fatalf("whitespace body gave %d pieces", len(ps))
	}
}

func TestValidate(t *testing.T) {
	for _, s := range []Splitter{{MaxTokens: 0}, {MaxTokens: 100, OverlapTokens: 50}, {MaxTokens: 100, OverlapTokens: -1}} {
		if s.Validate() == nil {
			t.Errorf("%+v accepted", s)
		}
	}
	if err := (Splitter{MaxTokens: 100, OverlapTokens: 20}).Validate(); err != nil {
		t.Fatal(err)
	}
}

func BenchmarkSplitCorpus(b *testing.B) {
	var bodies []string
	total := 0
	_ = filepath.WalkDir("../../data/corpus", func(p string, d os.DirEntry, err error) error {
		if err == nil && strings.HasSuffix(p, ".md") {
			raw, _ := os.ReadFile(p)
			bodies = append(bodies, string(raw))
			total += len(raw)
		}
		return nil
	})
	if len(bodies) == 0 {
		b.Skip("corpus not found")
	}
	s := Splitter{MaxTokens: 180, OverlapTokens: 30}
	b.SetBytes(int64(total))
	b.ReportAllocs()
	for b.Loop() {
		for _, body := range bodies {
			s.Split(body)
		}
	}
}

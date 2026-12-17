// Tests for query rewriting: glossary expansion, glossary loading, validation
// and the LLM fallback.
//
// Author: Animesh Kumar Dubey

package rewrite

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/llm"
)

func TestGlossaryExpandsLongestPhraseFirst(t *testing.T) {
	g := NewGlossary(map[string]string{"work from home": "remote work", "home": "house", "PTO": "paid time off"})
	got, _ := g.Rewrite(context.Background(), "Can I work from home during PTO?")
	if got != "Can I work from home during PTO? remote work paid time off" {
		t.Fatalf("got %q", got)
	}
	same, _ := g.Rewrite(context.Background(), "Unrelated question")
	if same != "Unrelated question" {
		t.Fatalf("got %q", same)
	}
}

func TestLoadGlossary(t *testing.T) {
	g, err := LoadGlossary("../../data/glossary.json")
	if err != nil || len(g.Entries) == 0 {
		t.Fatalf("shipped glossary: %v", err)
	}
	bad := filepath.Join(t.TempDir(), "g.json")
	_ = os.WriteFile(bad, []byte(`[1,2]`), 0o600)
	if _, err := LoadGlossary(bad); err == nil {
		t.Fatal("non-object glossary accepted")
	}
}

func TestValidate(t *testing.T) {
	ok := map[string]string{
		`"annual leave carry over policy"`: "annual leave carry over policy",
		"  webhook retry schedule ":        "webhook retry schedule",
	}
	for in, want := range ok {
		if got, valid := Validate("short question", in); !valid || got != want {
			t.Errorf("Validate(%q) = %q %v", in, got, valid)
		}
	}
	for _, in := range []string{"", "two\nlines", "see https://example.com", "<b>bold</b>", "the and of", string(make([]byte, 500))} {
		if _, valid := Validate("short question", in); valid {
			t.Errorf("Validate(%q) accepted", in)
		}
	}
}

type fakeGen struct {
	out string
	err error
}

func (f fakeGen) Name() string { return "fake" }
func (f fakeGen) Stream(_ context.Context, _ llm.Request, on func(string) error) (llm.Usage, error) {
	if f.out != "" {
		_ = on(f.out)
	}
	return llm.Usage{}, f.err
}

func TestLLMRewriterFallsBackToTheQuestion(t *testing.T) {
	ctx := context.Background()
	q := "pto carry over?"
	if got, _ := (&LLM{Generator: fakeGen{out: "annual leave carry-over rules"}}).Rewrite(ctx, q); got != "annual leave carry-over rules" {
		t.Fatalf("good rewrite: %q", got)
	}
	if got, _ := (&LLM{Generator: fakeGen{out: "Sure! Here is a query:\nleave"}}).Rewrite(ctx, q); got != q {
		t.Fatalf("invalid rewrite used: %q", got)
	}
	got, err := (&LLM{Generator: fakeGen{err: errors.New("down")}}).Rewrite(ctx, q)
	if got != q || err == nil {
		t.Fatalf("failed rewrite: %q %v", got, err)
	}
	if (&LLM{Generator: fakeGen{}}).Name() != "llm:fake" {
		t.Fatal("name")
	}
}

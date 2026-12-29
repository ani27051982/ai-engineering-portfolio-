// Tests for text chunking: token budgets with overlap, overlong sentence splits
// and content hashing.
//
// Author: Animesh Kumar Dubey

package chunk

import (
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/domain"
)

func TestShortTextIsOneChunk(t *testing.T) {
	cs := Chunker{MaxTokens: 120, Overlap: 20}.Split("Card charged twice. Please refund.")
	if len(cs) != 1 || cs[0].Ord != 0 || cs[0].Tokens == 0 {
		t.Fatalf("%+v", cs)
	}
	if len(Chunker{MaxTokens: 120}.Split("   ")) != 0 {
		t.Fatal("empty text produced chunks")
	}
}

func TestLongTextChunksStayUnderBudgetWithOverlap(t *testing.T) {
	var b strings.Builder
	for i := range 40 {
		b.WriteString("Sentence number ")
		b.WriteString(strings.Repeat("word ", i%5+3))
		b.WriteString("ends here. ")
	}
	c := Chunker{MaxTokens: 40, Overlap: 16}
	cs := c.Split(b.String())
	if len(cs) < 4 {
		t.Fatalf("%d chunks", len(cs))
	}
	overlaps := 0
	for i, ch := range cs {
		if ch.Ord != i {
			t.Fatalf("ord %d at %d", ch.Ord, i)
		}
		if ch.Tokens > 40 {
			t.Fatalf("chunk %d has %d tokens", i, ch.Tokens)
		}
		if i > 0 {
			prevLast := lastSentence(cs[i-1].Text)
			if strings.HasPrefix(ch.Text, prevLast) {
				overlaps++
			}
		}
	}
	if overlaps == 0 {
		t.Fatal("no chunk repeats the previous chunk's last sentence")
	}
}

func lastSentence(s string) string {
	parts := strings.SplitAfter(s, ". ")
	return strings.TrimSpace(parts[len(parts)-1])
}

func TestOverlongSentenceIsSplitOnWords(t *testing.T) {
	cs := Chunker{MaxTokens: 20}.Split(strings.Repeat("token ", 200))
	if len(cs) < 5 {
		t.Fatalf("%d chunks", len(cs))
	}
	for _, c := range cs {
		if c.Tokens > 20 {
			t.Fatalf("%d tokens", c.Tokens)
		}
	}
}

func TestContentHashAndEmbedText(t *testing.T) {
	a := ContentHash(domain.KindTicket, "t", "b")
	if a != ContentHash(domain.KindTicket, "t", "b") || a == ContentHash(domain.KindArticle, "t", "b") || len(a) != 64 {
		t.Fatal("content hash")
	}
	if EmbedText("Title", domain.Chunk{Text: "body"}) != "Title\nbody" {
		t.Fatal("embed text")
	}
}

func TestTextWithoutSpacesIsSplitBetweenCharacters(t *testing.T) {
	for name, text := range map[string]string{"base64": strings.Repeat("QUJD", 5000), "japanese": strings.Repeat("請求書が二重です", 800)} {
		cs := Chunker{MaxTokens: 120, Overlap: 20}.Split("Please see: " + text + " thanks")
		var back strings.Builder
		for _, c := range cs {
			if c.Tokens > 120 {
				t.Fatalf("%s: a chunk of %d tokens", name, c.Tokens)
			}
			if !utf8.ValidString(c.Text) {
				t.Fatalf("%s: a character was cut in two", name)
			}
			back.WriteString(c.Text)
		}
		if !strings.Contains(back.String(), text) {
			t.Fatalf("%s: text was lost", name)
		}
	}
}

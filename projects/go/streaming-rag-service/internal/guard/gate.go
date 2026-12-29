// Citation gate that buffers a token stream and releases only sentences that
// pass the citation check.
//
// Author: Animesh Kumar Dubey

package guard

import (
	"strings"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/textproc"
)

// Gate applies the citation check to a token stream. Tokens are buffered until
// their sentence is complete; a sentence that passes CheckSentence is released
// to Emit as the original token pieces, a sentence that fails is dropped and
// recorded. A client therefore never sees an uncited sentence, at the cost of
// receiving text one sentence late.
type Gate struct {
	NSources int
	// Emit receives released text pieces in order.
	Emit func(piece string) error

	buf       string
	starts    []int // start offset in buf of every delta
	processed int   // bytes of buf already released or dropped
	cut       bool  // the stream stopped early
	Kept      []Sentence
	Dropped   []Sentence
}

// Write adds one streamed delta and releases every sentence it completes.
func (g *Gate) Write(delta string) error {
	if delta == "" {
		return nil
	}
	g.starts = append(g.starts, len(g.buf))
	g.buf += delta
	return g.drain(false)
}

// Close releases or drops the final, possibly unterminated sentence.
func (g *Gate) Close() error { return g.drain(true) }

// CloseCut is Close for a stream that stopped early (token limit, refusal in the
// middle): a last sentence without its end is dropped even if it has a citation.
func (g *Gate) CloseCut() error {
	g.cut = true
	return g.drain(true)
}

// ended reports whether a sentence has its closing punctuation, before or after
// its citations. A period right after a digit at the very end may be the point of a
// number that was cut in half ("1." of "1.5"), so it does not count.
func ended(text string) bool {
	if n := len(text); n > 1 && text[n-1] == '.' && text[n-2] >= '0' && text[n-2] <= '9' {
		return false
	}
	text = strings.TrimSpace(citationRE.ReplaceAllString(text, ""))
	return strings.HasSuffix(text, ".") || strings.HasSuffix(text, "!") || strings.HasSuffix(text, "?")
}

// Answer is the released text: the kept sentences joined by spaces.
func (g *Gate) Answer() string {
	parts := make([]string, len(g.Kept))
	for i, s := range g.Kept {
		parts[i] = s.Text
	}
	return strings.Join(parts, " ")
}

// Raw is everything the model produced, kept or not.
func (g *Gate) Raw() string { return g.buf }

func (g *Gate) drain(final bool) error {
	rest := g.buf[g.processed:]
	spans := textproc.SentenceSpans(rest)
	complete := len(spans)
	if !final {
		// the last span may still grow; a span that begins with "[" is a citation
		// still arriving for the sentence before it
		complete = len(spans) - 1
		for complete > 0 && strings.HasPrefix(rest[spans[complete].Start:], "[") {
			complete--
		}
	}
	for i := 0; i < complete; i++ {
		s, e := g.processed+spans[i].Start, g.processed+spans[i].End
		if g.cut && i == len(spans)-1 && !ended(g.buf[s:e]) {
			g.Dropped = append(g.Dropped, Sentence{Text: g.buf[s:e], Citations: Citations(g.buf[s:e]), Issue: "cut off"})
			continue
		}
		if err := g.judge(s, e); err != nil {
			return err
		}
	}
	if complete > 0 {
		g.processed += spans[complete-1].End
	}
	if final {
		g.processed = len(g.buf)
	}
	return nil
}

func (g *Gate) judge(s, e int) error {
	text := g.buf[s:e]
	if IsRefusal(text) {
		g.Dropped = append(g.Dropped, Sentence{Text: text, Issue: "refusal"})
		return nil
	}
	sent := CheckSentence(text, g.NSources)
	if !sent.Valid {
		g.Dropped = append(g.Dropped, sent)
		return nil
	}
	first := len(g.Kept) == 0
	g.Kept = append(g.Kept, sent)
	if g.Emit == nil {
		return nil
	}
	sep := ""
	if !first {
		sep = " "
	}
	for i, ds := range g.starts {
		de := len(g.buf)
		if i+1 < len(g.starts) {
			de = g.starts[i+1]
		}
		lo, hi := max(ds, s), min(de, e)
		if lo >= hi {
			continue
		}
		if err := g.Emit(sep + g.buf[lo:hi]); err != nil {
			return err
		}
		sep = ""
	}
	return nil
}

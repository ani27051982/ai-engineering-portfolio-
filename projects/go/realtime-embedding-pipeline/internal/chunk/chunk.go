// Author: Animesh Kumar Dubey

// Package chunk splits an entity's text into overlapping, sentence aligned
// chunks under a token budget. A ticket is usually one chunk; an article with
// symptoms, cause and resolution sections becomes several, so a search can
// point at the paragraph that answers.
package chunk

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/domain"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/textproc"
)

// Chunker packs whole sentences into chunks of at most MaxTokens estimated
// tokens, repeating up to Overlap tokens of trailing sentences at the start of
// the next chunk. A sentence longer than MaxTokens is split on words, and a word
// longer than that (a pasted base64 block, or Chinese and Japanese text, which
// have no spaces) between characters.
type Chunker struct {
	MaxTokens int
	Overlap   int
}

// Split chunks text. Empty text yields no chunks.
func (c Chunker) Split(text string) []domain.Chunk {
	maxTok := max(c.MaxTokens, 16)
	var sentences []string
	for _, s := range textproc.Sentences(text) {
		sentences = append(sentences, splitLong(s, maxTok)...)
	}
	var out []domain.Chunk
	emit := func(parts []string) {
		t := strings.Join(parts, " ")
		out = append(out, domain.Chunk{Ord: len(out), Text: t, Tokens: textproc.EstimateTokens(t)})
	}
	var cur []string
	curTok, fresh := 0, 0 // fresh: sentences in cur that were not carried over
	for _, s := range sentences {
		st := textproc.EstimateTokens(s)
		if curTok+st > maxTok && fresh > 0 {
			emit(cur)
			// carry trailing sentences (never the whole chunk) within the overlap budget
			var carry []string
			tok := 0
			for i := len(cur) - 1; i > 0; i-- {
				t := textproc.EstimateTokens(cur[i])
				if tok+t > c.Overlap {
					break
				}
				carry = append([]string{cur[i]}, carry...)
				tok += t
			}
			if tok+st > maxTok {
				carry, tok = nil, 0
			}
			cur, curTok, fresh = carry, tok, 0
		}
		cur = append(cur, s)
		curTok += st
		fresh++
	}
	if fresh > 0 {
		emit(cur)
	}
	return out
}

func splitLong(s string, maxTok int) []string {
	if textproc.EstimateTokens(s) <= maxTok {
		return []string{s}
	}
	words := strings.Fields(s)
	var out []string
	var cur []string
	for _, w := range words {
		for textproc.EstimateTokens(w) > maxTok {
			if len(cur) > 0 {
				out = append(out, strings.Join(cur, " "))
				cur = nil
			}
			head := textproc.CutBytes(w, 4*maxTok) // EstimateTokens counts 4 bytes per token
			out = append(out, head)
			w = w[len(head):]
		}
		cand := strings.Join(append(cur, w), " ")
		if textproc.EstimateTokens(cand) > maxTok && len(cur) > 0 {
			out = append(out, strings.Join(cur, " "))
			cur = nil
		}
		cur = append(cur, w)
	}
	if len(cur) > 0 {
		out = append(out, strings.Join(cur, " "))
	}
	return out
}

// EmbedText is the text that is embedded for a chunk: the entity title gives
// every chunk its context.
func EmbedText(title string, c domain.Chunk) string { return title + "\n" + c.Text }

// ContentHash is the SHA-256 of an entity's embedded text (kind, title, body).
// Two versions with the same hash embed to the same vectors.
func ContentHash(kind, title, body string) string {
	h := sha256.New()
	h.Write([]byte(kind))
	h.Write([]byte{0})
	h.Write([]byte(title))
	h.Write([]byte{0})
	h.Write([]byte(body))
	return hex.EncodeToString(h.Sum(nil))
}

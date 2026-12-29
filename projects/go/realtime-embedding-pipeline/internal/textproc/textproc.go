// Author: Animesh Kumar Dubey

// Package textproc has the text helpers the pipeline shares: tokenizing for the
// hashing embedder and the stand-ins, a token estimate for budgets and rate
// limits, sentence splitting, and PII redaction.
package textproc

import (
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"
)

var stopwords = map[string]bool{}

func init() {
	for _, w := range strings.Fields(`a an and are as at be been but by can could did do does for from had has have
	he her his i if in into is it its me my no not of on or our please she so that the their them then there these
	they this to too us was we were what when where which while who why will with would you your hi hello thanks
	thank regards best team`) {
		stopwords[w] = true
	}
}

// Words splits text into lower case alphanumeric words (no stemming, stopwords kept).
func Words(text string) []string {
	return strings.FieldsFunc(strings.ToLower(text), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
}

// Tokens returns the normalised content words of text: lower case, stopwords
// removed, a light suffix stemmer applied ("charged" and "charges" both become
// "charg").
func Tokens(text string) []string {
	words := Words(text)
	out := words[:0]
	for _, w := range words {
		if stopwords[w] || len(w) < 2 {
			continue
		}
		out = append(out, Stem(w))
	}
	return out
}

// Stem strips one common English suffix from words longer than four letters.
func Stem(w string) string {
	if len(w) <= 4 {
		return w
	}
	for _, suf := range []string{"ations", "ation", "ings", "ing", "ies", "ied", "edly", "ed", "es", "ly", "s"} {
		if strings.HasSuffix(w, suf) && len(w)-len(suf) >= 3 {
			return w[:len(w)-len(suf)]
		}
	}
	return w
}

// EstimateTokens approximates the model tokens of text (about 4 characters or
// 0.75 words per token, whichever is larger), for chunk budgets and rate limits.
func EstimateTokens(text string) int {
	byChars := (len(text) + 3) / 4
	byWords := (len(strings.Fields(text))*4 + 2) / 3
	return max(byChars, byWords, 1)
}

var sentenceEnd = regexp.MustCompile(`([.!?])\s+`)

// Sentences splits text into sentences on ., ! or ? followed by white space,
// and on blank lines. Empty pieces are dropped.
func Sentences(text string) []string {
	var out []string
	for _, para := range strings.Split(text, "\n") {
		para = strings.TrimSpace(para)
		if para == "" {
			continue
		}
		marked := sentenceEnd.ReplaceAllString(para, "$1\x00")
		for _, s := range strings.Split(marked, "\x00") {
			if s = strings.TrimSpace(s); s != "" {
				out = append(out, s)
			}
		}
	}
	return out
}

// Truncate shortens s to at most n runes, cutting at a word boundary and adding an ellipsis.
func Truncate(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	cut := string(r[:n])
	if i := strings.LastIndexByte(cut, ' '); i > n/2 {
		cut = cut[:i]
	}
	return strings.TrimRight(cut, " ,;:") + "..."
}

// CutBytes shortens s to at most n bytes without splitting a character.
func CutBytes(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// Author: Animesh Kumar Dubey

// Package textproc has the small text utilities shared by indexing, retrieval and
// guardrails: a tokenizer with a stopword list and a light suffix stripper, a token
// count estimate, and a sentence splitter that keeps character offsets.
package textproc

import (
	"strings"
	"unicode"
	"unicode/utf8"
)

var stopwords = map[string]struct{}{}

func init() {
	for _, w := range strings.Fields(`a about above after again against all am an and any are as at be because been
		before being below between both but by can could did do does doing down during each few for from further
		had has have having he her here hers herself him himself his how i if in into is it its itself just me
		more most my myself no nor not of off on once only or other our ours ourselves out over own same she
		should so some such than that the their theirs them themselves then there these they this those through
		to too under until up very was we were what when where which while who whom why will with would you
		your yours yourself yourselves get gets got also may must shall per via`) {
		stopwords[w] = struct{}{}
	}
}

// IsStopword reports whether a lower case word is on the stopword list.
func IsStopword(w string) bool {
	_, ok := stopwords[w]
	return ok
}

// Words splits text into lower case alphanumeric words, keeping stopwords and
// without stemming. Apostrophes inside words are dropped ("don't" -> "dont").
func Words(text string) []string {
	var out []string
	var b strings.Builder
	flush := func() {
		if b.Len() > 0 {
			out = append(out, b.String())
			b.Reset()
		}
	}
	for _, r := range text {
		switch {
		case unicode.IsLetter(r) || unicode.IsDigit(r):
			b.WriteRune(unicode.ToLower(r))
		case r == '\'' || r == '’':
			// keep contractions together
		default:
			flush()
		}
	}
	flush()
	return out
}

// Tokens returns the index terms of text: lower case words without stopwords,
// light-stemmed. Every retriever and the support gate use this same function.
func Tokens(text string) []string {
	words := Words(text)
	out := words[:0]
	for _, w := range words {
		if IsStopword(w) {
			continue
		}
		out = append(out, Stem(w))
	}
	return out
}

// UniqueTokens returns the distinct tokens of text in first-seen order.
func UniqueTokens(text string) []string {
	seen := map[string]struct{}{}
	var out []string
	for _, t := range Tokens(text) {
		if _, ok := seen[t]; ok {
			continue
		}
		seen[t] = struct{}{}
		out = append(out, t)
	}
	return out
}

// Stem is a deliberately light suffix stripper (plural -s/-es/-ies, -ing, -ed,
// -ly), not a full Porter stemmer: it must never make two unrelated words collide
// in a way a reader could not predict.
func Stem(w string) string {
	n := len(w)
	switch {
	case n <= 3:
		return w
	case strings.HasSuffix(w, "ies") && n > 4:
		return w[:n-3] + "y"
	case strings.HasSuffix(w, "sses"):
		return w[:n-2]
	case strings.HasSuffix(w, "ss") || strings.HasSuffix(w, "us") || strings.HasSuffix(w, "is"):
		return w
	case strings.HasSuffix(w, "ing") && n > 5:
		return trimDouble(w[:n-3])
	case strings.HasSuffix(w, "ed") && n > 4:
		return trimDouble(w[:n-2])
	case strings.HasSuffix(w, "ly") && n > 5:
		return w[:n-2]
	case strings.HasSuffix(w, "es") && n > 4 && (strings.HasSuffix(w, "ches") || strings.HasSuffix(w, "shes") || strings.HasSuffix(w, "xes")):
		return w[:n-2]
	case strings.HasSuffix(w, "s"):
		return w[:n-1]
	}
	return w
}

func trimDouble(w string) string {
	n := len(w)
	if n >= 4 && w[n-1] == w[n-2] && w[n-1] != 'l' && w[n-1] != 's' && w[n-1] != 'z' {
		return w[:n-1]
	}
	return w
}

// EstimateTokens approximates the number of model tokens in text without a
// tokenizer: the larger of chars/4 and words*4/3, which tracks BPE tokenizers on
// English prose within roughly 15 percent.
func EstimateTokens(text string) int {
	if text == "" {
		return 0
	}
	chars := utf8.RuneCountInString(text)
	words := len(strings.Fields(text))
	a := (chars + 3) / 4
	b := (words*4 + 2) / 3
	if a > b {
		return a
	}
	return b
}

// Span is a half-open byte range [Start, End) of a string.
type Span struct {
	Start, End int
}

// SentenceSpans splits text into sentences and returns their byte spans with
// surrounding whitespace trimmed. A sentence ends at ., ! or ? followed by
// whitespace (or the end), or at a newline. A citation such as "[2]" or "[1, 3]"
// that follows the punctuation stays with the sentence before it, so both
// "Fact [1]." and "Fact. [1]" are one sentence.
func SentenceSpans(text string) []Span {
	var spans []Span
	start := 0
	i := 0
	emit := func(end int) {
		s, e := trimSpan(text, start, end)
		if e > s {
			spans = append(spans, Span{s, e})
		}
		start = end
	}
	for i < len(text) {
		c := text[i]
		switch {
		case c == '\n':
			emit(i)
			i++
			start = i
		case (c == '.' || c == '!' || c == '?') && (i+1 == len(text) || isSpace(text[i+1])) && !isAbbreviation(text, i):
			end := i + 1
			// attach a trailing citation group: ". [1]" or ". [1][2]"
			j := end
			for j < len(text) && (text[j] == ' ' || text[j] == '\t') {
				j++
			}
			if k := citationEnd(text, j); k > j {
				end = k
				for end < len(text) && text[end] == '.' {
					end++
				}
			}
			emit(end)
			i = end
		default:
			i++
		}
	}
	emit(len(text))
	return spans
}

// citationEnd returns the end of a run of "[n]" / "[n, m]" groups starting at i,
// or i if there is none.
func citationEnd(text string, i int) int {
	end := i
	for end < len(text) && text[end] == '[' {
		j := end + 1
		digits := 0
		for j < len(text) && (text[j] >= '0' && text[j] <= '9' || text[j] == ',' || text[j] == ' ') {
			if text[j] >= '0' && text[j] <= '9' {
				digits++
			}
			j++
		}
		if digits == 0 || j >= len(text) || text[j] != ']' {
			break
		}
		end = j + 1
		// "[1] [2]": another group after spaces belongs to the same run
		k := end
		for k < len(text) && text[k] == ' ' {
			k++
		}
		if k < len(text) && text[k] == '[' && k > end {
			if e := citationEnd(text, k); e > k {
				return e
			}
		}
	}
	return end
}

// isAbbreviation guards common abbreviations and decimals ("e.g.", "v2.1").
func isAbbreviation(text string, dot int) bool {
	if text[dot] != '.' {
		return false
	}
	j := dot
	for j > 0 && (unicode.IsLetter(rune(text[j-1])) || text[j-1] == '.') {
		j--
	}
	word := strings.ToLower(text[j:dot])
	switch word {
	case "e.g", "i.e", "etc", "vs", "approx", "dr", "mr", "ms", "inc":
		return true
	}
	return false
}

func isSpace(c byte) bool { return c == ' ' || c == '\n' || c == '\t' || c == '\r' }

func trimSpan(text string, s, e int) (int, int) {
	for s < e && isSpace(text[s]) {
		s++
	}
	for e > s && isSpace(text[e-1]) {
		e--
	}
	return s, e
}

// Author: Animesh Kumar Dubey

// Package textproc has the text helpers the pipeline shares: tokenizing for the
// hashing embedder and the stand-ins, a token estimate for budgets and rate
// limits, sentence splitting, and PII redaction.
package textproc

import (
	"regexp"
	"strings"
	"unicode"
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

// PII types replaced by Redact.
const (
	PIIEmail = "email"
	PIICard  = "card"
	PIIIP    = "ip"
	PIIPhone = "phone"
)

var (
	emailRE = regexp.MustCompile(`[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}`)
	cardRE  = regexp.MustCompile(`\b\d(?:[ -]?\d){12,18}\b`)
	ipRE    = regexp.MustCompile(`\b(?:\d{1,3}\.){3}\d{1,3}\b`)
	phoneRE = regexp.MustCompile(`(?:\+\d{1,3}[ .-]?)?(?:\(\d{3}\)|\b\d{3})[ .-]?\d{3}[ .-]?\d{4}\b`)
)

// Redact replaces e-mail addresses, payment card numbers (Luhn checked), IPv4
// addresses and phone numbers with [EMAIL], [CARD], [IP] and [PHONE], and
// counts the replacements by type. It runs in code before any text reaches a
// model, an embedding or the index, whatever the enrichment provider says.
func Redact(text string) (string, map[string]int) {
	counts := map[string]int{}
	text = emailRE.ReplaceAllStringFunc(text, func(string) string { counts[PIIEmail]++; return "[EMAIL]" })
	text = cardRE.ReplaceAllStringFunc(text, func(m string) string {
		if !luhn(m) {
			return m
		}
		counts[PIICard]++
		return "[CARD]"
	})
	text = ipRE.ReplaceAllStringFunc(text, func(m string) string {
		for _, part := range strings.Split(m, ".") {
			if len(part) > 1 && part[0] == '0' || atoi(part) > 255 {
				return m
			}
		}
		counts[PIIIP]++
		return "[IP]"
	})
	text = phoneRE.ReplaceAllStringFunc(text, func(string) string { counts[PIIPhone]++; return "[PHONE]" })
	if len(counts) == 0 {
		counts = nil
	}
	return text, counts
}

// ContainsPII reports whether Redact would change text.
func ContainsPII(text string) bool {
	_, c := Redact(text)
	return len(c) > 0
}

func luhn(s string) bool {
	sum, n, double := 0, 0, false
	for i := len(s) - 1; i >= 0; i-- {
		c := s[i]
		if c < '0' || c > '9' {
			continue
		}
		d := int(c - '0')
		if double {
			d *= 2
			if d > 9 {
				d -= 9
			}
		}
		sum += d
		n++
		double = !double
	}
	return n >= 13 && n <= 19 && sum%10 == 0
}

func atoi(s string) int {
	n := 0
	for _, c := range s {
		n = n*10 + int(c-'0')
	}
	return n
}

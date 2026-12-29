// Decides whether two questions that are close in the embedding ask the same
// thing, so that the semantic cache may answer one with the other's answer.
//
// Author: Animesh Kumar Dubey

package rag

import (
	"slices"
	"strings"
	"unicode"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/embed"
)

// decisive words turn a question into another one while hardly moving its
// embedding: negations, obligations, limits, times, directions, quantities and
// question words.
var decisive = map[string]string{}

func init() {
	for _, w := range strings.Fields(`above after all any before below between both during each either every except
		few fewer first from how inside last least less max maximum min minimum more most must neither never no nobody
		none nor not nothing off on only out outside over per since some to under until up down when where which who
		whom whose why without zero one two three four five six seven eight nine ten half twice`) {
		decisive[w] = w
	}
	// questionWords drops the apostrophe of a contraction.
	for _, w := range strings.Fields(`cannot cant dont doesnt didnt isnt arent wasnt werent wont wouldnt shouldnt
		couldnt mustnt neednt hasnt havent hadnt aint`) {
		decisive[w] = "not"
	}
}

// questionWords are the words of a question in lower case, without punctuation but
// with the signs that carry meaning: "> 100", "-5", "1.5", "$500", "C++". names has
// the words written like a name or an abbreviation: with a capital letter that does
// not come from being the first word.
func questionWords(question string) (words []string, names map[string]bool) {
	names = map[string]bool{}
	rs := []rune(question)
	at := func(i int) rune {
		if i < 0 || i >= len(rs) {
			return ' '
		}
		return rs[i]
	}
	var word []rune
	flush := func() {
		if len(word) == 0 {
			return
		}
		w := strings.ToLower(string(word))
		inner := word
		if len(words) == 0 {
			inner = word[1:]
		}
		if w != "i" && slices.ContainsFunc(inner, unicode.IsUpper) {
			names[w] = true
		}
		words = append(words, w)
		word = nil
	}
	for i, r := range rs {
		switch {
		case unicode.IsLetter(r) || unicode.IsDigit(r) || unicode.IsMark(r),
			r != '`' && unicode.IsSymbol(r) || strings.ContainsRune("%#&@*", r),
			(r == '.' || r == ',') && unicode.IsDigit(at(i-1)) && unicode.IsDigit(at(i+1)),
			r == '-' && unicode.IsSpace(at(i-1)) && unicode.IsDigit(at(i+1)):
			word = append(word, r)
		case r == '\'' || r == '\u2019':
			// keep contractions together
		default:
			flush()
		}
	}
	flush()
	return words, names
}

// sameQuestion returns the check for cached questions. The hashing stand-in drops
// stopwords ("not", "above", "who"), so there the words must be the same, in order;
// case and punctuation may differ. With a real embedding model the decisive words,
// names, numbers and signs must be the same, in order, and the rest is left to the
// similarity.
func (s *Service) sameQuestion(question string) func(string) bool {
	asked, askedNames := questionWords(question)
	sorted := slices.Sorted(slices.Values(asked))
	_, lexical := s.Embedder.(*embed.Hashing)
	return func(cached string) bool {
		words, names := questionWords(cached)
		if slices.Equal(asked, words) {
			return true
		}
		// The same words in another order ("does Ann report to Bob") have nearly the
		// same embedding and need not mean the same.
		if lexical || slices.Equal(sorted, slices.Sorted(slices.Values(words))) {
			return false
		}
		key := func(words []string) []string {
			var out []string
			for _, w := range words {
				if d, ok := decisive[w]; ok {
					out = append(out, d)
				} else if askedNames[w] || names[w] || strings.ContainsFunc(w, func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsMark(r) }) {
					out = append(out, w)
				}
			}
			return out
		}
		return slices.Equal(key(asked), key(words))
	}
}

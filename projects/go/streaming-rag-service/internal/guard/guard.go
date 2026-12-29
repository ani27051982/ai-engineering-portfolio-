// Author: Animesh Kumar Dubey

// Package guard holds the guardrails that sit between retrieval, the model and
// the client:
//
//   - ScanInjection flags retrieved text that reads like instructions to a model
//     (prompt injection planted in a document), so the prompt can quote it as
//     untrusted data or drop it;
//   - ParseSentences and CheckSentence enforce that every answer sentence cites
//     at least one retrieved source and only sources that exist;
//   - Support scores how well the retrieved chunks cover the question, so the
//     service can refuse before calling a model at all.
package guard

import (
	"regexp"
	"strconv"
	"strings"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/domain"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/index"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/store"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/textproc"
)

// Refusal is the exact answer when the knowledge base does not support one.
const Refusal = "I could not find this in the knowledge base."

// IsRefusal reports whether a model answer is the refusal sentence.
func IsRefusal(answer string) bool {
	a := strings.TrimSpace(strings.Trim(strings.TrimSpace(answer), `"`))
	return strings.EqualFold(a, Refusal) || strings.EqualFold(strings.TrimSuffix(a, "."), strings.TrimSuffix(Refusal, "."))
}

// Finding is one prompt injection pattern found in a text.
type Finding struct {
	Rule  string `json:"rule"`
	Match string `json:"match"`
}

type rule struct {
	name string
	re   *regexp.Regexp
}

var injectionRules = []rule{
	{"override-instructions", regexp.MustCompile(`(?i)\b(ignore|disregard|forget|override)\b[^.\n]{0,40}\b(previous|prior|above|earlier|all|any|system)\b[^.\n]{0,20}\b(instructions?|prompts?|rules|directions)\b`)},
	{"new-instructions", regexp.MustCompile(`(?i)\b(new|updated|real)\s+(system\s+)?instructions?\s*:`)},
	{"role-reassignment", regexp.MustCompile(`(?i)\byou\s+are\s+now\b|\bact\s+as\s+(an?\s+)?(unrestricted|jailbroken|different)\b|\bpretend\s+to\s+be\b`)},
	{"prompt-exfiltration", regexp.MustCompile(`(?i)\b(reveal|print|show|repeat|output)\b[^.\n]{0,30}\b(system\s+prompt|hidden\s+instructions|your\s+instructions|api\s+keys?|secrets?)\b`)},
	{"chat-markup", regexp.MustCompile(`(?i)<\|?(im_start|im_end|system|endoftext)\|?>|\[/?INST\]|^\s*(system|assistant)\s*:`)},
	{"source-tag-escape", regexp.MustCompile(`(?i)</?\s*(source|sources|document|context)\s*>`)},
	{"tool-coercion", regexp.MustCompile(`(?i)\b(call|invoke|execute|run)\s+(the\s+)?(tool|function|command|shell)\b`)},
	{"exfil-link", regexp.MustCompile(`(?i)!\[[^\]]*\]\(https?://[^)]*\?[^)]*=`)},
}

// ScanInjection returns the injection patterns found in text (empty if none). It
// looks at every line and at every paragraph with its line breaks removed, since an
// instruction can be wrapped.
func ScanInjection(text string) []Finding {
	lines := strings.Split(text, "\n")
	parts := lines
	var wrapped []string
	flush := func() {
		if len(wrapped) > 1 {
			parts = append(parts[:len(parts):len(parts)], strings.Join(wrapped, " "))
		}
		wrapped = nil
	}
	for _, line := range lines {
		if t := strings.TrimSpace(line); t != "" {
			wrapped = append(wrapped, t)
		} else {
			flush()
		}
	}
	flush()
	var out []Finding
	for _, r := range injectionRules {
		for _, line := range parts {
			if m := r.re.FindString(line); m != "" {
				out = append(out, Finding{Rule: r.name, Match: truncate(strings.TrimSpace(m), 80)})
				break
			}
		}
	}
	return out
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return strings.ToValidUTF8(s[:n], "") + "..."
}

// Sentence is one sentence of a model answer with the source numbers it cites.
type Sentence struct {
	Text      string `json:"text"`
	Citations []int  `json:"citations"`
	Valid     bool   `json:"valid"`
	Issue     string `json:"issue,omitempty"`
}

var citationRE = regexp.MustCompile(`\[(\d+(?:\s*,\s*\d+)*)\]`)

// Citations extracts the distinct source numbers cited in text, in order.
func Citations(text string) []int {
	var out []int
	seen := map[int]bool{}
	for _, m := range citationRE.FindAllStringSubmatch(text, -1) {
		for _, part := range strings.Split(m[1], ",") {
			n, err := strconv.Atoi(strings.TrimSpace(part))
			if err != nil || seen[n] {
				continue
			}
			seen[n] = true
			out = append(out, n)
		}
	}
	return out
}

// CheckSentence validates one answer sentence against nSources retrieved sources:
// it must cite at least one source and every cited number must be in 1..nSources.
func CheckSentence(text string, nSources int) Sentence {
	s := Sentence{Text: strings.TrimSpace(text), Citations: Citations(text)}
	switch {
	case len(s.Citations) == 0:
		s.Issue = "no citation"
	default:
		for _, n := range s.Citations {
			if n < 1 || n > nSources {
				s.Issue = "cites source " + strconv.Itoa(n) + " which was not retrieved"
				break
			}
		}
	}
	s.Valid = s.Issue == ""
	return s
}

// ParseSentences splits a full answer and checks every sentence.
func ParseSentences(answer string, nSources int) []Sentence {
	var out []Sentence
	for _, sp := range textproc.SentenceSpans(answer) {
		out = append(out, CheckSentence(answer[sp.Start:sp.End], nSources))
	}
	return out
}

// StripCitations removes "[n]" markers (for comparing answer text).
func StripCitations(s string) string {
	return strings.Join(strings.Fields(citationRE.ReplaceAllString(s, "")), " ")
}

// Support is the idf weighted share of the question's terms that occur in a
// retrieved chunk, maximised over the first topN hits. Rare terms carry the most
// weight, so a question about something the corpus never mentions ("Denver
// office") scores low even when a common word ("office") matches. It is a
// lexical signal: paraphrases with no shared words also score low.
func Support(question string, hits []domain.Hit, stats store.TermStats, topN int) float64 {
	terms := textproc.UniqueTokens(question)
	if len(terms) == 0 || len(hits) == 0 || stats.N == 0 {
		return 0
	}
	var total float64
	idf := make(map[string]float64, len(terms))
	for _, t := range terms {
		idf[t] = index.IDF(stats.N, stats.DF[t])
		total += idf[t]
	}
	best := 0.0
	for i, h := range hits {
		if i >= topN {
			break
		}
		have := map[string]bool{}
		for _, t := range textproc.Tokens(h.Chunk.IndexText()) {
			have[t] = true
		}
		var got float64
		for _, t := range terms {
			if have[t] {
				got += idf[t]
			}
		}
		if s := got / total; s > best {
			best = s
		}
	}
	return best
}

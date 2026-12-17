// Offline stand-in generator that builds a cited answer from retrieved
// sentences without a model.
//
// Author: Animesh Kumar Dubey

package llm

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/guard"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/textproc"
)

// Extractive is the offline stand-in for a language model. It is NOT a model: it
// copies the one or two sentences of the first sources that cover the most
// question terms, verbatim, appends the source number and streams the result
// word by word. It never paraphrases or combines facts, and it refuses when no
// sentence covers enough of the question.
type Extractive struct {
	// TopSources is how many of the first sources it reads (default 3).
	TopSources int
	// MinCoverage is the share of question terms a sentence (with its section
	// heading) must cover to be used (default 0.34).
	MinCoverage float64
	// TokenDelay is slept between streamed words, to make streaming visible in demos.
	TokenDelay time.Duration
}

// Name implements Generator.
func (e *Extractive) Name() string { return "extractive-stand-in" }

type candidate struct {
	source   int
	order    int
	text     string
	coverage float64
	hits     int
}

// Stream implements Generator.
func (e *Extractive) Stream(ctx context.Context, req Request, onDelta func(string) error) (Usage, error) {
	answer := e.answer(req)
	usage := Usage{
		InputTokens:  textproc.EstimateTokens(req.System) + textproc.EstimateTokens(req.User),
		OutputTokens: textproc.EstimateTokens(answer),
		Estimated:    true,
	}
	for _, w := range splitKeepSpace(answer) {
		if err := ctx.Err(); err != nil {
			return usage, err
		}
		if e.TokenDelay > 0 {
			select {
			case <-ctx.Done():
				return usage, ctx.Err()
			case <-time.After(e.TokenDelay):
			}
		}
		if err := onDelta(w); err != nil {
			return usage, err
		}
	}
	return usage, nil
}

func (e *Extractive) answer(req Request) string {
	top := e.TopSources
	if top <= 0 {
		top = 3
	}
	minCov := e.MinCoverage
	if minCov <= 0 {
		minCov = 0.34
	}
	qterms := textproc.UniqueTokens(req.Question)
	if len(qterms) == 0 {
		return guard.Refusal
	}
	var cands []candidate
	for i, src := range req.Sources {
		if i >= top {
			break
		}
		heading, body := splitHeading(src.Text)
		headTerms := setOf(textproc.Tokens(heading))
		for _, sp := range textproc.SentenceSpans(body) {
			sent := cleanSentence(body[sp.Start:sp.End])
			if len(textproc.Words(sent)) < 4 || len(guard.ScanInjection(sent)) > 0 {
				continue
			}
			have := setOf(textproc.Tokens(sent))
			hits, ctx := 0, 0
			for _, t := range qterms {
				switch {
				case have[t]:
					hits++
				case headTerms[t]:
					ctx++
				}
			}
			if hits == 0 {
				continue
			}
			cov := (float64(hits) + 0.5*float64(ctx)) / float64(len(qterms))
			cands = append(cands, candidate{source: src.N, order: len(cands), text: sent, coverage: cov, hits: hits})
		}
	}
	best := -1
	for i, c := range cands {
		if best < 0 || c.coverage > cands[best].coverage {
			best = i
		}
	}
	if best < 0 || cands[best].coverage < minCov {
		return guard.Refusal
	}
	out := []candidate{cands[best]}
	// A second sentence must earn its place: it covers a question term the best
	// sentence does not, and it is nearly as good (same source) or as good (any
	// other source). Without this, a loosely related sentence from another
	// document tends to ride along and dilute the answer.
	covered := setOf(textproc.Tokens(cands[best].text))
	second := -1
	for i, c := range cands {
		if i == best || c.text == cands[best].text {
			continue
		}
		novel := false
		for _, t := range qterms {
			if !covered[t] && setOf(textproc.Tokens(c.text))[t] {
				novel = true
				break
			}
		}
		floor := 0.75
		if c.source != cands[best].source {
			floor = 1.0
		}
		if !novel || c.coverage < floor*cands[best].coverage {
			continue
		}
		if second < 0 || c.coverage > cands[second].coverage {
			second = i
		}
	}
	if second >= 0 {
		if cands[second].order < cands[best].order && cands[second].source == cands[best].source {
			out = []candidate{cands[second], cands[best]}
		} else {
			out = append(out, cands[second])
		}
	}
	parts := make([]string, len(out))
	for i, c := range out {
		parts[i] = cite(c.text, c.source)
	}
	return strings.Join(parts, " ")
}

// splitHeading separates the "Title > Heading" line that the service prepends to
// stand-in sources from the chunk text.
func splitHeading(text string) (string, string) {
	if h, body, ok := strings.Cut(text, "\n"); ok && strings.HasPrefix(h, "## ") {
		return strings.TrimPrefix(h, "## "), body
	}
	return "", text
}

// cite inserts " [n]" before the sentence's final punctuation.
func cite(sent string, n int) string {
	sent = strings.TrimSpace(sent)
	end := ""
	if k := len(sent); k > 0 && strings.ContainsRune(".!?", rune(sent[k-1])) {
		end, sent = sent[k-1:], sent[:k-1]
	} else {
		end = "."
	}
	return sent + " [" + strconv.Itoa(n) + "]" + end
}

// cleanSentence drops Markdown list markers, emphasis and table pipes.
func cleanSentence(s string) string {
	s = strings.TrimSpace(s)
	for _, p := range []string{"- ", "* ", "+ ", "> "} {
		s = strings.TrimPrefix(s, p)
	}
	if i := strings.Index(s, ". "); i > 0 && i <= 3 && isDigits(s[:i]) {
		s = s[i+2:]
	}
	s = strings.NewReplacer("**", "", "__", "", "`", "").Replace(s)
	s = strings.Trim(s, "| ")
	return strings.Join(strings.Fields(s), " ")
}

func isDigits(s string) bool {
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return s != ""
}

func setOf(xs []string) map[string]bool {
	m := make(map[string]bool, len(xs))
	for _, x := range xs {
		m[x] = true
	}
	return m
}

// splitKeepSpace splits s into words, each carrying its leading space, so the
// pieces concatenate back to s.
func splitKeepSpace(s string) []string {
	var out []string
	start := 0
	for i := 1; i < len(s); i++ {
		if s[i] == ' ' && s[i-1] != ' ' {
			out = append(out, s[start:i])
			start = i
		}
	}
	if start < len(s) {
		out = append(out, s[start:])
	}
	return out
}

// Author: Animesh Kumar Dubey

// Package rewrite is the optional query rewriting step that runs before
// retrieval. The question shown to the model is never rewritten; only the
// retrieval query is.
package rewrite

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/llm"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/textproc"
)

// Rewriter turns a user question into a better retrieval query.
type Rewriter interface {
	Name() string
	Rewrite(ctx context.Context, question string) (string, error)
}

// Glossary is the offline stand-in for an LLM rewrite: a lookup table of
// phrases and the corpus vocabulary they map to ("vacation" -> "annual leave").
// Matching phrases append their expansion to the query, so the original words
// still count. It is a stand-in, not a model, and knows only its table.
type Glossary struct {
	Entries map[string]string
	phrases []string
}

// NewGlossary builds a glossary from phrase -> expansion pairs.
func NewGlossary(entries map[string]string) *Glossary {
	g := &Glossary{Entries: map[string]string{}}
	for k, v := range entries {
		k = strings.Join(textproc.Words(k), " ")
		if k != "" && strings.TrimSpace(v) != "" {
			g.Entries[k] = v
			g.phrases = append(g.phrases, k)
		}
	}
	// longest phrase first, so "time off" wins over "time"
	slices.SortFunc(g.phrases, func(a, b string) int {
		if d := len(b) - len(a); d != 0 {
			return d
		}
		return strings.Compare(a, b)
	})
	return g
}

// LoadGlossary reads a JSON object of phrase -> expansion.
func LoadGlossary(path string) (*Glossary, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var m map[string]string
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, fmt.Errorf("glossary %s: %w", path, err)
	}
	return NewGlossary(m), nil
}

// Name implements Rewriter.
func (g *Glossary) Name() string { return "glossary-stand-in" }

// Rewrite implements Rewriter.
func (g *Glossary) Rewrite(_ context.Context, question string) (string, error) {
	text := " " + strings.Join(textproc.Words(question), " ") + " "
	var adds []string
	for _, p := range g.phrases {
		if strings.Contains(text, " "+p+" ") {
			adds = append(adds, g.Entries[p])
			text = strings.ReplaceAll(text, " "+p+" ", " ")
		}
	}
	if len(adds) == 0 {
		return question, nil
	}
	return question + " " + strings.Join(adds, " "), nil
}

// LLM asks a generator for a standalone search query. The output is validated
// (one line, no markup, bounded length, at least one index term) and the
// original question is used
// whenever validation fails, so a bad rewrite can never make retrieval worse
// than no rewrite at all.
type LLM struct {
	Generator llm.Generator
	MaxTokens int
}

const rewritePrompt = `Rewrite the user's question as a short search query for an internal knowledge base.
Expand abbreviations and add the formal terms a policy or handbook would use.
Reply with the query only: one line, no quotes, no explanation.`

// Name implements Rewriter.
func (l *LLM) Name() string { return "llm:" + l.Generator.Name() }

var markupRE = regexp.MustCompile("[<>{}`]|\\bhttps?://")

// Rewrite implements Rewriter.
func (l *LLM) Rewrite(ctx context.Context, question string) (string, error) {
	maxTokens := l.MaxTokens
	if maxTokens <= 0 {
		maxTokens = 64
	}
	out, _, err := llm.Collect(ctx, l.Generator, llm.Request{System: rewritePrompt, User: question, MaxTokens: maxTokens})
	if err != nil {
		return question, err
	}
	if q, ok := Validate(question, out); ok {
		return q, nil
	}
	return question, nil
}

// Validate checks a model rewrite and returns it cleaned, or false.
func Validate(question, rewritten string) (string, bool) {
	q := strings.TrimSpace(strings.Trim(strings.TrimSpace(rewritten), `"'`))
	switch {
	case q == "", strings.Contains(q, "\n"), markupRE.MatchString(q):
		return "", false
	case utf8.RuneCountInString(q) > 3*utf8.RuneCountInString(question)+60:
		return "", false
	}
	if len(textproc.UniqueTokens(q)) == 0 {
		return "", false
	}
	return q, true
}

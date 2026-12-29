// Author: Animesh Kumar Dubey

// Package chunk splits Markdown documents into retrieval chunks.
//
// The splitter is heading aware and recursive: the document is first cut into
// sections at Markdown headings (each section remembers its heading path), then
// any section over the token budget is split at paragraph breaks, then line
// breaks, then sentence ends, then spaces, and the resulting pieces are merged
// greedily back up to the budget with a token overlap between neighbours. Every
// chunk is an exact byte span of the original text, so body[Start:End] is the
// chunk and a citation can always be traced back to its source characters.
package chunk

import (
	"errors"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/textproc"
)

// Splitter holds the chunking parameters.
type Splitter struct {
	// MaxTokens is the token budget of one chunk (estimated, see textproc.EstimateTokens).
	MaxTokens int
	// OverlapTokens is how much of the end of a chunk is repeated at the start of
	// the next one within the same section.
	OverlapTokens int
}

// Piece is one chunk of a document body.
type Piece struct {
	HeadingPath []string
	Start, End  int
	Tokens      int
}

// Validate checks the parameters.
func (s Splitter) Validate() error {
	if s.MaxTokens < 16 {
		return errors.New("chunk: MaxTokens must be at least 16")
	}
	if s.OverlapTokens < 0 || s.OverlapTokens >= s.MaxTokens/2 {
		return errors.New("chunk: OverlapTokens must be between 0 and MaxTokens/2")
	}
	return nil
}

var headingRE = regexp.MustCompile(`^(#{1,6})[ \t]+(.+?)[ \t#]*$`)

// maxHeadingRunes bounds a heading in the path. The path is repeated in every chunk
// of the section, so a "heading" of half a megabyte would be stored and embedded
// hundreds of times.
const maxHeadingRunes = 200

func shorten(heading string) string {
	if utf8.RuneCountInString(heading) <= maxHeadingRunes {
		return heading
	}
	return string([]rune(heading)[:maxHeadingRunes]) + "..."
}

type section struct {
	path       []string
	start, end int
}

// sections cuts body at Markdown ATX headings outside fenced code blocks. Text
// before the first heading forms a section with an empty path.
func sections(body string) []section {
	var out []section
	var stack []string // heading text per level (index = level-1)
	cur := section{start: 0}
	inFence := false
	pos := 0
	for pos <= len(body) {
		nl := strings.IndexByte(body[pos:], '\n')
		lineEnd := len(body)
		next := len(body) + 1
		if nl >= 0 {
			lineEnd = pos + nl
			next = lineEnd + 1
		}
		line := body[pos:lineEnd]
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "```") || strings.HasPrefix(trimmed, "~~~") {
			inFence = !inFence
		}
		if !inFence {
			if m := headingRE.FindStringSubmatch(line); m != nil {
				cur.end = pos
				out = append(out, cur)
				level := len(m[1])
				if len(stack) >= level {
					stack = stack[:level-1]
				}
				for len(stack) < level-1 {
					stack = append(stack, "")
				}
				stack = append(stack, shorten(strings.TrimSpace(m[2])))
				path := make([]string, 0, len(stack))
				for _, h := range stack {
					if h != "" {
						path = append(path, h)
					}
				}
				cur = section{path: path, start: next}
				if next > len(body) {
					cur.start = len(body)
				}
			}
		}
		pos = next
	}
	cur.end = len(body)
	out = append(out, cur)
	return out
}

// Split chunks a document body.
func (s Splitter) Split(body string) []Piece {
	var out []Piece
	for _, sec := range sections(body) {
		start, end := trim(body, sec.start, sec.end)
		if end <= start {
			continue
		}
		atoms := s.atoms(body, span{start, end}, 0)
		for _, c := range s.merge(body, atoms) {
			out = append(out, Piece{
				HeadingPath: sec.path,
				Start:       c.start,
				End:         c.end,
				Tokens:      textproc.EstimateTokens(body[c.start:c.end]),
			})
		}
	}
	return out
}

type span struct{ start, end int }

const (
	levelParagraph = iota
	levelLine
	levelSentence
	levelWord
)

// atoms splits sp down to sentences (through paragraphs and lines, so atom
// boundaries follow the document's structure), and splits further, by words and
// then by hard cuts, only a sentence that alone exceeds the budget. Sentence-sized
// atoms let merge pack chunks tightly and overlap them by whole sentences.
func (s Splitter) atoms(body string, sp span, level int) []span {
	if level > levelSentence && textproc.EstimateTokens(body[sp.start:sp.end]) <= s.MaxTokens {
		return []span{sp}
	}
	if level > levelWord {
		return hardCut(body, sp, s.MaxTokens)
	}
	var parts []span
	switch level {
	case levelParagraph:
		parts = splitOn(body, sp, "\n\n")
	case levelLine:
		parts = splitOn(body, sp, "\n")
	case levelSentence:
		for _, ss := range textproc.SentenceSpans(body[sp.start:sp.end]) {
			parts = append(parts, span{sp.start + ss.Start, sp.start + ss.End})
		}
	case levelWord:
		parts = splitWords(body, sp)
	}
	if len(parts) <= 1 {
		return s.atoms(body, sp, level+1)
	}
	var out []span
	for _, p := range parts {
		out = append(out, s.atoms(body, p, level+1)...)
	}
	return out
}

// breakAfter reports whether atom k is followed by a line break, the boundary a
// chunk prefers to end on.
func breakAfter(body string, atoms []span, k int) bool {
	return k+1 >= len(atoms) || strings.Contains(body[atoms[k].end:atoms[k+1].start], "\n")
}

// merge packs consecutive atoms into chunks of at most MaxTokens. A full chunk
// ends at the last line or paragraph break inside it when that keeps at least
// half the budget, rather than mid-paragraph. Up to OverlapTokens worth of
// trailing atoms are repeated at the start of the next chunk, if the next atom
// still fits after them.
func (s Splitter) merge(body string, atoms []span) []span {
	var out []span
	i := 0
	for i < len(atoms) {
		j := i
		for j+1 < len(atoms) && textproc.EstimateTokens(body[atoms[i].start:atoms[j+1].end]) <= s.MaxTokens {
			j++
		}
		if j+1 < len(atoms) && !breakAfter(body, atoms, j) {
			for k := j - 1; k > i; k-- {
				if textproc.EstimateTokens(body[atoms[i].start:atoms[k].end])*2 < s.MaxTokens {
					break
				}
				if breakAfter(body, atoms, k) {
					j = k
					break
				}
			}
		}
		out = append(out, span{atoms[i].start, atoms[j].end})
		if j+1 >= len(atoms) {
			break
		}
		next := j + 1
		if s.OverlapTokens > 0 {
			for k := j; k > i; k-- {
				if textproc.EstimateTokens(body[atoms[k].start:atoms[j].end]) > s.OverlapTokens {
					break
				}
				// an overlap that leaves no room for the next atom would be a chunk of
				// its own, contained in this one
				if textproc.EstimateTokens(body[atoms[k].start:atoms[j+1].end]) > s.MaxTokens {
					break
				}
				next = k
			}
		}
		i = next
	}
	return out
}

func splitOn(body string, sp span, sep string) []span {
	var out []span
	pos := sp.start
	for pos < sp.end {
		idx := strings.Index(body[pos:sp.end], sep)
		end := sp.end
		if idx >= 0 {
			end = pos + idx
		}
		if s, e := trim(body, pos, end); e > s {
			out = append(out, span{s, e})
		}
		if idx < 0 {
			break
		}
		pos = end + len(sep)
	}
	return out
}

func splitWords(body string, sp span) []span {
	var out []span
	i := sp.start
	for i < sp.end {
		for i < sp.end && isSpace(body[i]) {
			i++
		}
		j := i
		for j < sp.end && !isSpace(body[j]) {
			j++
		}
		if j > i {
			out = append(out, span{i, j})
		}
		i = j
	}
	return out
}

// hardCut splits a single over-long token run at rune boundaries.
func hardCut(body string, sp span, maxTokens int) []span {
	maxBytes := maxTokens * 4
	var out []span
	for s := sp.start; s < sp.end; {
		e := s + maxBytes
		if e >= sp.end {
			e = sp.end
		} else {
			for e > s && !utf8.RuneStart(body[e]) {
				e--
			}
		}
		out = append(out, span{s, e})
		s = e
	}
	return out
}

func trim(body string, s, e int) (int, int) {
	for s < e && isSpace(body[s]) {
		s++
	}
	for e > s && isSpace(body[e-1]) {
		e--
	}
	return s, e
}

func isSpace(c byte) bool { return c == ' ' || c == '\n' || c == '\t' || c == '\r' }

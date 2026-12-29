// Author: Animesh Kumar Dubey

// Package llm has the streaming text generators: OpenAI Chat Completions and
// Anthropic Messages over plain HTTP with Server-Sent Events parsing, and an
// offline extractive stand-in that is not a language model.
package llm

import (
	"bufio"
	"context"
	"errors"
	"io"
	"strings"
)

// Source is a numbered source the stand-in reads directly (real models read the
// rendered prompt instead).
type Source struct {
	N    int
	Text string
}

// Request is one generation request.
type Request struct {
	System    string
	User      string
	MaxTokens int
	// Question and Sources let the extractive stand-in work without parsing the
	// prompt; model adapters ignore them.
	Question string
	Sources  []Source
}

// Usage counts tokens; Estimated is true when they were not reported by a provider.
type Usage struct {
	InputTokens  int  `json:"input_tokens"`
	OutputTokens int  `json:"output_tokens"`
	Estimated    bool `json:"estimated"`
}

// Generator streams an answer, calling onDelta for every text fragment.
type Generator interface {
	Name() string
	Stream(ctx context.Context, req Request, onDelta func(string) error) (Usage, error)
}

// ErrRefused is returned when a provider declines to answer (for example a
// stop reason of "refusal"); the service turns it into a refusal answer.
var ErrRefused = errors.New("llm: the model declined to answer")

// ErrTruncated is returned after the text when the model hit the token limit (or
// the context window), so the last sentence may be incomplete.
var ErrTruncated = errors.New("llm: the answer was cut off by the token limit")

// Collect runs a generator to completion and returns the whole text.
func Collect(ctx context.Context, g Generator, req Request) (string, Usage, error) {
	var b strings.Builder
	u, err := g.Stream(ctx, req, func(d string) error {
		b.WriteString(d)
		return nil
	})
	return b.String(), u, err
}

// Event is one Server-Sent Event.
type Event struct {
	Name string
	Data string
}

// ReadSSE parses a text/event-stream body per the WHATWG rules the providers
// use: "event:" and "data:" fields, multi-line data joined with "\n", comments
// (lines starting with ":") ignored, an empty line dispatching the event.
func ReadSSE(r io.Reader, fn func(Event) error) error {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64*1024), 4*1024*1024)
	var ev Event
	var data []string
	dispatch := func() error {
		if len(data) == 0 && ev.Name == "" {
			return nil
		}
		ev.Data = strings.Join(data, "\n")
		err := fn(ev)
		ev, data = Event{}, nil
		return err
	}
	for sc.Scan() {
		line := strings.TrimSuffix(sc.Text(), "\r")
		if line == "" {
			if err := dispatch(); err != nil {
				return err
			}
			continue
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		field, value, _ := strings.Cut(line, ":")
		value = strings.TrimPrefix(value, " ")
		switch field {
		case "event":
			ev.Name = value
		case "data":
			data = append(data, value)
		}
	}
	if err := sc.Err(); err != nil {
		return err
	}
	return dispatch()
}

// errStop ends ReadSSE early without an error.
var errStop = errors.New("stop")

// Generator that streams text deltas from the OpenAI Chat Completions API.
//
// Author: Animesh Kumar Dubey

package llm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/httpx"
)

// OpenAI streams from POST {BaseURL}/chat/completions.
type OpenAI struct {
	BaseURL string
	APIKey  string
	Model   string
	Poster  httpx.Poster
}

// Name implements Generator.
func (o *OpenAI) Name() string { return "openai:" + o.Model }

type openAIMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type openAIRequest struct {
	Model         string          `json:"model"`
	Messages      []openAIMessage `json:"messages"`
	MaxTokens     int             `json:"max_completion_tokens,omitempty"`
	Stream        bool            `json:"stream"`
	StreamOptions struct {
		IncludeUsage bool `json:"include_usage"`
	} `json:"stream_options"`
}

type openAIChunk struct {
	Choices []struct {
		Delta struct {
			Content string `json:"content"`
			Refusal string `json:"refusal"`
		} `json:"delta"`
		FinishReason *string `json:"finish_reason"`
	} `json:"choices"`
	Usage *struct {
		PromptTokens     int `json:"prompt_tokens"`
		CompletionTokens int `json:"completion_tokens"`
	} `json:"usage"`
	Error *struct {
		Message string `json:"message"`
	} `json:"error"`
}

// Stream implements Generator.
func (o *OpenAI) Stream(ctx context.Context, req Request, onDelta func(string) error) (Usage, error) {
	body := openAIRequest{
		Model: o.Model,
		Messages: []openAIMessage{
			{Role: "system", Content: req.System},
			{Role: "user", Content: req.User},
		},
		MaxTokens: req.MaxTokens,
		Stream:    true,
	}
	body.StreamOptions.IncludeUsage = true
	resp, err := o.Poster.PostJSON(ctx, strings.TrimRight(o.BaseURL, "/")+"/chat/completions",
		map[string]string{"Authorization": "Bearer " + o.APIKey, "Accept": "text/event-stream"}, body)
	if err != nil {
		return Usage{}, fmt.Errorf("openai: %w", err)
	}
	defer resp.Body.Close()

	var usage Usage
	refused, truncated := false, false
	done := false
	err = ReadSSE(resp.Body, func(ev Event) error {
		if ev.Data == "[DONE]" {
			done = true
			return errStop
		}
		var c openAIChunk
		if err := json.Unmarshal([]byte(ev.Data), &c); err != nil {
			return fmt.Errorf("openai: bad stream chunk: %w", err)
		}
		if c.Error != nil {
			return fmt.Errorf("openai: stream error: %s", c.Error.Message)
		}
		if c.Usage != nil {
			usage = Usage{InputTokens: c.Usage.PromptTokens, OutputTokens: c.Usage.CompletionTokens}
		}
		for _, ch := range c.Choices {
			if ch.Delta.Refusal != "" {
				refused = true
			}
			if ch.Delta.Content != "" {
				if err := onDelta(ch.Delta.Content); err != nil {
					return err
				}
			}
			if ch.FinishReason != nil && *ch.FinishReason == "content_filter" {
				refused = true
			}
			if ch.FinishReason != nil && *ch.FinishReason == "length" {
				truncated = true
			}
		}
		return nil
	})
	if err != nil && !errors.Is(err, errStop) {
		return usage, err
	}
	if refused {
		return usage, ErrRefused
	}
	if !done {
		return usage, errors.New("openai: stream ended without [DONE]")
	}
	if truncated {
		return usage, ErrTruncated
	}
	return usage, nil
}

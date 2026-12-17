// Generator that streams text deltas from the Anthropic Messages API.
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

// AnthropicVersion is the anthropic-version header sent with every request.
const AnthropicVersion = "2023-06-01"

// Anthropic streams from POST {BaseURL}/v1/messages.
type Anthropic struct {
	BaseURL string
	APIKey  string
	Model   string
	Poster  httpx.Poster
}

// Name implements Generator.
func (a *Anthropic) Name() string { return "anthropic:" + a.Model }

type anthropicRequest struct {
	Model     string `json:"model"`
	System    string `json:"system"`
	MaxTokens int    `json:"max_tokens"`
	Stream    bool   `json:"stream"`
	Messages  []struct {
		Role    string `json:"role"`
		Content string `json:"content"`
	} `json:"messages"`
}

type anthropicEvent struct {
	Type    string `json:"type"`
	Message struct {
		Usage struct {
			InputTokens  int `json:"input_tokens"`
			OutputTokens int `json:"output_tokens"`
		} `json:"usage"`
	} `json:"message"`
	Delta struct {
		Type       string `json:"type"`
		Text       string `json:"text"`
		StopReason string `json:"stop_reason"`
	} `json:"delta"`
	Usage struct {
		OutputTokens int `json:"output_tokens"`
	} `json:"usage"`
	Error struct {
		Type    string `json:"type"`
		Message string `json:"message"`
	} `json:"error"`
}

// Stream implements Generator. Only text deltas are forwarded; other content
// blocks (for example thinking) are ignored.
func (a *Anthropic) Stream(ctx context.Context, req Request, onDelta func(string) error) (Usage, error) {
	body := anthropicRequest{Model: a.Model, System: req.System, MaxTokens: req.MaxTokens, Stream: true}
	if body.MaxTokens <= 0 {
		body.MaxTokens = 1024
	}
	body.Messages = append(body.Messages, struct {
		Role    string `json:"role"`
		Content string `json:"content"`
	}{"user", req.User})
	resp, err := a.Poster.PostJSON(ctx, strings.TrimRight(a.BaseURL, "/")+"/v1/messages", map[string]string{
		"x-api-key":         a.APIKey,
		"anthropic-version": AnthropicVersion,
		"Accept":            "text/event-stream",
	}, body)
	if err != nil {
		return Usage{}, fmt.Errorf("anthropic: %w", err)
	}
	defer resp.Body.Close()

	var usage Usage
	stopReason := ""
	stopped := false
	err = ReadSSE(resp.Body, func(ev Event) error {
		var e anthropicEvent
		if err := json.Unmarshal([]byte(ev.Data), &e); err != nil {
			return fmt.Errorf("anthropic: bad stream event %q: %w", ev.Name, err)
		}
		switch e.Type {
		case "message_start":
			usage.InputTokens = e.Message.Usage.InputTokens
			usage.OutputTokens = e.Message.Usage.OutputTokens
		case "content_block_delta":
			if e.Delta.Type == "text_delta" && e.Delta.Text != "" {
				return onDelta(e.Delta.Text)
			}
		case "message_delta":
			if e.Delta.StopReason != "" {
				stopReason = e.Delta.StopReason
			}
			if e.Usage.OutputTokens > 0 {
				usage.OutputTokens = e.Usage.OutputTokens
			}
		case "message_stop":
			stopped = true
			return errStop
		case "error":
			return fmt.Errorf("anthropic: stream error %s: %s", e.Error.Type, e.Error.Message)
		}
		return nil
	})
	if err != nil && !errors.Is(err, errStop) {
		return usage, err
	}
	if stopReason == "refusal" {
		return usage, ErrRefused
	}
	if !stopped {
		return usage, errors.New("anthropic: stream ended without message_stop")
	}
	return usage, nil
}

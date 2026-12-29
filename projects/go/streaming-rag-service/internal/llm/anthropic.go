// Generator that streams text deltas from the Anthropic Messages API.
//
// Author: Animesh Kumar Dubey

package llm

import (
	"cmp"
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
	// Effort is output_config.effort (low to max). "" and "auto" mean low for the
	// models that take it and nothing for the others; "off" leaves it out.
	Effort string
	Poster httpx.Poster
}

// takesEffort reports whether a model has the effort setting. The older ones answer
// 400 to it, so a deployment that names one must keep working with the default.
// They do not think unless asked to either.
func takesEffort(model string) bool {
	return !strings.Contains(model, "claude-haiku-4") && !strings.Contains(model, "claude-sonnet-4-5")
}

// thinkingAllowance is added to the answer's token limit. Current models think
// before they answer unless told otherwise, and those tokens count toward
// max_tokens: with the answer's 400 alone a reply can end before its first word.
const thinkingAllowance = 4096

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
	OutputConfig *anthropicOutputConfig `json:"output_config,omitempty"`
}

type anthropicOutputConfig struct {
	Effort string `json:"effort"`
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
	effort := cmp.Or(a.Effort, "auto")
	if takesEffort(a.Model) {
		body.MaxTokens += thinkingAllowance
		if effort == "auto" {
			effort = "low"
		}
	}
	if effort != "auto" && effort != "off" {
		body.OutputConfig = &anthropicOutputConfig{Effort: effort}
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
	if stopReason == "max_tokens" || stopReason == "model_context_window_exceeded" {
		return usage, ErrTruncated
	}
	return usage, nil
}

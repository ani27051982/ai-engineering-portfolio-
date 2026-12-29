// Author: Animesh Kumar Dubey

// Package llm calls chat models over plain HTTP for structured JSON output:
// OpenAI chat completions in JSON mode and Anthropic messages. Callers validate
// what comes back against a JSON Schema before acting on it.
package llm

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/httpx"
)

// Request is one structured-output call.
type Request struct {
	System    string
	User      string
	MaxTokens int
}

// Response is the model's text and token usage.
type Response struct {
	Text         string
	InputTokens  int
	OutputTokens int
}

// Chat is a model that answers one request with JSON text.
type Chat interface {
	Complete(ctx context.Context, req Request) (Response, error)
	Name() string
}

// ErrEmpty is returned when the model sent no text.
var ErrEmpty = errors.New("llm: empty response")

// ExtractJSON returns the JSON object in a model reply: the text itself, or
// the content of a ```json fence, or the span from the first { to the last }.
func ExtractJSON(text string) string {
	t := strings.TrimSpace(text)
	if strings.HasPrefix(t, "```") {
		t = strings.TrimPrefix(t, "```json")
		t = strings.TrimPrefix(t, "```")
		if i := strings.LastIndex(t, "```"); i >= 0 {
			t = t[:i]
		}
		t = strings.TrimSpace(t)
	}
	if strings.HasPrefix(t, "{") && strings.HasSuffix(t, "}") {
		return t
	}
	i, j := strings.IndexByte(t, '{'), strings.LastIndexByte(t, '}')
	if i >= 0 && j > i {
		return t[i : j+1]
	}
	return t
}

// OpenAI calls POST {BaseURL}/chat/completions with response_format json_object.
type OpenAI struct {
	BaseURL string
	APIKey  string
	Model   string
	Poster  httpx.Poster
}

// Name implements Chat.
func (o *OpenAI) Name() string { return "openai:" + o.Model }

type openAIMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type openAIRequest struct {
	Model          string          `json:"model"`
	Messages       []openAIMessage `json:"messages"`
	MaxTokens      int             `json:"max_tokens,omitempty"`
	Temperature    float64         `json:"temperature"`
	ResponseFormat struct {
		Type string `json:"type"`
	} `json:"response_format"`
}

type openAIResponse struct {
	Choices []struct {
		Message struct {
			Content string `json:"content"`
			Refusal string `json:"refusal"`
		} `json:"message"`
		FinishReason string `json:"finish_reason"`
	} `json:"choices"`
	Usage struct {
		PromptTokens     int `json:"prompt_tokens"`
		CompletionTokens int `json:"completion_tokens"`
	} `json:"usage"`
}

// Complete implements Chat.
func (o *OpenAI) Complete(ctx context.Context, req Request) (Response, error) {
	body := openAIRequest{Model: o.Model, MaxTokens: req.MaxTokens, Temperature: 0,
		Messages: []openAIMessage{{Role: "system", Content: req.System}, {Role: "user", Content: req.User}}}
	body.ResponseFormat.Type = "json_object"
	var out openAIResponse
	if err := o.Poster.PostJSON(ctx, strings.TrimRight(o.BaseURL, "/")+"/chat/completions",
		map[string]string{"Authorization": "Bearer " + o.APIKey}, body, &out); err != nil {
		return Response{}, fmt.Errorf("openai chat: %w", err)
	}
	if len(out.Choices) == 0 {
		return Response{}, ErrEmpty
	}
	c := out.Choices[0]
	if c.Message.Refusal != "" {
		return Response{}, fmt.Errorf("openai chat: refused: %s", c.Message.Refusal)
	}
	if c.FinishReason == "length" {
		return Response{}, errors.New("openai chat: output cut at max_tokens")
	}
	if strings.TrimSpace(c.Message.Content) == "" {
		return Response{}, ErrEmpty
	}
	return Response{Text: c.Message.Content, InputTokens: out.Usage.PromptTokens, OutputTokens: out.Usage.CompletionTokens}, nil
}

// AnthropicVersion is the anthropic-version header sent with every request.
const AnthropicVersion = "2023-06-01"

// thinkingRoom is added to every Messages request's max_tokens. Current Claude
// models think before they answer unless told otherwise, and max_tokens caps the
// thinking and the answer together: a limit sized for the answer alone cuts it off.
const thinkingRoom = 4096

// Anthropic calls POST {BaseURL}/v1/messages.
type Anthropic struct {
	BaseURL string
	APIKey  string
	Model   string
	Poster  httpx.Poster
}

// Name implements Chat.
func (a *Anthropic) Name() string { return "anthropic:" + a.Model }

type anthropicRequest struct {
	Model     string          `json:"model"`
	System    string          `json:"system"`
	MaxTokens int             `json:"max_tokens"`
	Messages  []openAIMessage `json:"messages"`
}

type anthropicResponse struct {
	Content []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	} `json:"content"`
	StopReason string `json:"stop_reason"`
	Usage      struct {
		InputTokens  int `json:"input_tokens"`
		OutputTokens int `json:"output_tokens"`
	} `json:"usage"`
}

// Complete implements Chat. Only text blocks are used.
func (a *Anthropic) Complete(ctx context.Context, req Request) (Response, error) {
	maxTok := req.MaxTokens
	if maxTok <= 0 {
		maxTok = 1024
	}
	var out anthropicResponse
	err := a.Poster.PostJSON(ctx, strings.TrimRight(a.BaseURL, "/")+"/v1/messages", map[string]string{
		"x-api-key":         a.APIKey,
		"anthropic-version": AnthropicVersion,
	}, anthropicRequest{Model: a.Model, System: req.System, MaxTokens: maxTok + thinkingRoom,
		Messages: []openAIMessage{{Role: "user", Content: req.User}}}, &out)
	if err != nil {
		return Response{}, fmt.Errorf("anthropic: %w", err)
	}
	switch out.StopReason {
	case "refusal":
		return Response{}, errors.New("anthropic: refused")
	case "max_tokens":
		return Response{}, errors.New("anthropic: output cut at max_tokens")
	}
	var sb strings.Builder
	for _, c := range out.Content {
		if c.Type == "text" {
			sb.WriteString(c.Text)
		}
	}
	if strings.TrimSpace(sb.String()) == "" {
		return Response{}, ErrEmpty
	}
	return Response{Text: sb.String(), InputTokens: out.Usage.InputTokens, OutputTokens: out.Usage.OutputTokens}, nil
}

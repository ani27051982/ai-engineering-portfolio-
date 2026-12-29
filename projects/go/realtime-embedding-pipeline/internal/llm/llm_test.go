// Tests for the OpenAI and Anthropic chat clients: JSON mode, refusals, retries
// and JSON extraction.
//
// Author: Animesh Kumar Dubey

package llm

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/httpx"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/retry"
)

var fast = httpx.Poster{Retry: retry.Policy{MaxAttempts: 3, Base: time.Millisecond, Max: 2 * time.Millisecond}}

func TestOpenAIChatSendsJSONModeAndParses(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" || r.Header.Get("Authorization") != "Bearer sk-test" {
			t.Errorf("path %s auth %q", r.URL.Path, r.Header.Get("Authorization"))
		}
		var req map[string]any
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req["model"] != "gpt-4o-mini" || req["response_format"].(map[string]any)["type"] != "json_object" {
			t.Errorf("request %v", req)
		}
		_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"{\"ok\":true}"},"finish_reason":"stop"}],"usage":{"prompt_tokens":12,"completion_tokens":3}}`))
	}))
	defer srv.Close()
	c := &OpenAI{BaseURL: srv.URL + "/v1", APIKey: "sk-test", Model: "gpt-4o-mini", Poster: fast}
	resp, err := c.Complete(context.Background(), Request{System: "s", User: "u", MaxTokens: 50})
	if err != nil || resp.Text != `{"ok":true}` || resp.InputTokens != 12 || resp.OutputTokens != 3 {
		t.Fatalf("%+v %v", resp, err)
	}
	if c.Name() != "openai:gpt-4o-mini" {
		t.Fatal(c.Name())
	}
}

func TestOpenAIRefusalAndTruncationAreErrors(t *testing.T) {
	for _, body := range []string{
		`{"choices":[{"message":{"content":"","refusal":"no"},"finish_reason":"stop"}]}`,
		`{"choices":[{"message":{"content":"{\"a\":"},"finish_reason":"length"}]}`,
		`{"choices":[]}`,
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(body)) }))
		_, err := (&OpenAI{BaseURL: srv.URL, Model: "m", Poster: fast}).Complete(context.Background(), Request{})
		srv.Close()
		if err == nil {
			t.Errorf("no error for %s", body)
		}
	}
}

func TestAnthropicMessagesRetriesOverloadAndParses(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/messages" || r.Header.Get("x-api-key") != "key" || r.Header.Get("anthropic-version") != AnthropicVersion {
			t.Errorf("path %s headers %v", r.URL.Path, r.Header)
		}
		if calls.Add(1) == 1 {
			w.WriteHeader(529)
			return
		}
		var req anthropicRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.Model != "claude-sonnet-5-5" || req.System != "sys" || req.MaxTokens != 1024+4096 {
			t.Errorf("request %+v", req)
		}
		_, _ = w.Write([]byte(`{"content":[{"type":"text","text":"{\"x\":1}"}],"stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":2}}`))
	}))
	defer srv.Close()
	c := &Anthropic{BaseURL: srv.URL, APIKey: "key", Model: "claude-sonnet-5-5", Poster: fast}
	resp, err := c.Complete(context.Background(), Request{System: "sys", User: "u"})
	if err != nil || resp.Text != `{"x":1}` || calls.Load() != 2 {
		t.Fatalf("%+v %v calls=%d", resp, err, calls.Load())
	}
}

func TestAnthropicBadRequestIsNotRetried(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(400)
		_, _ = w.Write([]byte(`{"error":{"message":"bad"}}`))
	}))
	defer srv.Close()
	_, err := (&Anthropic{BaseURL: srv.URL, Model: "m", Poster: fast}).Complete(context.Background(), Request{})
	if !httpx.IsAPIError(err, 400) || calls.Load() != 1 || !retry.IsPermanent(err) {
		t.Fatalf("err %v calls %d", err, calls.Load())
	}
	if errors.Is(err, ErrEmpty) {
		t.Fatal("wrong error")
	}
}

func TestExtractJSON(t *testing.T) {
	for in, want := range map[string]string{
		`{"a":1}`:                      `{"a":1}`,
		"```json\n{\"a\":1}\n```":      `{"a":1}`,
		`Here you go: {"a":{"b":2}} .`: `{"a":{"b":2}}`,
	} {
		if got := strings.TrimSpace(ExtractJSON(in)); got != want {
			t.Errorf("%q -> %q, want %q", in, got, want)
		}
	}
}

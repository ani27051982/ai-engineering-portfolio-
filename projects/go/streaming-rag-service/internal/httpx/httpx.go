// Author: Animesh Kumar Dubey

// Package httpx has the one HTTP helper the model adapters share: a JSON POST
// that retries rate limits, server errors and connection failures with
// exponential backoff (honouring Retry-After) before any response body is read.
package httpx

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"
)

// APIError is a non-2xx response from a model provider.
type APIError struct {
	Status int
	Body   string
}

func (e *APIError) Error() string { return fmt.Sprintf("http %d: %s", e.Status, e.Body) }

// Retryable reports whether the status is worth retrying.
func (e *APIError) Retryable() bool { return e.Status == http.StatusTooManyRequests || e.Status >= 500 }

// Poster sends JSON POST requests with retries.
type Poster struct {
	Client     *http.Client
	MaxRetries int
	// BaseDelay is the first backoff; it doubles per attempt up to MaxDelay.
	BaseDelay, MaxDelay time.Duration
}

// PostJSON marshals body, POSTs it to url with headers and returns the response
// for a 2xx status (the caller closes the body). Other statuses become *APIError.
func (p Poster) PostJSON(ctx context.Context, url string, headers map[string]string, body any) (*http.Response, error) {
	payload, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	client := p.Client
	if client == nil {
		client = http.DefaultClient
	}
	base, maxDelay := p.BaseDelay, p.MaxDelay
	if base <= 0 {
		base = 500 * time.Millisecond
	}
	if maxDelay <= 0 {
		maxDelay = 8 * time.Second
	}
	var lastErr error
	for attempt := 0; attempt <= p.MaxRetries; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(payload))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json")
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		resp, err := client.Do(req)
		var wait time.Duration
		switch {
		case err != nil:
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			lastErr = err
		case resp.StatusCode >= 200 && resp.StatusCode < 300:
			return resp, nil
		default:
			excerpt, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
			resp.Body.Close()
			apiErr := &APIError{Status: resp.StatusCode, Body: string(bytes.TrimSpace(excerpt))}
			if !apiErr.Retryable() {
				return nil, apiErr
			}
			lastErr = apiErr
			wait = retryAfter(resp.Header.Get("Retry-After"))
		}
		if attempt == p.MaxRetries {
			break
		}
		if wait <= 0 {
			wait = min(base<<attempt, maxDelay)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(wait):
		}
	}
	return nil, fmt.Errorf("after %d attempts: %w", p.MaxRetries+1, lastErr)
}

func retryAfter(v string) time.Duration {
	if v == "" {
		return 0
	}
	if s, err := strconv.Atoi(v); err == nil && s >= 0 {
		return min(time.Duration(s)*time.Second, 30*time.Second)
	}
	return 0
}

// IsAPIError reports whether err wraps an *APIError with the given status.
func IsAPIError(err error, status int) bool {
	var apiErr *APIError
	return errors.As(err, &apiErr) && apiErr.Status == status
}

// Author: Animesh Kumar Dubey

// Package httpx has the one HTTP helper the model adapters share: a JSON POST
// that retries rate limits, server errors and connection failures with
// exponential backoff and jitter (honouring Retry-After), and marks every other
// failure as permanent.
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

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/retry"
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
	Client *http.Client
	Retry  retry.Policy
}

// PostJSON marshals body, POSTs it to url with headers and decodes a 2xx JSON
// response into out. Other statuses become *APIError.
func (p Poster) PostJSON(ctx context.Context, url string, headers map[string]string, body, out any) error {
	payload, err := json.Marshal(body)
	if err != nil {
		return err
	}
	client := p.Client
	if client == nil {
		client = http.DefaultClient
	}
	pol := p.Retry
	if pol.MaxAttempts == 0 {
		pol.MaxAttempts = 3
	}
	var retryAfter time.Duration
	origSleep := pol.Sleep
	pol.Sleep = func(ctx context.Context, d time.Duration) error {
		if retryAfter > 0 {
			d, retryAfter = retryAfter, 0
		}
		if origSleep != nil {
			return origSleep(ctx, d)
		}
		return retry.Sleep(ctx, d)
	}
	_, err = pol.Do(ctx, func(ctx context.Context, _ int) error {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(payload))
		if err != nil {
			return retry.Permanent(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json")
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		resp, err := client.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return retry.Permanent(ctx.Err())
			}
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode < 200 || resp.StatusCode > 299 {
			excerpt, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
			apiErr := &APIError{Status: resp.StatusCode, Body: string(bytes.TrimSpace(excerpt))}
			if !apiErr.Retryable() {
				return retry.Permanent(apiErr)
			}
			retryAfter = parseRetryAfter(resp.Header.Get("Retry-After"))
			return apiErr
		}
		if err := json.NewDecoder(io.LimitReader(resp.Body, 32<<20)).Decode(out); err != nil {
			err = fmt.Errorf("decode response: %w", err)
			var syntax *json.SyntaxError
			var typ *json.UnmarshalTypeError
			if ctx.Err() != nil || errors.As(err, &syntax) || errors.As(err, &typ) {
				return retry.Permanent(err)
			}
			return err // the answer broke off on the way
		}
		return nil
	})
	return err
}

func parseRetryAfter(v string) time.Duration {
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

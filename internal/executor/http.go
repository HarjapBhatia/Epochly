// Package executor makes the HTTP calls to users' servers.
package executor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"epochly/internal/domain"
)

const (
	maxRedirects    = 3
	maxResponseBody = 64 * 1024
)

type Outcome string

const (
	Success   Outcome = "success"
	Temporary Outcome = "temporary" // worth retrying (from stage 7)
	Permanent Outcome = "permanent" // the request itself is wrong, a retry can't help
)

type Result struct {
	StatusCode int    // 0 when there was no answer
	Error      string // empty on success
	Outcome    Outcome
}

// HTTP is safe for many goroutines; share one so connections are reused.
type HTTP struct {
	client *http.Client
}

func NewHTTP() *HTTP {
	return &HTTP{client: &http.Client{
		Transport: &http.Transport{
			DialContext:         (&net.Dialer{Timeout: 5 * time.Second}).DialContext,
			TLSHandshakeTimeout: 5 * time.Second,
			MaxIdleConns:        100,
			IdleConnTimeout:     90 * time.Second,
			ForceAttemptHTTP2:   true,
		},
		CheckRedirect: func(_ *http.Request, via []*http.Request) error {
			if len(via) > maxRedirects {
				return fmt.Errorf("more than %d redirects", maxRedirects)
			}
			return nil
		},
	}}
}

// Call makes one attempt. The target's timeout covers everything: connecting, waiting and reading.
func (h *HTTP) Call(ctx context.Context, run domain.Run, attempt int, target domain.HTTPTarget) Result {
	ctx, cancel := context.WithTimeout(ctx, target.Timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, target.Method, target.URL, strings.NewReader(target.Body))
	if err != nil {
		return Result{Error: err.Error(), Outcome: Permanent}
	}
	req.Header.Set("User-Agent", "Epochly/1.0")
	for name, value := range target.Headers {
		if strings.EqualFold(name, "Host") {
			req.Host = value // Go ignores a Host entry in Header
			continue
		}
		req.Header.Set(name, value)
	}
	// last, so a job can't pretend to be another run
	req.Header.Set("Epochly-Run-Id", run.ID)
	req.Header.Set("Epochly-Attempt", fmt.Sprint(attempt))
	req.Header.Set("Epochly-Scheduled-For", run.ScheduledFor.Format(time.RFC3339Nano))

	resp, err := h.client.Do(req)
	if err != nil {
		return failure(err, target.Timeout)
	}
	defer resp.Body.Close()
	if _, err := io.Copy(io.Discard, io.LimitReader(resp.Body, maxResponseBody)); err != nil {
		return failure(err, target.Timeout)
	}

	result := Result{StatusCode: resp.StatusCode, Outcome: classify(resp.StatusCode)}
	if result.Outcome != Success {
		result.Error = fmt.Sprintf("target answered HTTP %d", resp.StatusCode)
	}
	return result
}

func classify(status int) Outcome {
	switch {
	case status >= 200 && status < 300:
		return Success
	case status >= 500, status == http.StatusTooManyRequests, status == http.StatusRequestTimeout:
		return Temporary
	default:
		return Permanent
	}
}

func failure(err error, timeout time.Duration) Result {
	if errors.Is(err, context.DeadlineExceeded) {
		return Result{Error: fmt.Sprintf("timed out after %v", timeout), Outcome: Temporary}
	}
	// url.Error repeats the whole address, which may contain secrets
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		err = urlErr.Err
	}
	return Result{Error: err.Error(), Outcome: Temporary}
}

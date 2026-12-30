// Package executor makes the HTTP calls to users' servers.
package executor

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"syscall"
	"time"

	"epochly/internal/domain"
)

const (
	maxRedirects    = 3
	maxResponseBody = 64 * 1024
	maxRetryAfter   = 24 * time.Hour // the longest delay a job may have, too
)

type Outcome string

const (
	Success   Outcome = "success"
	Temporary Outcome = "temporary" // worth retrying
	Permanent Outcome = "permanent" // the request itself is wrong, a retry can't help
)

type Result struct {
	StatusCode int    // 0 when there was no answer
	Error      string // empty on success
	Outcome    Outcome
	RetryAfter time.Duration // the target asked to wait at least this long

	// details for the history only
	Headers   http.Header
	Body      []byte // the first 64 KB
	ErrorKind string // timeout, dns, refused, tls or blocked; empty for anything else
}

// HTTP is safe for many goroutines; share one so connections are reused.
type HTTP struct {
	client *http.Client
}

func NewHTTP(guard *Guard) *HTTP {
	return &HTTP{client: &http.Client{
		Transport: &http.Transport{
			DialContext:         guard.DialContext,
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
func (h *HTTP) Call(ctx context.Context, run domain.Run, attempt int, target domain.HTTPTarget, secret string) Result {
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
	timestamp := strconv.FormatInt(time.Now().Unix(), 10)
	req.Header.Set("Epochly-Timestamp", timestamp)
	req.Header.Set("Epochly-Signature", Sign(secret, run.ID, timestamp, target.Body))
	req.Header.Set("Epochly-Scheduled-For", run.ScheduledFor.Format(time.RFC3339Nano))

	resp, err := h.client.Do(req)
	if err != nil {
		return failure(err, target.Timeout)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBody))
	if err != nil {
		return failure(err, target.Timeout)
	}

	result := Result{StatusCode: resp.StatusCode, Outcome: classify(resp.StatusCode), Headers: resp.Header, Body: body}
	if result.Outcome != Success {
		result.Error = fmt.Sprintf("target answered HTTP %d", resp.StatusCode)
	}
	if result.Outcome == Temporary {
		result.RetryAfter = retryAfter(resp.Header.Get("Retry-After"), time.Now())
	}
	return result
}

// retryAfter reads both forms the HTTP standard allows: a number of seconds, or a date.
func retryAfter(header string, now time.Time) time.Duration {
	var wait time.Duration
	if seconds, err := strconv.Atoi(header); err == nil {
		wait = time.Duration(min(seconds, int(maxRetryAfter/time.Second))) * time.Second
	} else if at, err := http.ParseTime(header); err == nil {
		wait = at.Sub(now)
	}
	return min(max(wait, 0), maxRetryAfter)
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
		return Result{Error: fmt.Sprintf("timed out after %v", timeout), ErrorKind: "timeout", Outcome: Temporary}
	}
	if errors.Is(err, errBlocked) {
		return Result{Error: errBlocked.Error(), ErrorKind: "blocked", Outcome: Permanent}
	}
	// url.Error repeats the whole address, which may contain secrets
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		err = urlErr.Err
	}
	return Result{Error: err.Error(), ErrorKind: errorKind(err), Outcome: Temporary}
}

func errorKind(err error) string {
	var dns *net.DNSError
	var cert *tls.CertificateVerificationError
	var record tls.RecordHeaderError
	var alert tls.AlertError
	var netErr net.Error
	switch {
	case errors.As(err, &dns):
		return "dns"
	case errors.Is(err, syscall.ECONNREFUSED):
		return "refused"
	case errors.As(err, &cert), errors.As(err, &record), errors.As(err, &alert):
		return "tls"
	case errors.As(err, &netErr) && netErr.Timeout(): // for example connecting took more than 5 s
		return "timeout"
	default:
		return ""
	}
}

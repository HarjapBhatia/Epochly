package api

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"epochly/internal/clock"
	"epochly/internal/ratelimit"
)

type fakeLimiter struct {
	empty bool
	err   error
	key   string
}

func (f *fakeLimiter) Take(_ context.Context, key string, _ int, _ float64) (ratelimit.Decision, error) {
	f.key = key
	if f.empty {
		return ratelimit.Decision{RetryAfter: 1200 * time.Millisecond}, f.err
	}
	return ratelimit.Decision{Allowed: f.err == nil, Remaining: 7}, f.err
}

func TestRequestLimit(t *testing.T) {
	cases := []struct {
		name, path, key          string
		limiter                  fakeLimiter
		want                     int
		wantRemaining, wantRetry string
	}{
		{"allowed", "/v1/jobs", testKey, fakeLimiter{}, 200, "7", ""},
		{"bucket empty", "/v1/jobs", testKey, fakeLimiter{empty: true}, 429, "0", "2"},
		{"valkey down", "/v1/jobs", testKey, fakeLimiter{err: errors.New("down")}, 200, "", ""},
		{"wrong key", "/v1/jobs", "nope", fakeLimiter{empty: true}, 401, "", ""},
		{"health check is never limited", "/healthz", "", fakeLimiter{empty: true}, 200, "", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest("GET", tc.path, nil)
			req.Header.Set("Authorization", "Bearer "+tc.key)
			rec := httptest.NewRecorder()
			repo := &fakeRepo{}
			NewHandler(repo, repo, &fakeHistory{}, &fakeKeys{}, &tc.limiter, anyURL, clock.RealClock{}).ServeHTTP(rec, req)
			if rec.Code != tc.want || rec.Header().Get("RateLimit-Remaining") != tc.wantRemaining || rec.Header().Get("Retry-After") != tc.wantRetry {
				t.Errorf("got %d %v: %s", rec.Code, rec.Header(), rec.Body)
			}
			if tc.want == http.StatusTooManyRequests && !strings.Contains(rec.Body.String(), `"rate_limited"`) {
				t.Errorf("body: %s", rec.Body)
			}
			if strings.Contains(tc.limiter.key, testKey) {
				t.Error("the API key itself was sent to Valkey")
			}
		})
	}
}

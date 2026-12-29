package api

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"strings"

	"epochly/internal/ratelimit"
)

// the user seeded by the first migration; stage 14 looks up the key's real owner
const devUserID = "00000000-0000-0000-0000-000000000001"

type userIDKey struct{}

func requireKey(apiKey string, next http.Handler) http.Handler {
	want := sha256.Sum256([]byte(apiKey))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		got := sha256.Sum256([]byte(key))
		// constant time: a normal == would leak how much of the key was right
		if !ok || subtle.ConstantTimeCompare(got[:], want[:]) != 1 {
			writeError(w, http.StatusUnauthorized, "unauthorized", "missing or invalid API key")
			return
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), userIDKey{}, devUserID)))
	})
}

const (
	requestBurst      = 20 // requests a key may make at once
	requestsPerMinute = 100
)

type RateLimiter interface {
	Take(ctx context.Context, key string, capacity int, perSecond float64) (ratelimit.Decision, error)
}

// limitRequests runs after requireKey, so every key here is a valid one.
func limitRequests(limiter RateLimiter, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// hashed, because a key must never be stored; stage 14 can use the key's id
		key := fmt.Sprintf("api:%x", sha256.Sum256([]byte(r.Header.Get("Authorization"))))
		d, err := limiter.Take(r.Context(), key, requestBurst, requestsPerMinute/60.0)
		if err != nil {
			// A product choice: when Valkey is down, requests are allowed without a limit, so users can still
			// manage their jobs. To refuse them instead, answer 503 here.
			slog.Warn("request limit not checked", "error", err)
			next.ServeHTTP(w, r)
			return
		}
		w.Header().Set("RateLimit-Limit", strconv.Itoa(requestBurst))
		w.Header().Set("RateLimit-Remaining", strconv.Itoa(d.Remaining))
		if !d.Allowed {
			seconds := int(math.Ceil(d.RetryAfter.Seconds()))
			w.Header().Set("Retry-After", strconv.Itoa(seconds))
			writeError(w, http.StatusTooManyRequests, "rate_limited", fmt.Sprintf("too many requests, try again in %d s", seconds))
			return
		}
		next.ServeHTTP(w, r)
	})
}

func userID(r *http.Request) string {
	return r.Context().Value(userIDKey{}).(string)
}

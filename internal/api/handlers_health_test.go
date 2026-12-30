package api

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"epochly/internal/clock"
)

func TestReadyz(t *testing.T) {
	up := func(context.Context) error { return nil }
	down := func(context.Context) error { return errors.New("secret detail") }
	hangs := func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
	cases := []struct {
		name             string
		postgres, valkey func(context.Context) error
		want             int
		wantBody         string
	}{
		{"all up", up, up, 200, "ok"},
		{"postgres down", down, up, 503, "postgres"},
		{"valkey down", up, down, 503, "valkey"},
		{"valkey does not answer", up, hangs, 503, "valkey"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			handler := NewHandler(&fakeRepo{}, &fakeRepo{}, &fakeHistory{}, &fakeKeys{}, &fakeLimiter{}, anyURL, clock.RealClock{},
				Check{"postgres", tc.postgres}, Check{"valkey", tc.valkey})
			start := time.Now()
			rec := httptest.NewRecorder() // no API key: load balancers have none
			handler.ServeHTTP(rec, httptest.NewRequest("GET", "/readyz", nil))
			body := rec.Body.String()
			if rec.Code != tc.want || !strings.Contains(body, tc.wantBody) || strings.Contains(body, "secret") {
				t.Errorf("got %d %s", rec.Code, body)
			}
			if took := time.Since(start); took > 3*time.Second {
				t.Errorf("took %v", took)
			}

			rec = httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequest("GET", "/healthz", nil))
			if rec.Code != 200 {
				t.Errorf("healthz = %d, must not depend on anything", rec.Code)
			}
		})
	}
}

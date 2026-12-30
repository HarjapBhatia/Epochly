package api

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"epochly/internal/clock"
	"epochly/internal/history"
)

type fakeHistory struct {
	user, id string
	before   time.Time
	limit    int
	err      error
}

func (f *fakeHistory) JobAttempts(_ context.Context, userID, jobID string, before time.Time, limit int) ([]history.Attempt, error) {
	f.user, f.id, f.before, f.limit = userID, jobID, before, limit
	return []history.Attempt{}, f.err
}

func (f *fakeHistory) RunAttempts(_ context.Context, userID, runID string) ([]history.Attempt, error) {
	f.user, f.id = userID, runID
	return []history.Attempt{{RunID: runID, UserID: userID, Attempt: 1}}, f.err
}

func TestHistoryEndpoints(t *testing.T) {
	cases := []struct {
		name, path string
		err        error
		wantStatus int
		wantBody   string
	}{
		{"job", "/v1/jobs/" + jobID + "/attempts", nil, 200, `{"attempts":[]}`},
		{"job, next page", "/v1/jobs/" + jobID + "/attempts?before=2026-12-30T09:00:00.123Z&limit=2", nil, 200, `{"attempts":[]}`},
		{"run", "/v1/runs/" + jobID + "/attempts", nil, 200, `"attempt":1`},
		{"bad id", "/v1/jobs/nope/attempts", nil, 404, "not_found"},
		{"bad run id", "/v1/runs/nope/attempts", nil, 404, "not_found"},
		{"bad time", "/v1/jobs/" + jobID + "/attempts?before=yesterday", nil, 400, "before must be a time"},
		{"bad limit", "/v1/jobs/" + jobID + "/attempts?limit=101", nil, 400, "limit must be"},
		{"mongodb down", "/v1/runs/" + jobID + "/attempts", errors.New("mongo://secret"), 500, "internal"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeHistory{err: tc.err}
			req := httptest.NewRequest("GET", tc.path, nil)
			req.Header.Set("Authorization", "Bearer "+testKey)
			rec := httptest.NewRecorder()
			NewHandler(&fakeRepo{}, &fakeRepo{}, f, &fakeKeys{}, &fakeLimiter{}, anyURL, clock.RealClock{}).ServeHTTP(rec, req)

			body := rec.Body.String()
			if rec.Code != tc.wantStatus || !strings.Contains(body, tc.wantBody) || strings.Contains(body, "secret") {
				t.Errorf("got %d %s", rec.Code, body)
			}
			if rec.Code == 200 && (f.user != devUserID || f.id != jobID) {
				t.Errorf("asked for user %q, id %q", f.user, f.id)
			}
			if strings.Contains(tc.path, "limit=2") && (f.limit != 2 || f.before.Nanosecond() != 123_000_000) {
				t.Errorf("limit %d, before %v", f.limit, f.before)
			}
			if strings.Contains(body, devUserID) {
				t.Error("the answer shows the internal user id")
			}
		})
	}
}

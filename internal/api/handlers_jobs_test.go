package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"epochly/internal/clock"
	"epochly/internal/domain"
)

const (
	testKey  = "test-key"
	jobID    = "01900000-0000-7000-8000-000000000001"
	validJob = `{"name":"hello","schedule":{"kind":"cron","expr":"0 9 * * *"},"timezone":"Asia/Kolkata",
		"target":{"method":"POST","url":"http://localhost:9000/ok","timeout_ms":10000,"headers":{"A":"1","B":"2"}}}`
)

// fakeRepo keeps one job in memory; the real SQL is tested separately
type fakeRepo struct {
	job *domain.Job
	err error
}

func (f *fakeRepo) Create(_ context.Context, j *domain.Job) (*domain.Job, error) {
	j.ID, j.SigningSecret, f.job = jobID, "secret-1", j
	return j, f.err
}

func (f *fakeRepo) Get(_ context.Context, userID, id string) (*domain.Job, error) {
	if f.err != nil {
		return nil, f.err
	}
	if f.job == nil || f.job.ID != id || f.job.UserID != userID || f.job.Status == domain.JobDeleted {
		return nil, domain.ErrNotFound
	}
	j := *f.job
	return &j, nil
}

func (f *fakeRepo) List(context.Context, string, string, int) ([]*domain.Job, error) {
	if f.job == nil {
		return nil, f.err
	}
	return []*domain.Job{f.job}, f.err
}

func (f *fakeRepo) Update(_ context.Context, j *domain.Job) (*domain.Job, error) {
	j.Version++
	f.job = j
	return j, nil
}

func (f *fakeRepo) SetStatus(ctx context.Context, userID, id string, s domain.JobStatus, next time.Time) (*domain.Job, error) {
	j, err := f.Get(ctx, userID, id)
	if err != nil {
		return nil, err
	}
	j.Status, j.NextRunAt = s, next
	return f.Update(ctx, j)
}

func (f *fakeRepo) RotateSecret(ctx context.Context, userID, id string) (*domain.Job, error) {
	j, err := f.Get(ctx, userID, id)
	if err != nil {
		return nil, err
	}
	j.SigningSecret = "secret-2"
	return f.Update(ctx, j)
}

func (f *fakeRepo) CreateNow(context.Context, string, string) (*domain.Run, error) {
	if f.job.Status != domain.JobActive {
		return nil, domain.ErrJobNotActive
	}
	return &domain.Run{ID: "run", JobID: f.job.ID, Status: domain.RunScheduled}, nil
}

type testAPI struct {
	t       *testing.T
	repo    *fakeRepo
	clock   *clock.FakeClock
	handler http.Handler
}

func newTestAPI(t *testing.T) *testAPI {
	repo := &fakeRepo{}
	c := clock.NewFakeClock(time.Date(2026, 12, 21, 3, 0, 0, 0, time.UTC)) // 08:30 IST
	return &testAPI{t, repo, c, NewHandler(repo, repo, &fakeHistory{}, &fakeKeys{}, &fakeLimiter{}, anyURL, c)}
}

// call sends a request, checks the status, and returns the decoded JSON answer
func (a *testAPI) call(method, path, body string, wantStatus int) map[string]any {
	a.t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+testKey)
	rec := httptest.NewRecorder()
	a.handler.ServeHTTP(rec, req)
	if rec.Code != wantStatus {
		a.t.Fatalf("%s %s = %d, want %d: %s", method, path, rec.Code, wantStatus, rec.Body)
	}
	if rec.Body.Len() == 0 {
		return nil
	}
	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		a.t.Fatalf("%s %s: not JSON: %s", method, path, rec.Body)
	}
	return out
}

func errorCode(out map[string]any) any {
	e, _ := out["error"].(map[string]any)
	return e["code"]
}

func TestCreateJobFillsDefaults(t *testing.T) {
	a := newTestAPI(t)
	out := a.call("POST", "/v1/jobs", validJob, http.StatusCreated)

	if out["next_run_at"] != "2026-12-21T03:30:00Z" || out["status"] != "active" || out["version"] != 1.0 {
		t.Errorf("unexpected job: %v", out)
	}
	want := domain.RetryPolicy{MaxAttempts: 3, BaseDelay: 10 * time.Second, MaxDelay: 5 * time.Minute}
	if j := a.repo.job; j.Retry != want || j.Overlap != domain.OverlapSkip || j.Missed != domain.MissedFireOnce {
		t.Errorf("defaults = %+v %s %s", j.Retry, j.Overlap, j.Missed)
	}
}

func TestCreateJobRejectsBadRequests(t *testing.T) {
	cases := []struct {
		name, body string
		status     int
		code       string
	}{
		{"not json", `{`, 400, "bad_request"},
		{"empty body", ``, 400, "bad_request"},
		{"two objects", validJob + validJob, 400, "bad_request"},
		{"misspelled field", strings.Replace(validJob, "timezone", "timezon", 1), 400, "bad_request"},
		{"bad cron", strings.Replace(validJob, "0 9 * * *", "hello", 1), 400, "validation_failed"},
		{"timeout that would wrap around", strings.Replace(validJob, "10000", "18446744073720", 1), 400, "validation_failed"},
		{"retry delay too long", strings.Replace(validJob, `"name"`, `"retry":{"max_ms":9223372036854775807},"name"`, 1), 400, "validation_failed"},
		{"too large", strings.Replace(validJob, "hello", strings.Repeat("x", 65*1024), 1), 413, "body_too_large"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := newTestAPI(t)
			if got := errorCode(a.call("POST", "/v1/jobs", tc.body, tc.status)); got != tc.code {
				t.Errorf("code = %v, want %s", got, tc.code)
			}
			if a.repo.job != nil {
				t.Error("a rejected job was saved")
			}
		})
	}
}

func TestEditJob(t *testing.T) {
	a := newTestAPI(t)
	a.call("POST", "/v1/jobs", validJob, http.StatusCreated)
	path := "/v1/jobs/" + jobID

	out := a.call("PATCH", path, `{"version":1,"name":"new"}`, http.StatusOK)
	if out["name"] != "new" || out["timezone"] != "Asia/Kolkata" || out["version"] != 2.0 || len(a.repo.job.Target.Headers) != 2 {
		t.Errorf("other settings changed: %v", out)
	}

	out = a.call("PATCH", path, `{"version":2,"schedule":{"expr":"0 10 * * *"},"target":{"headers":{"C":"3"}}}`, http.StatusOK)
	if out["next_run_at"] != "2026-12-21T04:30:00Z" {
		t.Errorf("next_run_at = %v, want 10:00 IST", out["next_run_at"])
	}
	if h := a.repo.job.Target.Headers; len(h) != 1 || h["C"] != "3" {
		t.Errorf("headers were merged, not replaced: %v", h)
	}

	if got := errorCode(a.call("PATCH", path, `{"version":1,"name":"old"}`, http.StatusConflict)); got != "version_conflict" {
		t.Errorf("code = %v", got)
	}
	a.call("PATCH", path, `{"name":"no version"}`, http.StatusBadRequest)
	a.call("PATCH", path, `{"version":3,"timezone":"Mars/X"}`, http.StatusBadRequest)
	if a.repo.job.Name != "new" || a.repo.job.Version != 3 {
		t.Errorf("a rejected edit was saved: %+v", a.repo.job)
	}
}

func TestPauseResumeAndRunNow(t *testing.T) {
	a := newTestAPI(t)
	a.call("POST", "/v1/jobs", validJob, http.StatusCreated)
	path := "/v1/jobs/" + jobID

	a.call("POST", path+"/run-now", "", http.StatusCreated)

	if out := a.call("POST", path+"/pause", "", http.StatusOK); out["status"] != "paused" || out["next_run_at"] != nil {
		t.Errorf("after pause: %v", out)
	}
	if got := errorCode(a.call("POST", path+"/run-now", "", http.StatusConflict)); got != "job_not_active" {
		t.Errorf("code = %v", got)
	}
	// editing a paused job must not start it again
	if out := a.call("PATCH", path, `{"version":2,"schedule":{"expr":"0 10 * * *"}}`, http.StatusOK); out["next_run_at"] != nil {
		t.Errorf("paused job got a next run: %v", out)
	}

	a.clock.Advance(48 * time.Hour)
	if out := a.call("POST", path+"/resume", "", http.StatusOK); out["status"] != "active" || out["next_run_at"] != "2026-12-23T04:30:00Z" {
		t.Errorf("after resume: %v", out)
	}
}

func TestFinishedOneTimeJob(t *testing.T) {
	a := newTestAPI(t)
	a.call("POST", "/v1/jobs", strings.NewReplacer("cron", "once", "0 9 * * *", "2026-12-22T00:00:00Z").Replace(validJob), http.StatusCreated)
	a.repo.job.Status, a.repo.job.NextRunAt = domain.JobCompleted, time.Time{}
	a.clock.Advance(48 * time.Hour)
	path := "/v1/jobs/" + jobID

	a.call("PATCH", path, `{"version":1,"name":"renamed"}`, http.StatusOK)
	a.call("POST", path+"/pause", "", http.StatusConflict)
	a.call("POST", path+"/resume", "", http.StatusBadRequest)
}

func TestDeleteAndNotFound(t *testing.T) {
	a := newTestAPI(t)
	a.call("POST", "/v1/jobs", validJob, http.StatusCreated)
	path := "/v1/jobs/" + jobID

	a.call("DELETE", path, "", http.StatusNoContent)
	a.call("GET", path, "", http.StatusNotFound)
	a.call("DELETE", path, "", http.StatusNotFound)
	a.call("GET", "/v1/jobs/not-a-uuid", "", http.StatusNotFound)
	a.call("GET", "/v1/nothing", "", http.StatusNotFound)
	a.call("GET", "/nothing", "", http.StatusNotFound)
}

func TestListJobs(t *testing.T) {
	a := newTestAPI(t)
	if jobs, ok := a.call("GET", "/v1/jobs", "", http.StatusOK)["jobs"].([]any); !ok || len(jobs) != 0 {
		t.Errorf("empty list should be [], got %v", jobs)
	}
	for _, query := range []string{"limit=0", "limit=101", "limit=x", "after=x"} {
		a.call("GET", "/v1/jobs?"+query, "", http.StatusBadRequest)
	}
}

func TestAuthentication(t *testing.T) {
	a := newTestAPI(t)
	for header, want := range map[string]int{
		"":                  401,
		"Bearer ":           401,
		"Bearer wrong":      401,
		testKey:             401,
		"Bearer " + testKey: 200,
	} {
		req := httptest.NewRequest("GET", "/v1/jobs", nil)
		req.Header.Set("Authorization", header)
		rec := httptest.NewRecorder()
		a.handler.ServeHTTP(rec, req)
		if rec.Code != want {
			t.Errorf("Authorization %q = %d, want %d", header, rec.Code, want)
		}
	}

	rec := httptest.NewRecorder()
	a.handler.ServeHTTP(rec, httptest.NewRequest("GET", "/healthz", nil))
	if rec.Code != 200 || rec.Body.String() != "ok" {
		t.Errorf("healthz = %d %q", rec.Code, rec.Body)
	}
}

func TestUnexpectedErrorsDoNotLeak(t *testing.T) {
	a := newTestAPI(t)
	a.repo.err = errors.New("password=secret host=db")
	out := a.call("GET", "/v1/jobs/"+jobID, "", http.StatusInternalServerError)
	if errorCode(out) != "internal" || strings.Contains(out["error"].(map[string]any)["message"].(string), "secret") {
		t.Errorf("leaked details: %v", out)
	}
}

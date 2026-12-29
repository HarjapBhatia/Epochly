package history

import (
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"epochly/internal/domain"
	"epochly/internal/executor"
)

func testTask() domain.Task {
	start := time.Date(2026, 12, 30, 3, 30, 1, 0, time.UTC)
	return domain.Task{
		Run:       domain.Run{ID: "run-1", JobID: "job-1", ScheduledFor: start.Add(-time.Second)},
		Attempt:   2,
		StartedAt: start,
		CallSettings: domain.CallSettings{UserID: "user-1", Target: domain.HTTPTarget{
			Method:  "POST",
			URL:     "https://bob:hunter2@example.com/hook",
			Headers: map[string]string{"x-custom": "s3cret", "authorization": "Bearer s3cret"},
		}},
	}
}

func TestNewAttemptKeepsNoSecrets(t *testing.T) {
	a := newAttempt(testTask(), executor.Result{
		StatusCode: 200,
		Headers: http.Header{"Set-Cookie": {"id=s3cret"}, "X-Auth-Token": {"s3cret"}, "X-Api-Key": {"s3cret"},
			"Content-Type": {"text/plain"}},
		Body: []byte("ok\xff"),
	}, 1500*time.Millisecond)

	if want := []string{"Authorization", "X-Custom"}; !slices.Equal(a.Request.HeaderNames, want) {
		t.Errorf("header names = %v, want %v", a.Request.HeaderNames, want)
	}
	if strings.Contains(a.Request.URL, "hunter2") || !strings.Contains(a.Request.URL, "example.com/hook") {
		t.Errorf("url = %q", a.Request.URL)
	}
	for name, values := range a.Response.Headers {
		if strings.Contains(strings.Join(values, ""), "s3cret") {
			t.Errorf("header %s keeps its secret value", name)
		}
	}
	if got := a.Response.Headers["Content-Type"]; len(got) != 1 || got[0] != "text/plain" {
		t.Errorf("harmless header = %v", got)
	}
	if a.Response.BodyPreview != "ok\uFFFD" {
		t.Errorf("body = %q, want valid UTF-8", a.Response.BodyPreview)
	}
	if a.LagMS != 1000 || a.DurationMS != 1500 || !a.FinishedAt.Equal(a.StartedAt.Add(1500*time.Millisecond)) || a.Error != nil {
		t.Errorf("attempt = %+v", a)
	}
}

func TestNewAttemptWithoutAnswer(t *testing.T) {
	a := newAttempt(testTask(), executor.Result{Error: "no such host", ErrorKind: "dns"}, time.Second)
	if a.Response != nil || a.Error == nil || *a.Error.Kind != "dns" || a.Error.Message != "no such host" {
		t.Errorf("response %v, error %+v", a.Response, a.Error)
	}
	a = newAttempt(testTask(), executor.Result{StatusCode: 500, Error: "target answered HTTP 500"}, time.Second)
	if a.Response == nil || a.Error == nil || a.Error.Kind != nil {
		t.Errorf("response %v, error %+v; want an answer and an error without a kind", a.Response, a.Error)
	}
}

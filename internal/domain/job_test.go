package domain

import (
	"epochly/internal/clock"
	"errors"
	"strings"
	"testing"
	"time"
)

func validInput() JobInput {
	return JobInput{
		Name:     "hello",
		Schedule: ScheduleInput{Kind: "cron", Expr: "0 9 * * *", Timezone: "Asia/Kolkata"},
		Target:   HTTPTarget{Method: "POST", URL: "http://localhost:9000/ok", Timeout: 10 * time.Second},
		Retry:    RetryPolicy{MaxAttempts: 3, BaseDelay: time.Second, MaxDelay: time.Minute},
		Overlap:  OverlapSkip,
		Missed:   MissedFireOnce,
	}
}

func TestNewJob(t *testing.T) {
	c := clock.NewFakeClock(mustTime(t, "2026-12-21T03:00:00Z")) // 08:30 IST

	job, err := NewJob("user-1", validInput(), c)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if want := mustTime(t, "2026-12-21T03:30:00Z"); !job.NextRunAt.Equal(want) { // 09:00 IST
		t.Errorf("NextRunAt = %v, want %v", job.NextRunAt, want)
	}
	if job.UserID != "user-1" {
		t.Errorf("UserID = %q, want user-1", job.UserID)
	}
	if job.Status != JobActive {
		t.Errorf("Status = %s, want %s", job.Status, JobActive)
	}
	if job.Version != 1 {
		t.Errorf("Version = %d, want 1", job.Version)
	}
}

func TestNewJobErrors(t *testing.T) {
	c := clock.NewFakeClock(mustTime(t, "2026-12-21T03:00:00Z"))

	cases := []struct {
		name    string
		breakIt func(in *JobInput)
		want    error
	}{
		{"blank name", func(in *JobInput) { in.Name = "   " }, ErrInvalidName},
		{"name too long", func(in *JobInput) { in.Name = strings.Repeat("x", maxNameLen+1) }, ErrInvalidName},
		{"not http", func(in *JobInput) { in.Target.URL = "ftp://example.com" }, ErrInvalidURL},
		{"url without host", func(in *JobInput) { in.Target.URL = "http://" }, ErrInvalidURL},
		{"unknown method", func(in *JobInput) { in.Target.Method = "FETCH" }, ErrInvalidMethod},
		{"no timeout", func(in *JobInput) { in.Target.Timeout = 0 }, ErrInvalidTimeout},
		{"timeout too long", func(in *JobInput) { in.Target.Timeout = maxTimeout + 1 }, ErrInvalidTimeout},
		{"body too large", func(in *JobInput) { in.Target.Body = strings.Repeat("x", maxBodySize+1) }, ErrBodyTooLarge},
		{"zero attempts", func(in *JobInput) { in.Retry.MaxAttempts = 0 }, ErrInvalidRetryPolicy},
		{"max delay below base", func(in *JobInput) { in.Retry.MaxDelay = time.Millisecond }, ErrInvalidRetryPolicy},
		{"unknown overlap", func(in *JobInput) { in.Overlap = "maybe" }, ErrInvalidPolicy},
		{"unknown missed", func(in *JobInput) { in.Missed = "" }, ErrInvalidPolicy},
		{"bad schedule", func(in *JobInput) { in.Schedule.Expr = "hello" }, ErrInvalidCronExpr},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := validInput()
			tc.breakIt(&in)

			_, err := NewJob("user-1", in, c)
			if !errors.Is(err, tc.want) {
				t.Errorf("got error %v, want %v", err, tc.want)
			}
		})
	}
}

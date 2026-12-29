package postgres

import (
	"testing"
	"time"

	"epochly/internal/store/postgres/db"
)

func TestToDomainKeepsScheduleOfOldJobs(t *testing.T) {
	created := time.Date(2025, 1, 1, 10, 7, 30, 0, time.UTC) // long ago

	cases := []struct {
		name, kind, expr string
		after, want      time.Time
	}{
		{"one-time job in the past still loads", "once", "2025-01-02T00:00:00Z",
			created, time.Date(2025, 1, 2, 0, 0, 0, 0, time.UTC)},
		{"interval keeps its starting point", "interval", "15m",
			time.Date(2025, 6, 1, 12, 0, 0, 0, time.UTC), time.Date(2025, 6, 1, 12, 7, 0, 0, time.UTC)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			job, err := toDomain(db.Job{
				ScheduleKind:  tc.kind,
				ScheduleText:  tc.expr,
				TargetHeaders: []byte(`{}`),
				TimeoutMs:     1500,
				CreatedAt:     created,
			})
			if err != nil {
				t.Fatalf("toDomain: %v", err)
			}
			if got, ok := job.Schedule.Next(tc.after); !ok || !got.Equal(tc.want) {
				t.Errorf("Next = (%v, %v), want (%v, true)", got, ok, tc.want)
			}
			if job.Target.Timeout != 1500*time.Millisecond {
				t.Errorf("Timeout = %v, want 1.5s", job.Target.Timeout)
			}
			if !job.NextRunAt.IsZero() {
				t.Errorf("NextRunAt = %v, want none", job.NextRunAt)
			}
		})
	}
}

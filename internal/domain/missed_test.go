package domain

import (
	"testing"
	"time"

	"epochly/internal/clock"
)

func TestDueSlots(t *testing.T) {
	start := mustTime(t, "2026-12-22T10:00:00Z")

	cases := []struct {
		name       string
		kind, expr string
		policy     MissedRunPolicy
		down       time.Duration // how long after start the scheduler looks
		want       []string      // slots that run
		wantNext   string        // empty: the job is finished
	}{
		{"on time", "cron", "* * * * *", MissedSkip, time.Second, []string{"10:00"}, "10:01"},
		{"small delay is not downtime", "cron", "* * * * *", MissedSkip, 59 * time.Second, []string{"10:00"}, "10:01"},

		{"down 1 hour, fire once", "cron", "* * * * *", MissedFireOnce, time.Hour + 30*time.Second, []string{"11:00"}, "11:01"},
		{"down 1 hour, skip", "cron", "* * * * *", MissedSkip, time.Hour + 30*time.Second, []string{"11:00"}, "11:01"},
		{"down 1 hour, catch up", "cron", "* * * * *", MissedCatchUp, time.Hour + 30*time.Second,
			[]string{"10:51", "10:52", "10:53", "10:54", "10:55", "10:56", "10:57", "10:58", "10:59", "11:00"}, "11:01"},

		// every 15 minutes: at 11:10 even the newest slot (11:00) is long past
		{"all slots late, fire once", "interval", "15m", MissedFireOnce, 70 * time.Minute, []string{"11:00"}, "11:15"},
		{"all slots late, skip", "interval", "15m", MissedSkip, 70 * time.Minute, nil, "11:15"},
		{"all slots late, catch up", "interval", "15m", MissedCatchUp, 70 * time.Minute,
			[]string{"10:00", "10:15", "10:30", "10:45", "11:00"}, "11:15"},

		{"one-time on time", "once", "2026-12-22T10:00:00Z", MissedFireOnce, time.Second, []string{"10:00"}, ""},
		{"one-time late, fire once", "once", "2026-12-22T10:00:00Z", MissedFireOnce, time.Hour, []string{"10:00"}, ""},
		{"one-time late, skip", "once", "2026-12-22T10:00:00Z", MissedSkip, time.Hour, nil, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := clock.NewFakeClock(start)
			s, err := ParseSchedule(ScheduleInput{Kind: tc.kind, Expr: tc.expr}, start.Add(-15*time.Minute))
			if err != nil {
				t.Fatal(err)
			}

			c.Advance(tc.down)
			run, next, ok := DueSlots(s, tc.policy, start, c.Now())

			var got []string
			for _, slot := range run {
				got = append(got, slot.Format("15:04"))
			}
			if len(got) != len(tc.want) {
				t.Fatalf("runs = %v, want %v", got, tc.want)
			}
			for i := range got {
				if got[i] != tc.want[i] {
					t.Fatalf("runs = %v, want %v", got, tc.want)
				}
			}
			if ok != (tc.wantNext != "") || ok && next.Format("15:04") != tc.wantNext {
				t.Errorf("next = (%v, %v), want %q", next, ok, tc.wantNext)
			}
		})
	}
}

// countingSchedule fires every minute and counts how often it is asked
type countingSchedule struct{ calls *int }

func (s countingSchedule) Next(after time.Time) (time.Time, bool) {
	*s.calls++
	return after.Truncate(time.Minute).Add(time.Minute), true
}

func TestDueSlotsAfterVeryLongDowntime(t *testing.T) {
	first := mustTime(t, "2025-01-01T00:00:00Z")
	now := mustTime(t, "2026-12-22T10:00:30Z")
	calls := 0

	run, next, _ := DueSlots(countingSchedule{&calls}, MissedCatchUp, first, now)
	if len(run) != maxCatchUp || !next.After(now) {
		t.Errorf("%d runs, next %v; want %d runs and a future next", len(run), next, maxCatchUp)
	}
	if calls > 100 {
		t.Errorf("asked the schedule %d times for about a million missed slots", calls)
	}
}

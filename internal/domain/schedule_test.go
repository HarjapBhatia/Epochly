package domain

import (
	"testing"
	"time"
)

func mustTime(t *testing.T, s string) time.Time {
	t.Helper()
	got, err := time.Parse(time.RFC3339, s)
	if err != nil {
		t.Fatalf("bad time test : %v", err)
	}
	return got
}

func TestCronNext(t *testing.T) {
	cases := []struct {
		name, expr, zone, after, want string
	}{
		{"9am IST", "0 9 * * *", "Asia/Kolkata", "2026-12-21T03:30:00Z", "2026-12-22T03:30:00Z"},
		{"13th or friday", "0 9 13 * 5", "UTC", "2026-12-01T00:00:00Z", "2026-12-04T09:00:00Z"},
		// clock changes: we keep the library's behaviour, so a daily 1:30 job runs twice when clocks go back
		{"clocks forward, 2:30 becomes 3:30", "30 2 * * *", "America/New_York", "2026-03-07T12:00:00Z", "2026-03-08T07:30:00Z"},
		{"clocks back, first 1:30", "30 1 * * *", "America/New_York", "2026-10-31T12:00:00Z", "2026-11-01T05:30:00Z"},
		{"clocks back, second 1:30", "30 1 * * *", "America/New_York", "2026-11-01T05:30:00Z", "2026-11-01T06:30:00Z"},
		{"every 15 min", "*/15 * * * *", "UTC", "2026-12-21T10:59:00Z", "2026-12-21T11:00:00Z"},
		{"31st skips april", "0 0 31 * *", "UTC", "2026-04-01T00:00:00Z", "2026-05-31T00:00:00Z"},
		{"next leap year", "0 0 29 2 *", "UTC", "2026-03-01T00:00:00Z", "2028-02-29T00:00:00Z"},
		{"weekdays skip weekend", "0 9 * * 1-5", "Asia/Kolkata", "2026-12-25T03:30:00Z", "2026-12-28T03:30:00Z"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			after := mustTime(t, tc.after)
			s, err := ParseSchedule(ScheduleInput{Kind: "cron", Expr: tc.expr, Timezone: tc.zone}, after)
			if err != nil {
				t.Fatalf("Parse Schedule : %v", err)
			}
			got, ok := s.Next(after)
			if want := mustTime(t, tc.want); !ok || !got.Equal(want) {
				t.Errorf("got (%v : %v), wanted (%v, true)", got, ok, want)
			}
		})
	}
}

package domain

import (
	"errors"
	"testing"
	"time"
)

func TestParseOnce(t *testing.T) {
	now := time.Date(2026, 12, 22, 0, 0, 0, 0, time.UTC)

	s, err := ParseSchedule(ScheduleInput{Kind: "once", Expr: "2026-12-30T18:00:00+05:30"}, now)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	want := time.Date(2026, 12, 30, 12, 30, 0, 0, time.UTC)
	next, ok := s.Next(now)
	if !ok || !next.Equal(want) {
		t.Errorf("got (%v, %v) and wanted (%v, true)", next, ok, want)
	}

	cases := []struct {
		name string
		in   ScheduleInput
		want error
	}{
		{"past time", ScheduleInput{Kind: "once", Expr: "2026-12-01T00:00:00Z"}, ErrOneTimeInPast},
		{"empty expr", ScheduleInput{Kind: "once", Expr: "   "}, ErrEmptySchedule},
		{"no offset", ScheduleInput{Kind: "once", Expr: "2026-12-30 18:00"}, ErrInvalidOneTime},
		{"some unknown kind", ScheduleInput{Kind: "weekly", Expr: "x"}, ErrUnknownScheduleKind},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err = ParseSchedule(tc.in, now)
			if !errors.Is(err, tc.want) {
				t.Errorf("got error: %v, wanted error: %v", err, tc.want)
			}
		})
	}
}

func TestIntervalNext(t *testing.T) {
	day := func(h, m int) time.Time { return time.Date(2026, 12, 22, h, m, 0, 0, time.UTC) }
	s := IntervalSchedule{Every: 15 * time.Minute, Anchor: day(10, 7)}

	cases := []struct {
		name  string
		after time.Time
		want  time.Time
	}{
		{"before anchor", day(9, 0), day(10, 7)},
		{"exactly anchor", day(10, 7), day(10, 22)},
		{"between runs", day(10, 30), day(10, 37)},
		{"exactly on a run", day(10, 37), day(10, 52)},
		{"one second before a run", day(10, 36).Add(59 * time.Second), day(10, 37)},
		{"across midnight", day(23, 59), time.Date(2026, 12, 23, 0, 7, 0, 0, time.UTC)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := s.Next(tc.after)
			if !ok || !got.Equal(tc.want) {
				t.Errorf("Next(%v) = (%v, %v), want (%v, true)", tc.after, got, ok, tc.want)
			}
		})
	}
}

func TestParseCronErrors(t *testing.T) {
	now := time.Date(2026, 12, 22, 0, 0, 0, 0, time.UTC)

	cases := []struct {
		name string
		expr string
		zone string
		want error
	}{
		{"local zone", "0 9 * * *", "Local", ErrUnknownTimezone},
		{"made-up zone", "0 9 * * *", "Mars/X", ErrUnknownTimezone},
		{"never fires", "0 0 30 2 *", "UTC", ErrScheduleNeverFires},
		{"just a hello", "hello", "UTC", ErrInvalidCronExpr},
		{"every 5 min in text", "@every 5m", "UTC", ErrInvalidCronExpr},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseSchedule(ScheduleInput{Kind: "cron", Expr: tc.expr, Timezone: tc.zone}, now)
			if !errors.Is(err, tc.want) {
				t.Errorf("got error %v, want %v", err, tc.want)
			}
		})
	}
}

func TestParseInterval(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 7, 30, 0, time.UTC)

	s, err := ParseSchedule(ScheduleInput{Kind: "interval", Expr: "15m"}, now)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := time.Date(2026, 12, 22, 10, 22, 0, 0, time.UTC)
	if got, ok := s.Next(now); !ok || !got.Equal(want) {
		t.Errorf("got (%v, %v), want (%v, true)", got, ok, want)
	}

	if _, err := ParseSchedule(ScheduleInput{Kind: "interval", Expr: "soon"}, now); !errors.Is(err, ErrInvalidInterval) {
		t.Errorf("got error %v, want %v", err, ErrInvalidInterval)
	}
	if _, err := ParseSchedule(ScheduleInput{Kind: "interval", Expr: "30s"}, now); !errors.Is(err, ErrIntervalTooShort) {
		t.Errorf("got error %v, want %v", err, ErrIntervalTooShort)
	}
}

func TestOneTimeNeverFiresAgain(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if _, ok := (OneTimeSchedule{At: at}).Next(at); ok {
		t.Error("one-time schedule fired twice")
	}
}

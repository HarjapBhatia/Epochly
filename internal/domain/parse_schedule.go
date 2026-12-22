package domain

import (
	"strings"
	"time"
)

type ScheduleInput struct {
	Kind     string // cron | interval | onetime
	Expr     string // 0 0 * * *  for cron / interval
	Timezone string // UTC (used by cron only)
}

// validating the raw input and building the right schedule
func ParseSchedule(in ScheduleInput, t time.Time) (Schedule, error) {
	text := strings.TrimSpace(in.Expr)
	if text == "" {
		return nil, invalid("schedule.expr", ErrEmptySchedule)
	}

	if in.Kind == "once" {
		return parseOnce(text, t)
	}
	if in.Kind == "interval" {
		return parseInterval(text, t)
	}
	// if in.Kind == "cron" {
	// 	return parseCron()
	// }

	return nil, invalid("schedule.kind", ErrUnknownScheduleKind)
}

// time.RFC3339 is a built-in layout meaning "date, T, time, then an offset"
// for example 2026-12-30T18:00:00+05:30 or ...Z for UTC.
func parseOnce(text string, t time.Time) (Schedule, error) {
	at, err := time.Parse(time.RFC3339, text)
	if err != nil {
		return nil, invalid("schedule.expr", ErrInvalidOneTime)
	}

	at = at.UTC()
	if !at.After(t) {
		return nil, invalid("schedule.expr", ErrOneTimeInPast)
	}
	return OneTimeSchedule{At: at}, nil
}

func parseInterval(text string, t time.Time) (Schedule, error) {
	every, err := time.ParseDuration(text)
	if err != nil {
		return nil, invalid("schedule.expr", ErrInvalidInterval)
	}

	if every < time.Minute {
		return nil, invalid("schedule.expr", ErrIntervalTooShort)
	}

	anchor := t.UTC().Truncate(time.Minute)
	return IntervalSchedule{Every: every, Anchor: anchor}, nil
}

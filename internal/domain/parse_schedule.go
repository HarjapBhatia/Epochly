package domain

import (
	"strings"
	"time"

	"github.com/netresearch/go-cron"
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
	if in.Kind == "cron" {
		return parseCron(text, in.Timezone, t)
	}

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

// standard cron: when both day fields are set, either one may match
var cronParser = cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor | cron.DowOrDom | cron.StepWildcard)

func parseCron(text, zone string, t time.Time) (Schedule, error) {
	if zone == "" {
		zone = "UTC"
	}
	loc, err := time.LoadLocation(zone)
	if err != nil || zone == "Local" {
		return nil, invalid("timezone", ErrUnknownTimezone)
	}

	// The zone must come only from the Timezone field, not from inside the expression.
	// "@every 5m" is what the interval type is for.
	if strings.HasPrefix(text, "TZ=") || strings.HasPrefix(text, "CRON_TZ=") || strings.HasPrefix(text, "@every") {
		return nil, invalid("schedule.expr", ErrInvalidCronExpr)
	}

	spec, err := cronParser.Parse(text)

	if err != nil {
		return nil, invalid("schedule.expr", ErrInvalidCronExpr)
	}

	s := CronSchedule{Expr: text, Loc: loc, Spec: spec}
	if _, ok := s.Next(t); !ok {
		return nil, invalid("schedule.expr", ErrScheduleNeverFires)
	}

	return s, nil
}

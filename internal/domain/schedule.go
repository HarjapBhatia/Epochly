package domain

import "time"

type Schedule interface {
	Next(after time.Time) (next time.Time, ok bool)
}

// cron schedules match calendar/clock times
type CronSchedule struct {
	Expr string
	Loc  *time.Location
}

func (s CronSchedule) Next(after time.Time) (time.Time, bool) {
	panic("TODO")
}

// interval schedule repeat after given Every
type IntervalSchedule struct {
	Every  time.Duration
	Anchor time.Time
}

func (s IntervalSchedule) Next(after time.Time) (time.Time, bool) {
	if after.Before(s.Anchor) {
		return s.Anchor, true
	}

	n := after.Sub(s.Anchor) / s.Every
	return s.Anchor.Add((n + 1) * s.Every), true
}

// one time schedule fires itself at one specific timestamp
type OneTimeSchedule struct {
	At time.Time
}

func (s OneTimeSchedule) Next(after time.Time) (time.Time, bool) {
	if s.At.After(after) {
		return s.At, true
	}
	return time.Time{}, false
}

var (
	_ Schedule = CronSchedule{}
	_ Schedule = IntervalSchedule{}
	_ Schedule = OneTimeSchedule{}
)

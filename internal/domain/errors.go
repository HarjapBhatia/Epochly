package domain

import (
	"errors"
	"fmt"
)

type ValidationError struct {
	Field string
	Err   error
}

func (e *ValidationError) Error() string {
	return fmt.Sprintf("%s: %v", e.Field, e.Err)
}

func (e *ValidationError) Unwrap() error {
	return e.Err
}

// it is a shorthand for building ValidationError
func invalid(field string, err error) error {
	return &ValidationError{Field: field, Err: err}
}

// schedule validation (ParseSchedule)
var (
	ErrEmptySchedule       = errors.New("schedule is empty")
	ErrUnknownScheduleKind = errors.New("unknown schedule kind")
	ErrInvalidCronExpr     = errors.New("invalid cron expression")
	ErrUnknownTimezone     = errors.New("unknown time zone")
	ErrInvalidInterval     = errors.New("invalid interval")
	ErrIntervalTooShort    = errors.New("interval is shorter than 1 minute")
	ErrInvalidOneTime      = errors.New("invalid date-time, use RFC 3339 with an offset")
	ErrOneTimeInPast       = errors.New("one-time schedule is in the past")
	ErrScheduleNeverFires  = errors.New("schedule never fires")
)

// job validation (NewJob)
var (
	ErrInvalidName        = errors.New("invalid job name")
	ErrInvalidURL         = errors.New("invalid target url")
	ErrInternalAddress    = errors.New("must be an address on the public internet")
	ErrInvalidMethod      = errors.New("invalid http method")
	ErrInvalidTimeout     = errors.New("invalid timeout")
	ErrBodyTooLarge       = errors.New("request body too large")
	ErrInvalidRetryPolicy = errors.New("invalid retry policy")
	ErrInvalidPolicy      = errors.New("invalid overlap or missed-run policy")
	ErrInvalidText        = errors.New("text contains a NUL character")
)

// run state machine (Run.Transition)
var ErrIllegalTransition = errors.New("illegal run status transition")

// lookup and concurrency (repositories and APIs)
var (
	ErrNotFound        = errors.New("not found")
	ErrVersionConflict = errors.New("version conflict")
	ErrJobNotActive    = errors.New("job is not active")
)

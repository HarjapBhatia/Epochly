package domain

import (
	"errors"
	"fmt"
	"testing"
)

// testing.T is table driven testing, similarly testing.B, F and M are for benchmarking, fuzz and main testing

func TestValidationError(t *testing.T) {
	cases := []struct {
		name     string
		field    string
		sentinel error
		wantMsg  string
	}{
		{"timezone", "timezone", ErrUnknownTimezone, "timezone: unknown time zone"},
		{"cron", "schedule.expr", ErrInvalidCronExpr, "schedule.expr: invalid cron expression"},
		{"empty", "schedule.expr", ErrEmptySchedule, "schedule.expr: schedule is empty"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := invalid(tc.field, tc.sentinel)

			// 1. errors.Is sees through the wrapper
			if !errors.Is(err, tc.sentinel) {
				t.Errorf("errors.Is(err, %v) = false, want true", tc.sentinel)
			}

			// 2. errors.As recovers the type and field
			var ve *ValidationError
			if !errors.As(err, &ve) {
				t.Fatalf("errors.As did not find *ValidationError")
			}
			if ve.Field != tc.field {
				t.Errorf("Field = %q, want %q", ve.Field, tc.field)
			}

			// 3. message format
			if got := err.Error(); got != tc.wantMsg {
				t.Errorf("Error() = %q, want %q", got, tc.wantMsg)
			}

			// 4. still works after another layer of wrapping
			wrapped := fmt.Errorf("create job: %w", err)
			if !errors.Is(wrapped, tc.sentinel) {
				t.Errorf("errors.Is through fmt.Errorf failed")
			}
			if !errors.As(wrapped, &ve) {
				t.Errorf("errors.As through fmt.Errorf failed")
			}
		})
	}
}

func TestIllegalTransitionWrapping(t *testing.T) {
	err := fmt.Errorf("%w: %s -> %s", ErrIllegalTransition, "SUCCEEDED", "RUNNING")

	if !errors.Is(err, ErrIllegalTransition) {
		t.Fatal("expected errors.Is to find ErrIllegalTransition")
	}
	// it must NOT look like a validation error
	var ve *ValidationError
	if errors.As(err, &ve) {
		t.Error("ErrIllegalTransition should not be a ValidationError")
	}
}

func TestSentinelsAreDistinct(t *testing.T) {
	if errors.Is(ErrInvalidCronExpr, ErrUnknownTimezone) {
		t.Error("different sentinels must not match each other")
	}
}

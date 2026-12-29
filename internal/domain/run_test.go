package domain

import (
	"errors"
	"testing"
)

func TestRunTransition(t *testing.T) {
	cases := []struct {
		from    RunStatus
		to      RunStatus
		allowed bool
	}{
		// total combinations 64 (all allowed + some not allowed)
		// allowed ones (only 10 possible ones)
		{RunScheduled, RunSkipped, true},
		{RunScheduled, RunQueued, true},

		{RunRetrying, RunQueued, true},
		{RunRetrying, RunSkipped, true},

		{RunQueued, RunRunning, true},
		{RunQueued, RunSkipped, true},

		{RunRunning, RunFailed, true},
		{RunRunning, RunSucceeded, true},
		{RunRunning, RunRetrying, true},
		{RunRunning, RunDead, true},

		// not allowed ones
		{RunScheduled, RunRunning, false},
		{RunSucceeded, RunRunning, false},
		{RunFailed, RunRetrying, false},
		{RunDead, RunQueued, false},
		{RunRetrying, RunRunning, false},
	}

	for _, tc := range cases {
		t.Run(string(tc.from)+" to "+string(tc.to), func(t *testing.T) {
			r := Run{Status: tc.from}
			err := r.Transition(tc.to)
			if tc.allowed {
				if err != nil {
					t.Errorf("unexpected error: %v", err)
				}
				if r.Status != tc.to {
					t.Errorf("status = %s, want %s", r.Status, tc.to)
				}
				return
			}

			if !errors.Is(err, ErrIllegalTransition) {
				t.Errorf("got error %v, want ErrIllegalTransition", err)
			}
			if r.Status != tc.from {
				t.Errorf("status changed to %s after a rejected move", r.Status)
			}
		})
	}
}

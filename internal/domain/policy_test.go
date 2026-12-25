package domain

import (
	"testing"
	"time"
)

func TestRetryNextDelay(t *testing.T) {
	p := RetryPolicy{MaxAttempts: 6, BaseDelay: time.Second, MaxDelay: 10 * time.Second}

	// fake random source: always picks the largest value, so delay == ceiling
	highest := func(n int64) int64 { return n - 1 }

	cases := []struct {
		name    string
		attempt int
		want    time.Duration
		wantOK  bool
	}{
		{"first failure", 1, 1 * time.Second, true},
		{"doubles", 2, 2 * time.Second, true},
		{"doubles again", 3, 4 * time.Second, true},
		{"just under the cap", 4, 8 * time.Second, true},
		{"capped at max delay", 5, 10 * time.Second, true},
		{"last attempt gives up", 6, 0, false},
		{"past the last attempt", 7, 0, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := p.NextDelay(tc.attempt, highest)
			if got != tc.want || ok != tc.wantOK {
				t.Errorf("NextDelay(%d) = (%v, %v), want (%v, %v)", tc.attempt, got, ok, tc.want, tc.wantOK)
			}
		})
	}
}

func TestRetryNextDelayUsesRandom(t *testing.T) {
	p := RetryPolicy{MaxAttempts: 6, BaseDelay: time.Second, MaxDelay: 10 * time.Second}

	// fake random source: always picks the smallest value
	lowest := func(n int64) int64 { return 0 }

	got, ok := p.NextDelay(3, lowest)
	if got != 0 || !ok {
		t.Errorf("NextDelay(3) = (%v, %v), want (0s, true)", got, ok)
	}
}

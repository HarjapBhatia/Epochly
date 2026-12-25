package domain

import "time"

// what to do when the previous run of job is still going
type OverlapPolicy string

const (
	OverlapAllow OverlapPolicy = "allow"
	OverlapSkip  OverlapPolicy = "skip"
	OverlapQueue OverlapPolicy = "queue"
)

// what to do with slots missed while epochly was down
type MissedRunPolicy string

const (
	MissedFireOnce MissedRunPolicy = "fire_once"
	MissedSkip     MissedRunPolicy = "skip"
	MissedCatchUp  MissedRunPolicy = "catch_up"
)

// the retry policy
type RetryPolicy struct {
	MaxAttempts int
	BaseDelay   time.Duration
	MaxDelay    time.Duration
}

// NextDelay says how long to wait after the given attempt failed (1, 2, 3...).
// ok is false when there are no attempts left.
// randN(n) must return a number from 0 up to, but not including, n.
func (p RetryPolicy) NextDelay(attempt int, randN func(n int64) int64) (delay time.Duration, ok bool) {
	if attempt >= p.MaxAttempts {
		return 0, false
	}

	ceiling := p.BaseDelay
	// Doubling gives a struggling server more time to recover after each failure. This is called exponential backoff.
	for i := 1; i < attempt && ceiling < p.MaxDelay; i++ {
		ceiling *= 2
	}
	ceiling = min(ceiling, p.MaxDelay)

	return time.Duration(randN(int64(ceiling) + 1)), true
}

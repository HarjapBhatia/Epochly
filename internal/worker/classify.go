package worker

import (
	"time"

	"epochly/internal/domain"
	"epochly/internal/executor"
)

// nextStatus decides what happens to a run after an attempt. delay is only set for RETRYING.
func nextStatus(result executor.Result, policy domain.RetryPolicy, attempt int, randN func(int64) int64) (status domain.RunStatus, delay time.Duration) {
	switch result.Outcome {
	case executor.Success:
		return domain.RunSucceeded, 0
	case executor.Permanent:
		return domain.RunFailed, 0
	}
	delay, ok := policy.NextDelay(attempt, randN)
	if !ok {
		return domain.RunDead, 0
	}
	return domain.RunRetrying, max(delay, result.RetryAfter)
}

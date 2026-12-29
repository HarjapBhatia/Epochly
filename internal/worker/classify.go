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

// skipOverlapping decides what happens to a run when another run of its job is still going:
// true drops it, false makes it wait and try again.
//
// "skip" only drops runs that have not started yet. A run that already had an attempt waits instead,
// so a retry keeps its remaining attempts, and a run taken over from a crashed worker is not dropped
// because of that worker's own lease. This is a product choice, not a technical need: to drop retries
// too, remove the attempt check, but then handle crashed workers' leases separately.
func skipOverlapping(policy domain.OverlapPolicy, attempt int) bool {
	return policy == domain.OverlapSkip && attempt == 1
}

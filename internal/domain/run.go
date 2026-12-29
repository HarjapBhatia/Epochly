package domain

import (
	"fmt"
	"slices"
	"time"
)

type RunStatus string

const (
	RunScheduled RunStatus = "SCHEDULED"
	RunQueued    RunStatus = "QUEUED"
	RunSkipped   RunStatus = "SKIPPED"
	RunRunning   RunStatus = "RUNNING"
	RunSucceeded RunStatus = "SUCCEEDED"
	RunRetrying  RunStatus = "RETRYING"
	RunFailed    RunStatus = "FAILED" // can't succeed, not retried
	RunDead      RunStatus = "DEAD"   // every allowed attempt failed
)

// the only place that says which status changes are legal
var allowedTransitions = map[RunStatus][]RunStatus{
	RunScheduled: {RunQueued, RunSkipped},
	RunQueued:    {RunRunning, RunSkipped},
	RunRunning:   {RunSucceeded, RunRetrying, RunFailed, RunDead},
	RunRetrying:  {RunQueued, RunSkipped},
}

type Run struct {
	ID           string
	JobID        string
	ScheduledFor time.Time
	Status       RunStatus
}

// Task is one started attempt of a run, with everything a worker needs.
type Task struct {
	Run       Run
	UserID    string
	Attempt   int // 1, 2, 3...
	StartedAt time.Time
	Target    HTTPTarget
	Retry     RetryPolicy
	Overlap   OverlapPolicy
}

func (r *Run) Transition(to RunStatus) error {
	if !slices.Contains(allowedTransitions[r.Status], to) {
		return fmt.Errorf("%w: %s -> %s", ErrIllegalTransition, r.Status, to)
	}
	r.Status = to
	return nil
}

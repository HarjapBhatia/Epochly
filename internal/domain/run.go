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
	RunFailed    RunStatus = "FAILED"
)

// the only place that says which status changes are legal
var allowedTransitions = map[RunStatus][]RunStatus{
	RunScheduled: {RunQueued, RunSkipped},
	RunQueued:    {RunRunning, RunSkipped},
	RunRunning:   {RunSucceeded, RunRetrying, RunFailed},
	RunRetrying:  {RunQueued},
}

type Run struct {
	ID           string
	JobID        string
	ScheduledFor time.Time
	Status       RunStatus
}

// Task is a run together with what to call.
type Task struct {
	Run    Run
	Target HTTPTarget
}

func (r *Run) Transition(to RunStatus) error {
	if !slices.Contains(allowedTransitions[r.Status], to) {
		return fmt.Errorf("%w: %s -> %s", ErrIllegalTransition, r.Status, to)
	}
	r.Status = to
	return nil
}

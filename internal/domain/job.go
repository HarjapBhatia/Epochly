package domain

import (
	"epochly/internal/clock"
	"net/url"
	"strings"
	"time"
)

type JobStatus string

const (
	JobActive    JobStatus = "active"
	JobPaused    JobStatus = "paused"
	JobCompleted JobStatus = "completed"
	JobInvalid   JobStatus = "invalid"
	JobDeleted   JobStatus = "deleted"
)

const (
	maxNameLen  = 100
	maxBodySize = 64 * 1024
	minTimeout  = time.Second
	maxTimeout  = 60 * time.Second
	maxAttempts = 10
)

type HTTPTarget struct {
	Method  string
	URL     string
	Headers map[string]string
	Body    string
	Timeout time.Duration
}

// what the user sends us, not trusted yet
type JobInput struct {
	Name     string
	Schedule ScheduleInput
	Target   HTTPTarget
	Retry    RetryPolicy
	Overlap  OverlapPolicy
	Missed   MissedRunPolicy
}

// a valid job, build it only through NewJob
type Job struct {
	ID            string // set when the job is saved
	UserID        string
	Name          string
	ScheduleInput ScheduleInput // the original text, for storing and showing
	Schedule      Schedule
	Target        HTTPTarget
	Retry         RetryPolicy
	Overlap       OverlapPolicy
	Missed        MissedRunPolicy
	Status        JobStatus
	NextRunAt     time.Time
	Version       int
	CreatedAt     time.Time
}

func NewJob(userID string, in JobInput, c clock.Clock) (*Job, error) {
	name := strings.TrimSpace(in.Name)
	if name == "" || len(name) > maxNameLen {
		return nil, invalid("name", ErrInvalidName)
	}
	if err := validateTarget(in.Target); err != nil {
		return nil, err
	}
	if err := validatePolicies(in); err != nil {
		return nil, err
	}

	now := c.Now()
	schedule, err := ParseSchedule(in.Schedule, now)
	if err != nil {
		return nil, err
	}
	next, ok := schedule.Next(now)
	if !ok {
		return nil, invalid("schedule.expr", ErrScheduleNeverFires)
	}

	return &Job{
		UserID:        userID,
		Name:          name,
		ScheduleInput: in.Schedule,
		Schedule:      schedule,
		Target:        in.Target,
		Retry:         in.Retry,
		Overlap:       in.Overlap,
		Missed:        in.Missed,
		Status:        JobActive,
		NextRunAt:     next,
		Version:       1,
		CreatedAt:     now,
	}, nil
}

func validateTarget(t HTTPTarget) error {
	u, err := url.Parse(t.URL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
		return invalid("target.url", ErrInvalidURL)
	}

	switch t.Method {
	case "GET", "POST", "PUT", "PATCH", "DELETE":
	default:
		return invalid("target.method", ErrInvalidMethod)
	}

	if t.Timeout < minTimeout || t.Timeout > maxTimeout {
		return invalid("target.timeout_ms", ErrInvalidTimeout)
	}
	if len(t.Body) > maxBodySize {
		return invalid("target.body", ErrBodyTooLarge)
	}
	return nil
}

func validatePolicies(in JobInput) error {
	r := in.Retry
	if r.MaxAttempts < 1 || r.MaxAttempts > maxAttempts || r.BaseDelay <= 0 || r.MaxDelay < r.BaseDelay {
		return invalid("retry", ErrInvalidRetryPolicy)
	}

	switch in.Overlap {
	case OverlapAllow, OverlapSkip, OverlapQueue:
	default:
		return invalid("overlap_policy", ErrInvalidPolicy)
	}

	switch in.Missed {
	case MissedFireOnce, MissedSkip, MissedCatchUp:
	default:
		return invalid("missed_policy", ErrInvalidPolicy)
	}
	return nil
}

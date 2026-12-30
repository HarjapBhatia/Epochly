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

	maxRetryDelay = 24 * time.Hour // also keeps NextDelay's doubling far from overflowing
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
	SigningSecret string // made by the database; shown to the user only when it is new
}

func NewJob(userID string, in JobInput, c clock.Clock) (*Job, error) {
	in.Name = strings.TrimSpace(in.Name)
	if err := validateSettings(in); err != nil {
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
		Name:          in.Name,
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

// Edit validates new settings and applies them. It never changes the job's status.
func (j *Job) Edit(in JobInput, c clock.Clock) error {
	in.Name = strings.TrimSpace(in.Name)
	if err := validateSettings(in); err != nil {
		return err
	}

	// an unchanged schedule is left alone, so a finished one-time job can still be renamed
	if in.Schedule != j.ScheduleInput {
		now := c.Now()
		if _, err := ParseSchedule(in.Schedule, now); err != nil {
			return err
		}
		// same starting point as when the job is loaded again from the database
		schedule, err := ParseSchedule(in.Schedule, j.CreatedAt)
		if err != nil {
			return err
		}
		next, ok := schedule.Next(now)
		if !ok {
			return invalid("schedule.expr", ErrScheduleNeverFires)
		}
		j.ScheduleInput, j.Schedule = in.Schedule, schedule
		if j.Status == JobActive {
			j.NextRunAt = next
		}
	}

	j.Name, j.Target = in.Name, in.Target
	j.Retry, j.Overlap, j.Missed = in.Retry, in.Overlap, in.Missed
	return nil
}

func validateSettings(in JobInput) error {
	if in.Name == "" || len(in.Name) > maxNameLen {
		return invalid("name", ErrInvalidName)
	}
	if err := validateTarget(in.Target); err != nil {
		return err
	}
	return validatePolicies(in)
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
	if r.MaxAttempts < 1 || r.MaxAttempts > maxAttempts || r.BaseDelay <= 0 || r.MaxDelay < r.BaseDelay || r.MaxDelay > maxRetryDelay {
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

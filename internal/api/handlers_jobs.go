package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"time"
	"uuid"

	"epochly/internal/domain"
)

const (
	maxRequestBody  = 64 * 1024
	defaultPageSize = 50
	maxPageSize     = 100
)

var errBadRequest = errors.New("bad request")

type scheduleJSON struct {
	Kind string `json:"kind"`
	Expr string `json:"expr"`
}

type targetJSON struct {
	Method    string            `json:"method"`
	URL       string            `json:"url"`
	Headers   map[string]string `json:"headers"`
	Body      string            `json:"body"`
	TimeoutMS int64             `json:"timeout_ms"`
}

type retryJSON struct {
	MaxAttempts int   `json:"max_attempts"`
	BaseMS      int64 `json:"base_ms"`
	MaxMS       int64 `json:"max_ms"`
}

// the settings a user can choose
type jobSettings struct {
	Name     string       `json:"name"`
	Schedule scheduleJSON `json:"schedule"`
	Timezone string       `json:"timezone"`
	Target   targetJSON   `json:"target"`
	Retry    retryJSON    `json:"retry"`
	Overlap  string       `json:"overlap_policy"`
	Missed   string       `json:"missed_policy"`
}

type jobResponse struct {
	ID     string `json:"id"`
	Status string `json:"status"`
	jobSettings
	NextRunAt *time.Time `json:"next_run_at"` // null when nothing is planned
	Version   int        `json:"version"`
	CreatedAt time.Time  `json:"created_at"`

	SigningSecret string `json:"signing_secret,omitempty"` // only when it is new, see replyWithSecret
}

func (s *server) createJob(w http.ResponseWriter, r *http.Request) {
	// decoding fills in only what the user sent, so these are the defaults
	req := jobSettings{
		Timezone: "UTC",
		Retry:    retryJSON{MaxAttempts: 3, BaseMS: 10_000, MaxMS: 300_000},
		Overlap:  string(domain.OverlapSkip),
		Missed:   string(domain.MissedFireOnce),
	}
	if err := decode(w, r, &req); err != nil {
		fail(w, r, err)
		return
	}

	job, err := domain.NewJob(userID(r), req.toInput(), s.clock)
	if err == nil {
		err = s.checkURL(job.Target.URL)
	}
	if err != nil {
		fail(w, r, err)
		return
	}
	saved, err := s.jobs.Create(r.Context(), job)
	s.replyWithSecret(w, r, http.StatusCreated, saved, err)
}

func (s *server) listJobs(w http.ResponseWriter, r *http.Request) {
	after := r.URL.Query().Get("after")
	if after != "" {
		id, err := uuid.Parse(after)
		if err != nil {
			fail(w, r, fmt.Errorf("%w: after must be a job id", errBadRequest))
			return
		}
		after = id.String()
	}

	limit, err := pageSize(r)
	if err != nil {
		fail(w, r, err)
		return
	}

	jobs, err := s.jobs.List(r.Context(), userID(r), after, limit)
	if err != nil {
		fail(w, r, err)
		return
	}
	out := make([]jobResponse, 0, len(jobs)) // not nil, so an empty list is [] and not null
	for _, j := range jobs {
		out = append(out, toResponse(j))
	}
	writeJSON(w, http.StatusOK, map[string]any{"jobs": out})
}

func (s *server) getJob(w http.ResponseWriter, r *http.Request) {
	job, err := s.load(r)
	s.reply(w, r, http.StatusOK, job, err)
}

func (s *server) editJob(w http.ResponseWriter, r *http.Request) {
	job, err := s.load(r)
	if err != nil {
		fail(w, r, err)
		return
	}

	// start from the current settings, so fields the user leaves out stay the same
	req := struct {
		Version int `json:"version"`
		jobSettings
	}{jobSettings: toSettings(job)}
	req.Target.Headers = nil // decoding into the old map would merge headers instead of replacing them
	if err := decode(w, r, &req); err != nil {
		fail(w, r, err)
		return
	}
	if req.Target.Headers == nil {
		req.Target.Headers = job.Target.Headers
	}

	if req.Version < 1 {
		fail(w, r, fmt.Errorf("%w: version is required, send the one you last read", errBadRequest))
		return
	}
	if req.Version != job.Version {
		fail(w, r, domain.ErrVersionConflict)
		return
	}
	if err = job.Edit(req.toInput(), s.clock); err == nil {
		err = s.checkURL(job.Target.URL)
	}
	if err != nil {
		fail(w, r, err)
		return
	}
	saved, err := s.jobs.Update(r.Context(), job)
	s.reply(w, r, http.StatusOK, saved, err)
}

func (s *server) deleteJob(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err == nil {
		_, err = s.jobs.SetStatus(r.Context(), userID(r), id, domain.JobDeleted, time.Time{})
	}
	if err != nil {
		fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *server) pauseJob(w http.ResponseWriter, r *http.Request) {
	job, err := s.load(r)
	if err != nil {
		fail(w, r, err)
		return
	}
	switch job.Status {
	case domain.JobPaused: // already paused: nothing to do
	case domain.JobActive:
		job, err = s.jobs.SetStatus(r.Context(), job.UserID, job.ID, domain.JobPaused, time.Time{})
	default:
		err = domain.ErrJobNotActive
	}
	s.reply(w, r, http.StatusOK, job, err)
}

func (s *server) resumeJob(w http.ResponseWriter, r *http.Request) {
	job, err := s.load(r)
	if err != nil {
		fail(w, r, err)
		return
	}
	if job.Status != domain.JobActive { // resuming an active job must not skip its next run
		next, ok := job.Schedule.Next(s.clock.Now())
		if !ok {
			fail(w, r, &domain.ValidationError{Field: "schedule.expr", Err: domain.ErrScheduleNeverFires})
			return
		}
		job, err = s.jobs.SetStatus(r.Context(), job.UserID, job.ID, domain.JobActive, next)
	}
	s.reply(w, r, http.StatusOK, job, err)
}

// rotateSecret is for a secret that was lost or leaked.
func (s *server) rotateSecret(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		fail(w, r, err)
		return
	}
	job, err := s.jobs.RotateSecret(r.Context(), userID(r), id)
	s.replyWithSecret(w, r, http.StatusOK, job, err)
}

func (s *server) runNow(w http.ResponseWriter, r *http.Request) {
	job, err := s.load(r)
	if err != nil {
		fail(w, r, err)
		return
	}
	run, err := s.runs.CreateNow(r.Context(), job.UserID, job.ID)
	if err != nil {
		fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{
		"id":            run.ID,
		"job_id":        run.JobID,
		"scheduled_for": run.ScheduledFor,
		"status":        run.Status,
	})
}

// load returns the job named in the path, if it belongs to the caller.
func (s *server) load(r *http.Request) (*domain.Job, error) {
	id, err := pathID(r)
	if err != nil {
		return nil, err
	}
	return s.jobs.Get(r.Context(), userID(r), id)
}

func (s *server) reply(w http.ResponseWriter, r *http.Request, status int, job *domain.Job, err error) {
	if err != nil {
		fail(w, r, err)
		return
	}
	writeJSON(w, status, toResponse(job))
}

func (s *server) replyWithSecret(w http.ResponseWriter, r *http.Request, status int, job *domain.Job, err error) {
	if err != nil {
		fail(w, r, err)
		return
	}
	out := toResponse(job)
	out.SigningSecret = job.SigningSecret
	writeJSON(w, status, out)
}

func pageSize(r *http.Request) (int, error) {
	text := r.URL.Query().Get("limit")
	if text == "" {
		return defaultPageSize, nil
	}
	n, err := strconv.Atoi(text)
	if err != nil || n < 1 || n > maxPageSize {
		return 0, fmt.Errorf("%w: limit must be 1 to %d", errBadRequest, maxPageSize)
	}
	return n, nil
}

// an id that isn't a uuid can't exist, so it is "not found" rather than a database error
func pathID(r *http.Request) (string, error) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		return "", domain.ErrNotFound
	}
	return id.String(), nil
}

func decode(w http.ResponseWriter, r *http.Request, into any) error {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxRequestBody))
	dec.DisallowUnknownFields() // a misspelled setting should be an error, not silently ignored
	err := dec.Decode(into)
	if err == nil {
		if _, extra := dec.Token(); extra == io.EOF {
			return nil
		} else if err = extra; err == nil {
			err = errors.New("unexpected data after the JSON object")
		}
	}
	var tooBig *http.MaxBytesError
	if errors.As(err, &tooBig) {
		return err
	}
	return fmt.Errorf("%w: invalid JSON: %v", errBadRequest, err)
}

func (s jobSettings) toInput() domain.JobInput {
	return domain.JobInput{
		Name:     s.Name,
		Schedule: domain.ScheduleInput{Kind: s.Schedule.Kind, Expr: s.Schedule.Expr, Timezone: s.Timezone},
		Target: domain.HTTPTarget{
			Method:  s.Target.Method,
			URL:     s.Target.URL,
			Headers: s.Target.Headers,
			Body:    s.Target.Body,
			Timeout: millis(s.Target.TimeoutMS),
		},
		Retry: domain.RetryPolicy{
			MaxAttempts: s.Retry.MaxAttempts,
			BaseDelay:   millis(s.Retry.BaseMS),
			MaxDelay:    millis(s.Retry.MaxMS),
		},
		Overlap: domain.OverlapPolicy(s.Overlap),
		Missed:  domain.MissedRunPolicy(s.Missed),
	}
}

func toSettings(j *domain.Job) jobSettings {
	return jobSettings{
		Name:     j.Name,
		Schedule: scheduleJSON{Kind: j.ScheduleInput.Kind, Expr: j.ScheduleInput.Expr},
		Timezone: j.ScheduleInput.Timezone,
		Target: targetJSON{
			Method:    j.Target.Method,
			URL:       j.Target.URL,
			Headers:   j.Target.Headers,
			Body:      j.Target.Body,
			TimeoutMS: j.Target.Timeout.Milliseconds(),
		},
		Retry: retryJSON{
			MaxAttempts: j.Retry.MaxAttempts,
			BaseMS:      j.Retry.BaseDelay.Milliseconds(),
			MaxMS:       j.Retry.MaxDelay.Milliseconds(),
		},
		Overlap: string(j.Overlap),
		Missed:  string(j.Missed),
	}
}

func toResponse(j *domain.Job) jobResponse {
	out := jobResponse{
		ID:          j.ID,
		Status:      string(j.Status),
		jobSettings: toSettings(j),
		Version:     j.Version,
		CreatedAt:   j.CreatedAt,
	}
	if !j.NextRunAt.IsZero() {
		out.NextRunAt = &j.NextRunAt
	}
	return out
}

// millis stops a huge number from wrapping around into a small, valid-looking duration.
func millis(ms int64) time.Duration {
	if ms > math.MaxInt64/int64(time.Millisecond) {
		return math.MaxInt64
	}
	if ms < 0 {
		return -1
	}
	return time.Duration(ms) * time.Millisecond
}

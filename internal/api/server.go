package api

import (
	"context"
	"net/http"
	"time"

	"epochly/internal/clock"
	"epochly/internal/domain"
	"epochly/internal/history"
)

// what the API needs from storage; the postgres package implements the first two, history the last
type JobRepository interface {
	Create(ctx context.Context, j *domain.Job) (*domain.Job, error)
	Get(ctx context.Context, userID, id string) (*domain.Job, error)
	List(ctx context.Context, userID, afterID string, limit int) ([]*domain.Job, error)
	Update(ctx context.Context, j *domain.Job) (*domain.Job, error)
	SetStatus(ctx context.Context, userID, id string, status domain.JobStatus, nextRunAt time.Time) (*domain.Job, error)
}

type RunRepository interface {
	CreateNow(ctx context.Context, userID, jobID string) (*domain.Run, error)
}

type HistoryRepository interface {
	JobAttempts(ctx context.Context, userID, jobID string, before time.Time, limit int) ([]history.Attempt, error)
	RunAttempts(ctx context.Context, userID, runID string) ([]history.Attempt, error)
}

type server struct {
	jobs    JobRepository
	runs    RunRepository
	history HistoryRepository
	clock   clock.Clock
	checks  []Check
}

// NewHandler builds the whole API. apiKey must not be empty. The checks are for /readyz.
func NewHandler(jobs JobRepository, runs RunRepository, history HistoryRepository, limiter RateLimiter, c clock.Clock, apiKey string, checks ...Check) http.Handler {
	s := &server{jobs: jobs, runs: runs, history: history, clock: c, checks: checks}

	v1 := http.NewServeMux()
	v1.HandleFunc("POST /v1/jobs", s.createJob)
	v1.HandleFunc("GET /v1/jobs", s.listJobs)
	v1.HandleFunc("GET /v1/jobs/{id}", s.getJob)
	v1.HandleFunc("PATCH /v1/jobs/{id}", s.editJob)
	v1.HandleFunc("DELETE /v1/jobs/{id}", s.deleteJob)
	v1.HandleFunc("POST /v1/jobs/{id}/pause", s.pauseJob)
	v1.HandleFunc("POST /v1/jobs/{id}/resume", s.resumeJob)
	v1.HandleFunc("POST /v1/jobs/{id}/run-now", s.runNow)
	v1.HandleFunc("GET /v1/jobs/{id}/attempts", s.jobAttempts)
	v1.HandleFunc("GET /v1/runs/{id}/attempts", s.runAttempts)
	v1.HandleFunc("/", notFound)

	root := http.NewServeMux()
	root.HandleFunc("GET /healthz", healthz)
	root.HandleFunc("GET /readyz", s.readyz)
	root.Handle("/v1/", requireKey(apiKey, limitRequests(limiter, v1)))
	root.HandleFunc("/", notFound)
	return root
}

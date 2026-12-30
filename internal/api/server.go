package api

import (
	"context"
	"net/http"
	"time"

	"epochly/internal/auth"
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
	RotateSecret(ctx context.Context, userID, id string) (*domain.Job, error)
}

type RunRepository interface {
	CreateNow(ctx context.Context, userID, jobID string) (*domain.Run, error)
}

type HistoryRepository interface {
	JobAttempts(ctx context.Context, userID, jobID string, before time.Time, limit int) ([]history.Attempt, error)
	RunAttempts(ctx context.Context, userID, runID string) ([]history.Attempt, error)
}

type KeyRepository interface {
	// UserID returns domain.ErrNotFound for a wrong or revoked key.
	UserID(ctx context.Context, key string) (string, error)
	Create(ctx context.Context, userID string) (saved auth.Key, key string, err error)
	List(ctx context.Context, userID string) ([]auth.Key, error)
	Revoke(ctx context.Context, userID, id string) error
}

type server struct {
	jobs     JobRepository
	runs     RunRepository
	history  HistoryRepository
	keys     KeyRepository
	checkURL func(string) error
	clock    clock.Clock
	checks   []Check
}

// NewHandler builds the whole API. checkURL refuses targets that jobs may not call. The checks are for /readyz.
func NewHandler(jobs JobRepository, runs RunRepository, history HistoryRepository, keys KeyRepository, limiter RateLimiter,
	checkURL func(string) error, c clock.Clock, checks ...Check) http.Handler {
	s := &server{jobs: jobs, runs: runs, history: history, keys: keys, checkURL: checkURL, clock: c, checks: checks}

	v1 := http.NewServeMux()
	v1.HandleFunc("POST /v1/jobs", s.createJob)
	v1.HandleFunc("GET /v1/jobs", s.listJobs)
	v1.HandleFunc("GET /v1/jobs/{id}", s.getJob)
	v1.HandleFunc("PATCH /v1/jobs/{id}", s.editJob)
	v1.HandleFunc("DELETE /v1/jobs/{id}", s.deleteJob)
	v1.HandleFunc("POST /v1/jobs/{id}/pause", s.pauseJob)
	v1.HandleFunc("POST /v1/jobs/{id}/resume", s.resumeJob)
	v1.HandleFunc("POST /v1/jobs/{id}/run-now", s.runNow)
	v1.HandleFunc("POST /v1/jobs/{id}/rotate-secret", s.rotateSecret)
	v1.HandleFunc("GET /v1/jobs/{id}/attempts", s.jobAttempts)
	v1.HandleFunc("GET /v1/runs/{id}/attempts", s.runAttempts)
	v1.HandleFunc("POST /v1/api-keys", s.createKey)
	v1.HandleFunc("GET /v1/api-keys", s.listKeys)
	v1.HandleFunc("DELETE /v1/api-keys/{id}", s.revokeKey)
	v1.HandleFunc("/", notFound)

	root := http.NewServeMux()
	root.HandleFunc("GET /healthz", healthz)
	root.HandleFunc("GET /readyz", s.readyz)
	root.Handle("/v1/", s.requireKey(limitRequests(limiter, v1)))
	root.HandleFunc("/", notFound)
	return root
}

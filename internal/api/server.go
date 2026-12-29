package api

import (
	"context"
	"net/http"
	"time"

	"epochly/internal/clock"
	"epochly/internal/domain"
)

// what the API needs from storage; the postgres package implements both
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

type server struct {
	jobs  JobRepository
	runs  RunRepository
	clock clock.Clock
}

// NewHandler builds the whole API. apiKey must not be empty.
func NewHandler(jobs JobRepository, runs RunRepository, c clock.Clock, apiKey string) http.Handler {
	s := &server{jobs: jobs, runs: runs, clock: c}

	v1 := http.NewServeMux()
	v1.HandleFunc("POST /v1/jobs", s.createJob)
	v1.HandleFunc("GET /v1/jobs", s.listJobs)
	v1.HandleFunc("GET /v1/jobs/{id}", s.getJob)
	v1.HandleFunc("PATCH /v1/jobs/{id}", s.editJob)
	v1.HandleFunc("DELETE /v1/jobs/{id}", s.deleteJob)
	v1.HandleFunc("POST /v1/jobs/{id}/pause", s.pauseJob)
	v1.HandleFunc("POST /v1/jobs/{id}/resume", s.resumeJob)
	v1.HandleFunc("POST /v1/jobs/{id}/run-now", s.runNow)
	v1.HandleFunc("/", notFound)

	root := http.NewServeMux()
	root.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Write([]byte("ok"))
	})
	root.Handle("/v1/", requireKey(apiKey, v1))
	root.HandleFunc("/", notFound)
	return root
}

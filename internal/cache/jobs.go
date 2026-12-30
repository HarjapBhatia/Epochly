package cache

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/valkey-io/valkey-go"

	"epochly/internal/domain"
	"epochly/internal/store/postgres"
)

const (
	jobTTL    = 300 * time.Second
	jobJitter = 30 * time.Second // spread out, so many jobs don't expire together
)

func jobKey(id string) string { return "job:" + id }

// Jobs caches the settings a worker needs to make a job's calls.
type Jobs struct {
	aside
	load func(ctx context.Context, jobID string) (domain.CallSettings, error)
}

func NewJobs(client valkey.Client, load func(context.Context, string) (domain.CallSettings, error)) *Jobs {
	return &Jobs{aside: aside{client: client, name: "jobs"}, load: load}
}

// Get returns a job's settings, never older than minVersion. The caller gets that version from Postgres
// when it starts a run. Deleting the key after an edit is not enough on its own: a worker that read the
// old job just before the edit could store it just after the delete.
func (c *Jobs) Get(ctx context.Context, jobID string, minVersion int) (domain.CallSettings, error) {
	var settings domain.CallSettings
	decode := func(text string) bool {
		settings = domain.CallSettings{} // or headers of a rejected copy would stay in the map
		return json.Unmarshal([]byte(text), &settings) == nil && settings.Version >= minVersion
	}

	text, err := c.get(ctx, jobKey(jobID), fmt.Sprintf("%s/%d", jobID, minVersion), decode,
		func(ctx context.Context) (string, time.Duration, error) {
			loaded, err := c.load(ctx, jobID)
			if err != nil {
				return "", 0, err
			}
			encoded, err := json.Marshal(loaded)
			return string(encoded), jobTTL + rand.N(jobJitter), err
		})
	if err != nil {
		return domain.CallSettings{}, fmt.Errorf("settings of job %s: %w", jobID, err)
	}
	if !decode(text) {
		return domain.CallSettings{}, fmt.Errorf("settings of job %s: got an unreadable or old version", jobID)
	}
	return settings, nil
}

// JobRepo is the job repository for programs that change jobs: every change also clears the cached copy.
type JobRepo struct {
	*postgres.JobRepo
	cache aside
}

func NewJobRepo(repo *postgres.JobRepo, client valkey.Client) *JobRepo {
	return &JobRepo{JobRepo: repo, cache: aside{client: client, name: "jobs"}}
}

func (r *JobRepo) Update(ctx context.Context, j *domain.Job) (*domain.Job, error) {
	saved, err := r.JobRepo.Update(ctx, j)
	r.clear(ctx, j.ID, err)
	return saved, err
}

func (r *JobRepo) SetStatus(ctx context.Context, userID, id string, status domain.JobStatus, nextRunAt time.Time) (*domain.Job, error) {
	saved, err := r.JobRepo.SetStatus(ctx, userID, id, status, nextRunAt)
	r.clear(ctx, id, err)
	return saved, err
}

func (r *JobRepo) RotateSecret(ctx context.Context, userID, id string) (*domain.Job, error) {
	saved, err := r.JobRepo.RotateSecret(ctx, userID, id)
	r.clear(ctx, id, err)
	return saved, err
}

func (r *JobRepo) clear(ctx context.Context, jobID string, saveErr error) {
	if saveErr != nil {
		return
	}
	// only a warning: the change is saved, and workers check the version anyway
	if err := r.cache.remove(ctx, jobKey(jobID)); err != nil {
		slog.Warn("old job settings stay cached", "error", err)
	}
}

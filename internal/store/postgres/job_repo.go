package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"epochly/internal/domain"
	"epochly/internal/store/postgres/db"
)

var errNoReplica = errors.New("no replica to read from")

// JobRepo saves and loads jobs. It is the only code that knows both domain.Job and db.Job.
type JobRepo struct {
	q      *db.Queries
	router *Router // nil: only the primary is used
}

func NewJobRepo(conn db.DBTX) *JobRepo {
	return &JobRepo{q: db.New(conn)}
}

func (r *JobRepo) Create(ctx context.Context, j *domain.Job) (*domain.Job, error) {
	headers, err := json.Marshal(j.Target.Headers)
	if err != nil {
		return nil, fmt.Errorf("encode headers: %w", err)
	}

	row, err := r.q.CreateJob(ctx, db.CreateJobParams{
		ID:               uuid.NewV7().String(),
		UserID:           j.UserID,
		Name:             j.Name,
		ScheduleKind:     j.ScheduleInput.Kind,
		ScheduleText:     j.ScheduleInput.Expr,
		Timezone:         j.ScheduleInput.Timezone,
		TargetMethod:     j.Target.Method,
		TargetUrl:        j.Target.URL,
		TargetHeaders:    headers,
		TargetBody:       j.Target.Body,
		TimeoutMs:        int32(j.Target.Timeout.Milliseconds()),
		RetryMaxAttempts: int32(j.Retry.MaxAttempts),
		RetryBaseMs:      j.Retry.BaseDelay.Milliseconds(),
		RetryMaxMs:       j.Retry.MaxDelay.Milliseconds(),
		OverlapPolicy:    string(j.Overlap),
		MissedPolicy:     string(j.Missed),
		Status:           string(j.Status),
		NextRunAt:        timeOrNil(j.NextRunAt),
		CreatedAt:        j.CreatedAt,
	})
	if isBadText(err) {
		return nil, &domain.ValidationError{Field: "job", Err: domain.ErrInvalidText}
	}
	if err != nil {
		return nil, fmt.Errorf("create job: %w", err)
	}
	r.router.wrote(ctx, j.UserID)
	return toDomain(row)
}

func (r *JobRepo) Get(ctx context.Context, userID, id string) (*domain.Job, error) {
	row, err := r.q.GetJob(ctx, db.GetJobParams{ID: id, UserID: userID})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domain.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get job: %w", err)
	}
	return toDomain(row)
}

// WithReplica makes lists come from the replica when it is fresh enough.
func (r *JobRepo) WithReplica(router *Router) *JobRepo {
	return &JobRepo{q: r.q, router: router}
}

// List returns up to limit jobs with an id after afterID; use "" for the first page.
func (r *JobRepo) List(ctx context.Context, userID, afterID string, limit int) ([]*domain.Job, error) {
	if afterID == "" {
		afterID = uuid.Nil().String()
	}
	params := db.ListJobsParams{UserID: userID, AfterID: afterID, PageSize: int32(limit)}
	var rows []db.Job
	err := errNoReplica
	if r.router.useReplica(ctx, userID) {
		if rows, err = db.New(r.router.replica).ListJobs(ctx, params); err != nil {
			slog.Warn("replica failed, using the primary", "error", err)
		}
	}
	if err != nil {
		rows, err = r.q.ListJobs(ctx, params)
	}
	if err != nil {
		return nil, fmt.Errorf("list jobs: %w", err)
	}

	jobs := make([]*domain.Job, 0, len(rows))
	for _, row := range rows {
		j, err := toDomain(row)
		if err != nil {
			return nil, err
		}
		jobs = append(jobs, j)
	}
	return jobs, nil
}

// Update saves the job only if nobody changed it since j.Version was read.
func (r *JobRepo) Update(ctx context.Context, j *domain.Job) (*domain.Job, error) {
	headers, err := json.Marshal(j.Target.Headers)
	if err != nil {
		return nil, fmt.Errorf("encode headers: %w", err)
	}

	row, err := r.q.UpdateJob(ctx, db.UpdateJobParams{
		ID:               j.ID,
		UserID:           j.UserID,
		Version:          int32(j.Version),
		Name:             j.Name,
		ScheduleKind:     j.ScheduleInput.Kind,
		ScheduleText:     j.ScheduleInput.Expr,
		Timezone:         j.ScheduleInput.Timezone,
		TargetMethod:     j.Target.Method,
		TargetUrl:        j.Target.URL,
		TargetHeaders:    headers,
		TargetBody:       j.Target.Body,
		TimeoutMs:        int32(j.Target.Timeout.Milliseconds()),
		RetryMaxAttempts: int32(j.Retry.MaxAttempts),
		RetryBaseMs:      j.Retry.BaseDelay.Milliseconds(),
		RetryMaxMs:       j.Retry.MaxDelay.Milliseconds(),
		OverlapPolicy:    string(j.Overlap),
		MissedPolicy:     string(j.Missed),
		NextRunAt:        timeOrNil(j.NextRunAt),
	})
	if errors.Is(err, pgx.ErrNoRows) {
		// no row matched: is the job gone, or only the version old?
		if _, err := r.Get(ctx, j.UserID, j.ID); err != nil {
			return nil, err
		}
		return nil, domain.ErrVersionConflict
	}
	if isBadText(err) {
		return nil, &domain.ValidationError{Field: "job", Err: domain.ErrInvalidText}
	}
	if err != nil {
		return nil, fmt.Errorf("update job: %w", err)
	}
	r.router.wrote(ctx, j.UserID)
	return toDomain(row)
}

// SetStatus pauses, resumes or deletes a job. A zero nextRunAt means "no next run".
func (r *JobRepo) SetStatus(ctx context.Context, userID, id string, status domain.JobStatus, nextRunAt time.Time) (*domain.Job, error) {
	row, err := r.q.SetJobStatus(ctx, db.SetJobStatusParams{
		ID:        id,
		UserID:    userID,
		Status:    string(status),
		NextRunAt: timeOrNil(nextRunAt),
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domain.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("set job status: %w", err)
	}
	r.router.wrote(ctx, userID)
	return toDomain(row)
}

// RotateSecret gives a job a new signing secret. The old one stops working at once.
func (r *JobRepo) RotateSecret(ctx context.Context, userID, id string) (*domain.Job, error) {
	row, err := r.q.RotateSecret(ctx, db.RotateSecretParams{ID: id, UserID: userID})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domain.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("rotate secret: %w", err)
	}
	r.router.wrote(ctx, userID)
	return toDomain(row)
}

// CallSettings returns what a worker needs to call the job's target.
func (r *JobRepo) CallSettings(ctx context.Context, jobID string) (domain.CallSettings, error) {
	row, err := r.q.GetCallSettings(ctx, jobID)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.CallSettings{}, domain.ErrNotFound
	}
	if err != nil {
		return domain.CallSettings{}, fmt.Errorf("get call settings: %w", err)
	}
	var headers map[string]string
	if err := json.Unmarshal(row.TargetHeaders, &headers); err != nil {
		return domain.CallSettings{}, fmt.Errorf("stored headers: %w", err)
	}
	return domain.CallSettings{
		UserID:  row.UserID,
		Version: int(row.Version),
		Target: domain.HTTPTarget{
			Method:  row.TargetMethod,
			URL:     row.TargetUrl,
			Headers: headers,
			Body:    row.TargetBody,
			Timeout: time.Duration(row.TimeoutMs) * time.Millisecond,
		},
		Retry: domain.RetryPolicy{
			MaxAttempts: int(row.RetryMaxAttempts),
			BaseDelay:   time.Duration(row.RetryBaseMs) * time.Millisecond,
			MaxDelay:    time.Duration(row.RetryMaxMs) * time.Millisecond,
		},
		Overlap: domain.OverlapPolicy(row.OverlapPolicy),

		SigningSecret: row.SigningSecret,
	}, nil
}

func toDomain(row db.Job) (*domain.Job, error) {
	input := domain.ScheduleInput{Kind: row.ScheduleKind, Expr: row.ScheduleText, Timezone: row.Timezone}

	// parse as of the creation time, not now: a one-time job that already ran must still load,
	// and an interval must keep its original starting point
	schedule, err := domain.ParseSchedule(input, row.CreatedAt)
	if err != nil {
		// %v, not %w: bad stored data is our fault, not the user's validation error
		return nil, fmt.Errorf("job %s: stored schedule: %v", row.ID, err)
	}

	var headers map[string]string
	if err := json.Unmarshal(row.TargetHeaders, &headers); err != nil {
		return nil, fmt.Errorf("job %s: stored headers: %w", row.ID, err)
	}

	var next time.Time
	if row.NextRunAt != nil {
		next = row.NextRunAt.UTC()
	}

	return &domain.Job{
		ID:            row.ID,
		UserID:        row.UserID,
		Name:          row.Name,
		ScheduleInput: input,
		Schedule:      schedule,
		Target: domain.HTTPTarget{
			Method:  row.TargetMethod,
			URL:     row.TargetUrl,
			Headers: headers,
			Body:    row.TargetBody,
			Timeout: time.Duration(row.TimeoutMs) * time.Millisecond,
		},
		Retry: domain.RetryPolicy{
			MaxAttempts: int(row.RetryMaxAttempts),
			BaseDelay:   time.Duration(row.RetryBaseMs) * time.Millisecond,
			MaxDelay:    time.Duration(row.RetryMaxMs) * time.Millisecond,
		},
		Overlap:   domain.OverlapPolicy(row.OverlapPolicy),
		Missed:    domain.MissedRunPolicy(row.MissedPolicy),
		Status:    domain.JobStatus(row.Status),
		NextRunAt: next,
		Version:   int(row.Version),
		CreatedAt: row.CreatedAt.UTC(),

		SigningSecret: row.SigningSecret,
	}, nil
}

// timeOrNil turns Go's "no time" (zero) into the database's "no time" (NULL).
func timeOrNil(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}

// isBadText reports whether Postgres refused a NUL character: valid in JSON, not storable in text or jsonb.
func isBadText(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && (pgErr.Code == "22021" || pgErr.Code == "22P05")
}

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
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"epochly/internal/domain"
	"epochly/internal/store/postgres/db"
)

type RunRepo struct {
	pool *pgxpool.Pool
	q    *db.Queries
}

func NewRunRepo(pool *pgxpool.Pool) *RunRepo {
	return &RunRepo{pool: pool, q: db.New(pool)}
}

// CreateNow adds a run scheduled for this moment. Only the owner's active jobs can run.
func (r *RunRepo) CreateNow(ctx context.Context, userID, jobID string) (*domain.Run, error) {
	row, err := r.q.CreateRunNow(ctx, db.CreateRunNowParams{ID: uuid.NewV7().String(), JobID: jobID, UserID: userID})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domain.ErrJobNotActive
	}
	if err != nil {
		return nil, fmt.Errorf("create run: %w", err)
	}
	return &domain.Run{
		ID:           row.ID,
		JobID:        row.JobID,
		ScheduledFor: row.ScheduledFor.UTC(),
		Status:       domain.RunStatus(row.Status),
	}, nil
}

// ClaimDue creates the runs of all due jobs and moves each job to its next future slot.
// Both happen in one transaction: after a crash either all of it is saved or none.
// It returns how many jobs were due, at most limit.
func (r *RunRepo) ClaimDue(ctx context.Context, limit int) (int, error) {
	var claimed int
	err := pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		q := r.q.WithTx(tx)
		rows, err := q.DueJobs(ctx, int32(limit))
		if err != nil {
			return fmt.Errorf("find due jobs: %w", err)
		}
		claimed = len(rows)

		var runs []db.CreateRunParams
		var moves []db.AdvanceJobParams
		for _, row := range rows {
			job, err := toDomain(row.Job)
			if err != nil {
				// one unreadable job must not block all the others
				slog.Error("job marked invalid", "job_id", row.Job.ID, "error", err)
				moves = append(moves, db.AdvanceJobParams{ID: row.Job.ID, Status: string(domain.JobInvalid)})
				continue
			}

			// the database's clock decides, so all schedulers agree
			slots, next, ok := domain.DueSlots(job.Schedule, job.Missed, job.NextRunAt, row.DbNow)
			for _, slot := range slots {
				runs = append(runs, db.CreateRunParams{ID: uuid.NewV7().String(), JobID: job.ID, ScheduledFor: slot})
			}
			status := domain.JobActive
			if !ok {
				status = domain.JobCompleted
			}
			moves = append(moves, db.AdvanceJobParams{ID: job.ID, Status: string(status), NextRunAt: timeOrNil(next)})
		}

		if err := execBatch(q.CreateRun(ctx, runs)); err != nil {
			return fmt.Errorf("create runs: %w", err)
		}
		if err := execBatch(q.AdvanceJob(ctx, moves)); err != nil {
			return fmt.Errorf("advance jobs: %w", err)
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return claimed, nil
}

// TakeWaiting hands up to limit waiting runs to this caller only, oldest first.
func (r *RunRepo) TakeWaiting(ctx context.Context, limit int) ([]domain.Task, error) {
	rows, err := r.q.TakeWaitingRuns(ctx, int32(limit))
	if err != nil {
		return nil, fmt.Errorf("take waiting runs: %w", err)
	}

	tasks := make([]domain.Task, 0, len(rows))
	for _, row := range rows {
		var headers map[string]string
		if err := json.Unmarshal(row.TargetHeaders, &headers); err != nil {
			return nil, fmt.Errorf("run %s: stored headers: %w", row.ID, err)
		}
		tasks = append(tasks, domain.Task{
			Run: domain.Run{
				ID:           row.ID,
				JobID:        row.JobID,
				ScheduledFor: row.ScheduledFor.UTC(),
				Status:       domain.RunStatus(row.Status),
			},
			Target: domain.HTTPTarget{
				Method:  row.TargetMethod,
				URL:     row.TargetUrl,
				Headers: headers,
				Body:    row.TargetBody,
				Timeout: time.Duration(row.TimeoutMs) * time.Millisecond,
			},
		})
	}
	return tasks, nil
}

// Start marks a queued run as running and returns its attempt number and start time.
func (r *RunRepo) Start(ctx context.Context, runID string) (attempt int, startedAt time.Time, err error) {
	row, err := r.q.StartRun(ctx, runID)
	if err != nil {
		return 0, time.Time{}, fmt.Errorf("start run: %w", err)
	}
	return int(row.Attempts), row.StartedAt.UTC(), nil
}

// Finish records how one attempt of a running run ended. A zero statusCode means there was no answer.
func (r *RunRepo) Finish(ctx context.Context, runID string, attempt int, status domain.RunStatus, statusCode int, errText string) error {
	n, err := r.q.FinishRun(ctx, db.FinishRunParams{
		ID:             runID,
		Attempt:        int32(attempt),
		Status:         string(status),
		LastStatusCode: pgtype.Int4{Int32: int32(statusCode), Valid: statusCode != 0},
		LastError:      pgtype.Text{String: errText, Valid: errText != ""},
	})
	if err != nil {
		return fmt.Errorf("finish run: %w", err)
	}
	if n == 0 {
		return fmt.Errorf("finish run %s: attempt %d is no longer the running one", runID, attempt)
	}
	return nil
}

// SweepStuck releases runs whose scheduler died during the call: they are retried,
// or marked failed when no attempts are left. It returns how many there were.
func (r *RunRepo) SweepStuck(ctx context.Context) (int, error) {
	n, err := r.q.SweepStuckRuns(ctx)
	if err != nil {
		return 0, fmt.Errorf("sweep stuck runs: %w", err)
	}
	return int(n), nil
}

// both generated batch types have this method
type batch interface {
	Exec(func(int, error))
}

func execBatch(b batch) error {
	var first error
	b.Exec(func(_ int, err error) {
		if first == nil {
			first = err
		}
	})
	return first
}

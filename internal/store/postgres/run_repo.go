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

// QueueNew sends up to limit new runs, oldest first, and marks them queued. It returns how many.
// Sending happens before the commit: if either fails, the runs stay SCHEDULED and are sent again.
// So a message can arrive twice, but a run is never forgotten.
func (r *RunRepo) QueueNew(ctx context.Context, limit int, send func(context.Context, []string) error) (int, error) {
	return r.sendRuns(ctx, send, func(q *db.Queries) ([]string, error) { return q.QueueNewRuns(ctx, int32(limit)) })
}

// RequeueLost sends runs again whose message or worker disappeared.
func (r *RunRepo) RequeueLost(ctx context.Context, limit int, send func(context.Context, []string) error) (int, error) {
	return r.sendRuns(ctx, send, func(q *db.Queries) ([]string, error) { return q.RequeueLostRuns(ctx, int32(limit)) })
}

// BuryLost marks runs dead whose worker disappeared during their last attempt.
func (r *RunRepo) BuryLost(ctx context.Context, limit int, send func(context.Context, []string) error) (int, error) {
	return r.sendRuns(ctx, send, func(q *db.Queries) ([]string, error) { return q.BuryLostRuns(ctx, int32(limit)) })
}

func (r *RunRepo) sendRuns(ctx context.Context, send func(context.Context, []string) error, update func(*db.Queries) ([]string, error)) (int, error) {
	var sent int
	err := pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		ids, err := update(r.q.WithTx(tx))
		if err != nil {
			return fmt.Errorf("mark runs: %w", err)
		}
		sent = len(ids)
		if sent == 0 {
			return nil
		}
		return send(ctx, ids)
	})
	if err != nil {
		return 0, err
	}
	return sent, nil
}

// QueueRetries marks runs queued that have moved from the retry set to the stream.
func (r *RunRepo) QueueRetries(ctx context.Context, ids []string) error {
	if err := r.q.QueueRetries(ctx, ids); err != nil {
		return fmt.Errorf("mark retries queued: %w", err)
	}
	return nil
}

// Start lets only one worker start a run, with the job's current settings.
// It returns nil when the run can't start now; State then tells why.
func (r *RunRepo) Start(ctx context.Context, runID string) (*domain.Task, error) {
	row, err := r.q.StartRun(ctx, runID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("start run: %w", err)
	}

	var headers map[string]string
	if err := json.Unmarshal(row.TargetHeaders, &headers); err != nil {
		return nil, fmt.Errorf("stored headers: %w", err)
	}
	return &domain.Task{
		Run: domain.Run{
			ID:           row.ID,
			JobID:        row.JobID,
			ScheduledFor: row.ScheduledFor.UTC(),
			Status:       domain.RunStatus(row.Status),
		},
		UserID:    row.UserID,
		Attempt:   int(row.Attempts),
		StartedAt: row.StartedAt.UTC(),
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
	}, nil
}

// State returns a run's status and, for RETRYING, when it may start.
// A waiting run of a paused or deleted job is skipped first.
func (r *RunRepo) State(ctx context.Context, runID string) (status domain.RunStatus, retryAt time.Time, err error) {
	if err := r.q.SkipStoppedRun(ctx, runID); err != nil {
		return "", time.Time{}, fmt.Errorf("skip run: %w", err)
	}
	row, err := r.q.GetRunState(ctx, runID)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", time.Time{}, domain.ErrNotFound
	}
	if err != nil {
		return "", time.Time{}, fmt.Errorf("get run: %w", err)
	}
	if row.RetryAt != nil {
		retryAt = *row.RetryAt
	}
	return domain.RunStatus(row.Status), retryAt, nil
}

// Finish records the final result of one attempt. A zero statusCode means there was no answer.
func (r *RunRepo) Finish(ctx context.Context, runID string, attempt int, status domain.RunStatus, statusCode int, errText string) error {
	n, err := r.q.FinishRun(ctx, db.FinishRunParams{
		ID:             runID,
		Attempt:        int32(attempt),
		Status:         string(status),
		LastStatusCode: intOrNull(statusCode),
		LastError:      textOrNull(errText),
	})
	if err != nil {
		return fmt.Errorf("finish run: %w", err)
	}
	if n == 0 {
		return fmt.Errorf("finish run: %w", errOldAttempt)
	}
	return nil
}

// Retry records a failed attempt that will be repeated after delay. The database's clock sets the time.
// It returns SKIPPED instead of RETRYING when the job was paused or deleted meanwhile.
func (r *RunRepo) Retry(ctx context.Context, runID string, attempt int, delay time.Duration, statusCode int, errText string) (status domain.RunStatus, retryAt time.Time, err error) {
	row, err := r.q.RetryRun(ctx, db.RetryRunParams{
		ID:             runID,
		Attempt:        int32(attempt),
		DelayMs:        delay.Milliseconds(),
		LastStatusCode: intOrNull(statusCode),
		LastError:      textOrNull(errText),
	})
	if errors.Is(err, pgx.ErrNoRows) {
		err = errOldAttempt
	}
	if err != nil {
		return "", time.Time{}, fmt.Errorf("retry run: %w", err)
	}
	return domain.RunStatus(row.Status), *row.RetryAt, nil
}

// Postpone puts a started run back because its call could not be made yet. The attempt does not count.
// Like Retry, it returns SKIPPED when the job was paused or deleted meanwhile.
func (r *RunRepo) Postpone(ctx context.Context, runID string, attempt int, delay time.Duration) (status domain.RunStatus, retryAt time.Time, err error) {
	row, err := r.q.PostponeRun(ctx, db.PostponeRunParams{ID: runID, Attempt: int32(attempt), DelayMs: delay.Milliseconds()})
	if errors.Is(err, pgx.ErrNoRows) {
		err = errOldAttempt
	}
	if err != nil {
		return "", time.Time{}, fmt.Errorf("postpone run: %w", err)
	}
	return domain.RunStatus(row.Status), *row.RetryAt, nil
}

// SkipOverlapping ends a run that was started but must not make its call, because another run of its job is going.
func (r *RunRepo) SkipOverlapping(ctx context.Context, runID string, attempt int) error {
	n, err := r.q.SkipOverlappingRun(ctx, db.SkipOverlappingRunParams{ID: runID, Attempt: int32(attempt)})
	if err == nil && n == 0 {
		err = errOldAttempt
	}
	if err != nil {
		return fmt.Errorf("skip overlapping run: %w", err)
	}
	return nil
}

var errOldAttempt = errors.New("this attempt is no longer the running one")

func intOrNull(n int) pgtype.Int4 {
	return pgtype.Int4{Int32: int32(n), Valid: n != 0}
}

func textOrNull(s string) pgtype.Text {
	return pgtype.Text{String: s, Valid: s != ""}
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

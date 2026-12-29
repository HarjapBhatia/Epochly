package postgres

import (
	"context"
	"errors"
	"fmt"
	"uuid"

	"github.com/jackc/pgx/v5"

	"epochly/internal/domain"
	"epochly/internal/store/postgres/db"
)

type RunRepo struct {
	q *db.Queries
}

func NewRunRepo(conn db.DBTX) *RunRepo {
	return &RunRepo{q: db.New(conn)}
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

package scheduler

import (
	"context"
	"log/slog"
)

// claim creates runs for everything that is due.
func (s *Scheduler) claim(ctx context.Context) {
	total := drain(ctx, "claim due jobs", func(ctx context.Context) (int, error) {
		n, err := s.store.ClaimDue(ctx, batchSize)
		if n > 0 {
			select {
			case s.wake <- struct{}{}: // send them now, not at the next tick
			default:
			}
		}
		return n, err
	})
	if total > 0 {
		slog.Info("claimed due jobs", "count", total)
	}
}

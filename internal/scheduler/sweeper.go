package scheduler

import (
	"context"
	"log/slog"
	"time"
)

const sweepEvery = 15 * time.Second

// sweepLoop rescues runs whose scheduler died in the middle of a call.
// Runs that were created or taken but never started are found by TakeWaiting itself.
func (s *Scheduler) sweepLoop(ctx context.Context) {
	ticker := time.NewTicker(sweepEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.sweep(ctx)
		}
	}
}

func (s *Scheduler) sweep(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()
	n, err := s.store.SweepStuck(ctx)
	if err != nil {
		slog.Error("sweep stuck runs", "error", err)
		return
	}
	if n > 0 {
		slog.Warn("rescued stuck runs", "count", n)
		s.wakeDispatcher()
	}
}

package scheduler

import (
	"context"
	"log/slog"
	"time"
)

const batchSize = 500

func (s *Scheduler) claimLoop(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.claim(ctx)
		}
	}
}

// claim creates runs for everything that is due. A full batch means there may be more, so it goes again.
func (s *Scheduler) claim(ctx context.Context) {
	for ctx.Err() == nil {
		batchCtx, cancel := context.WithTimeout(ctx, dbTimeout)
		n, err := s.store.ClaimDue(batchCtx, batchSize)
		cancel()
		if err != nil {
			if ctx.Err() == nil { // during shutdown a cancelled query is normal
				slog.Error("claim due jobs", "error", err)
			}
			return
		}
		if n > 0 {
			s.wakeDispatcher()
		}
		if n < batchSize {
			return
		}
	}
}

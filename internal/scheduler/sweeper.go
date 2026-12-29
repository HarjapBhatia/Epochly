package scheduler

import (
	"context"
	"log/slog"
	"time"
)

const sweepEvery = 15 * time.Second

// sweep is the last safety net, for when Valkey lost messages or no worker reclaimed them.
// New runs that were never sent don't need it: enqueue looks for those every second.
func (s *Scheduler) sweep(ctx context.Context) {
	requeued := drain(ctx, "requeue lost runs", func(ctx context.Context) (int, error) {
		return s.store.RequeueLost(ctx, batchSize, s.queue.Send)
	})
	buried := drain(ctx, "bury lost runs", func(ctx context.Context) (int, error) {
		return s.store.BuryLost(ctx, batchSize, s.queue.Bury)
	})
	if requeued+buried > 0 {
		slog.Warn("rescued lost runs", "requeued", requeued, "dead", buried)
	}
}

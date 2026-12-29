// Package scheduler finds due jobs, creates their runs and sends them to the workers' queue.
package scheduler

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

const (
	batchSize = 500
	ioTimeout = 10 * time.Second // for Postgres and Valkey
)

type sendFunc = func(context.Context, []string) error

type Store interface {
	ClaimDue(ctx context.Context, limit int) (int, error)
	QueueNew(ctx context.Context, limit int, send sendFunc) (int, error)
	QueueRetries(ctx context.Context, runIDs []string) error
	RequeueLost(ctx context.Context, limit int, send sendFunc) (int, error)
	BuryLost(ctx context.Context, limit int, send sendFunc) (int, error)
}

type Queue interface {
	Send(ctx context.Context, runIDs []string) error
	PumpRetries(ctx context.Context, limit int) ([]string, error)
	Bury(ctx context.Context, runIDs []string) error
}

type Scheduler struct {
	store Store
	queue Queue
	wake  chan struct{} // new runs were created
}

func New(store Store, queue Queue) *Scheduler {
	return &Scheduler{store: store, queue: queue, wake: make(chan struct{}, 1)}
}

// Run works until ctx is cancelled. The loops are separate so a slow queue never delays claiming.
func (s *Scheduler) Run(ctx context.Context) {
	var loops sync.WaitGroup
	loops.Go(func() { every(ctx, time.Second, nil, s.claim) })
	loops.Go(func() { every(ctx, time.Second, s.wake, s.enqueue) })
	loops.Go(func() { every(ctx, time.Second, nil, s.pumpRetries) })
	loops.Go(func() { every(ctx, sweepEvery, nil, s.sweep) })
	loops.Wait()
}

// every calls work at each interval, and also when wake fires.
func every(ctx context.Context, interval time.Duration, wake <-chan struct{}, work func(context.Context)) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-wake:
		}
		work(ctx)
	}
}

// drain repeats step while it returns full batches, because then there may be more to do.
func drain(ctx context.Context, name string, step func(context.Context) (int, error)) (total int) {
	for ctx.Err() == nil {
		stepCtx, cancel := context.WithTimeout(ctx, ioTimeout)
		n, err := step(stepCtx)
		cancel()
		if err != nil {
			if ctx.Err() == nil { // during shutdown a cancelled query is normal
				slog.Error(name, "error", err)
			}
			break
		}
		total += n
		if n < batchSize {
			break
		}
	}
	return total
}

// enqueue sends every new run to the workers, whether it was created by claim or by run-now.
func (s *Scheduler) enqueue(ctx context.Context) {
	drain(ctx, "send new runs", func(ctx context.Context) (int, error) {
		return s.store.QueueNew(ctx, batchSize, s.queue.Send)
	})
}

// pumpRetries moves runs whose waiting time is over back to the workers.
func (s *Scheduler) pumpRetries(ctx context.Context) {
	drain(ctx, "pump retries", func(ctx context.Context) (int, error) {
		ids, err := s.queue.PumpRetries(ctx, batchSize)
		if err != nil || len(ids) == 0 {
			return 0, err
		}
		return len(ids), s.store.QueueRetries(ctx, ids)
	})
}

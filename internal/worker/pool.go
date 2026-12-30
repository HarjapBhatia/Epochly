// Package worker takes runs from the queue and calls their targets.
package worker

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"epochly/internal/domain"
	"epochly/internal/executor"
	"epochly/internal/queue"
	"epochly/internal/ratelimit"
)

const (
	reclaimEvery  = 30 * time.Second
	ioTimeout     = 10 * time.Second // for Postgres and Valkey
	shutdownGrace = 25 * time.Second
)

type Store interface {
	Start(ctx context.Context, runID string) (*domain.Task, error)
	State(ctx context.Context, runID string) (domain.RunStatus, time.Time, error)
	Finish(ctx context.Context, runID string, attempt int, status domain.RunStatus, statusCode int, errText string) error
	Retry(ctx context.Context, runID string, attempt int, delay time.Duration, statusCode int, errText string) (domain.RunStatus, time.Time, error)
	Postpone(ctx context.Context, runID string, attempt int, delay time.Duration, reason string) (domain.RunStatus, time.Time, error)
	SkipOverlapping(ctx context.Context, runID string, attempt int) error
}

type Queue interface {
	Read(ctx context.Context) ([]queue.Message, error)
	Reclaim(ctx context.Context) ([]queue.Message, error)
	Ack(ctx context.Context, messageID string) error
	RetryAt(ctx context.Context, runID string, at time.Time) error
	Bury(ctx context.Context, runIDs []string) error
}

type Locks interface {
	Hold(ctx context.Context, key string, ttl time.Duration) (release func(), ok bool, err error)
}

// Settings returns the settings of a job, never older than minVersion.
type Settings interface {
	Get(ctx context.Context, jobID string, minVersion int) (domain.CallSettings, error)
}

type History interface {
	Record(ctx context.Context, task domain.Task, result executor.Result, took time.Duration) error
}

// Limits are shared by all workers.
type Limits interface {
	Take(ctx context.Context, key string, capacity int, perSecond float64) (ratelimit.Decision, error)
	CountRun(ctx context.Context, userID string, perHour int) (wait time.Duration, err error)
}

type Caller interface {
	Call(ctx context.Context, run domain.Run, attempt int, target domain.HTTPTarget, secret string) executor.Result
}

type Worker struct {
	store       Store
	settings    Settings
	queue       Queue
	locks       Locks
	caller      Caller
	history     History
	limits      Limits
	hosts       *HostLimit
	concurrency int
	runsPerHour int          // per user
	busy        atomic.Int32 // messages being handled now
}

func New(store Store, settings Settings, queue Queue, locks Locks, caller Caller, history History, limits Limits, concurrency, runsPerHour int) *Worker {
	return &Worker{
		store: store, settings: settings, queue: queue, locks: locks, caller: caller, history: history, limits: limits,
		hosts: NewHostLimit(), concurrency: concurrency, runsPerHour: runsPerHour}
}

// Run works until ctx is cancelled. Then it stops fetching and gives calls in flight up to 25 s to finish.
// Messages it did not ack are reclaimed by other workers.
func (w *Worker) Run(ctx context.Context) {
	// no buffer: messages wait in Valkey, where other workers can take them, not in here
	messages := make(chan queue.Message)

	var fetchers, pool sync.WaitGroup
	fetchers.Go(func() { w.fetchLoop(ctx, messages) })
	fetchers.Go(func() { w.reclaimLoop(ctx, messages) })
	for range w.concurrency {
		pool.Go(func() {
			for msg := range messages {
				// not cancelled by shutdown: a started call must be able to finish
				w.busy.Add(1)
				w.handle(context.WithoutCancel(ctx), msg)
				w.busy.Add(-1)
			}
		})
	}

	<-ctx.Done()
	deadline := time.After(shutdownGrace)
	slog.Info("shutting down, waiting for calls in flight", "in_flight", w.busy.Load())
	fetchers.Wait()
	close(messages)

	done := make(chan struct{})
	go func() {
		pool.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-deadline:
		slog.Warn("stopping with calls still in flight, another worker will repeat them", "in_flight", w.busy.Load())
	}
}

func (w *Worker) fetchLoop(ctx context.Context, out chan<- queue.Message) {
	for ctx.Err() == nil {
		// not cancelled by shutdown: Valkey could hand messages to a read nobody waits for. It lasts 2 s at most.
		messages, err := w.queue.Read(context.WithoutCancel(ctx))
		if err != nil {
			slog.Error("fetch", "error", err)
			select {
			case <-ctx.Done():
			case <-time.After(time.Second): // don't hammer a queue that is down
			}
			continue
		}
		deliver(ctx, messages, out)
	}
}

// reclaimLoop rescues messages of workers that died.
func (w *Worker) reclaimLoop(ctx context.Context, out chan<- queue.Message) {
	ticker := time.NewTicker(reclaimEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		reclaimCtx, cancel := context.WithTimeout(ctx, ioTimeout)
		messages, err := w.queue.Reclaim(reclaimCtx)
		cancel()
		if err != nil {
			if ctx.Err() == nil {
				slog.Error("reclaim", "error", err)
			}
			continue
		}
		deliver(ctx, messages, out)
	}
}

// deliver blocks while the pool is busy. After shutdown the rest is left for other workers to reclaim.
func deliver(ctx context.Context, messages []queue.Message, out chan<- queue.Message) {
	for _, msg := range messages {
		select {
		case <-ctx.Done():
			return
		case out <- msg:
		}
	}
}

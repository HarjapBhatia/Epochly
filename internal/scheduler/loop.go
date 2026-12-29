// Package scheduler finds due jobs, creates their runs and, until stage 7 adds a queue, executes them.
package scheduler

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"epochly/internal/domain"
	"epochly/internal/executor"
)

const (
	maxInFlight   = 20
	dbTimeout     = 10 * time.Second
	shutdownGrace = 25 * time.Second
)

type Store interface {
	ClaimDue(ctx context.Context, limit int) (int, error)
	TakeWaiting(ctx context.Context, limit int) ([]domain.Task, error)
	Start(ctx context.Context, runID string) (attempt int, startedAt time.Time, err error)
	Finish(ctx context.Context, runID string, attempt int, status domain.RunStatus, statusCode int, errText string) error
	SweepStuck(ctx context.Context) (int, error)
}

type Caller interface {
	Call(ctx context.Context, run domain.Run, attempt int, target domain.HTTPTarget) executor.Result
}

type Scheduler struct {
	store    Store
	caller   Caller
	slots    chan struct{} // one entry per call in flight
	wake     chan struct{}
	inFlight sync.WaitGroup
}

func New(store Store, caller Caller) *Scheduler {
	return &Scheduler{
		store:  store,
		caller: caller,
		slots:  make(chan struct{}, maxInFlight),
		wake:   make(chan struct{}, 1),
	}
}

// Run works until ctx is cancelled, then gives calls in flight a chance to finish.
func (s *Scheduler) Run(ctx context.Context) {
	var loops sync.WaitGroup
	loops.Go(func() { s.claimLoop(ctx) })
	loops.Go(func() { s.dispatchLoop(ctx) })
	loops.Go(func() { s.sweepLoop(ctx) })
	loops.Wait()

	done := make(chan struct{})
	go func() {
		s.inFlight.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(shutdownGrace):
		slog.Warn("stopping with calls still in flight", "count", len(s.slots))
	}
}

// dispatchLoop looks for waiting runs every second, and also as soon as a run is created or a slot frees up.
func (s *Scheduler) dispatchLoop(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-s.wake:
		}
		s.dispatch(ctx)
	}
}

// dispatch starts waiting runs, never taking more than there are free slots.
func (s *Scheduler) dispatch(ctx context.Context) {
	free := cap(s.slots) - len(s.slots)
	if free == 0 || ctx.Err() != nil {
		return
	}

	// not cancelled by shutdown: a run we have taken must also be executed
	workCtx := context.WithoutCancel(ctx)
	takeCtx, cancel := context.WithTimeout(workCtx, dbTimeout)
	defer cancel()
	tasks, err := s.store.TakeWaiting(takeCtx, free)
	if err != nil {
		slog.Error("take waiting runs", "error", err)
		return
	}
	for _, task := range tasks {
		s.slots <- struct{}{}
		s.inFlight.Go(func() {
			defer func() {
				<-s.slots
				s.wakeDispatcher()
			}()
			s.execute(workCtx, task)
		})
	}
}

func (s *Scheduler) execute(ctx context.Context, task domain.Task) {
	run := task.Run
	log := slog.With("run_id", run.ID, "job_id", run.JobID)

	if err := run.Transition(domain.RunRunning); err != nil {
		log.Error("execute run", "error", err)
		return
	}
	startCtx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()
	attempt, startedAt, err := s.store.Start(startCtx, run.ID)
	if err != nil {
		log.Error("execute run", "error", err)
		return
	}

	result := s.caller.Call(ctx, run, attempt, task.Target)

	status := domain.RunFailed
	if result.Outcome == executor.Success {
		status = domain.RunSucceeded
	}
	if err := run.Transition(status); err != nil {
		log.Error("execute run", "error", err)
		return
	}
	finishCtx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()
	if err := s.store.Finish(finishCtx, run.ID, attempt, status, result.StatusCode, result.Error); err != nil {
		log.Error("record result", "status", status, "error", err)
		return
	}
	log.Info("run finished", "status", status, "attempt", attempt, "http_status", result.StatusCode,
		"outcome", result.Outcome, "error", result.Error, "lag", startedAt.Sub(run.ScheduledFor))
}

func (s *Scheduler) wakeDispatcher() {
	select {
	case s.wake <- struct{}{}:
	default: // already awake
	}
}

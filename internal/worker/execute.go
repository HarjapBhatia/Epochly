package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"epochly/internal/domain"
	"epochly/internal/executor"
	"epochly/internal/queue"
)

// handle executes one message and acks it only after the outcome is saved.
// A message that is not acked comes back after a minute, so a failure here loses nothing.
func (w *Worker) handle(ctx context.Context, msg queue.Message) {
	log := slog.With("run_id", msg.RunID)

	startCtx, cancel := context.WithTimeout(ctx, ioTimeout)
	defer cancel()
	task, err := w.store.Start(startCtx, msg.RunID)
	if err != nil {
		log.Error("start run", "error", err)
		return
	}

	var done bool
	if task == nil {
		done, err = w.settle(startCtx, msg.RunID)
	} else if task.CallSettings, err = w.settings.Get(startCtx, task.Run.JobID, task.Version); err == nil {
		done, err = true, w.execute(ctx, *task)
	}
	if err != nil {
		log.Error("execute run", "error", err)
		return
	}
	if !done {
		return
	}

	ackCtx, cancel := context.WithTimeout(ctx, ioTimeout)
	defer cancel()
	if err := w.queue.Ack(ackCtx, msg.ID); err != nil {
		log.Error("execute run", "error", err)
	}
}

// settle deals with a run that can't start now. It reports whether its message is no longer needed.
func (w *Worker) settle(ctx context.Context, runID string) (done bool, err error) {
	status, retryAt, err := w.store.State(ctx, runID)
	if errors.Is(err, domain.ErrNotFound) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	switch status {
	case domain.RunSucceeded, domain.RunFailed, domain.RunDead, domain.RunSkipped:
		return true, nil // an old copy of the message
	case domain.RunRetrying:
		// too early, or its worker died between saving the retry and adding it to the retry set
		return true, w.queue.RetryAt(ctx, runID, retryAt)
	default:
		return false, nil // another worker is on it; keep the message in case that one dies
	}
}

func (w *Worker) execute(ctx context.Context, task domain.Task) error {
	run := task.Run
	host := hostOf(task.Target.URL)
	releaseHost, ok := w.hosts.TryAcquire(host)
	if !ok {
		return w.postpone(ctx, run, task.Attempt, busyHostDelay(), "waiting: too many calls to this server at the same time")
	}
	// If Valkey can't answer, the call waits: flooding someone's server is worse than being late.
	if turn, err := w.limits.Take(ctx, "host:"+host, callsPerSecond, callsPerSecond); err != nil || !turn.Allowed {
		releaseHost()
		if err != nil {
			slog.Error("check the server's rate limit", "run_id", run.ID, "error", err)
		}
		return w.postpone(ctx, run, task.Attempt, busyHostDelay(), "waiting: too many calls to this server per second")
	}
	releaseLease := func() {}
	if task.Overlap != domain.OverlapAllow {
		// the ttl only matters if this worker dies: until then the lease is renewed
		release, ok, err := w.locks.Hold(ctx, "running:job:"+run.JobID, task.Target.Timeout+30*time.Second)
		if err != nil || !ok {
			releaseHost()
			return w.handleOverlap(ctx, task, err)
		}
		releaseLease = release
	}
	// The last check, so only runs that are really called get counted. A run counts once, its retries are free.
	if task.Attempt == 1 {
		wait, err := w.limits.CountRun(ctx, task.UserID, w.runsPerHour)
		if err != nil {
			// a product choice: better a few runs too many than everyone's runs waiting because Valkey is down
			slog.Warn("hourly limit not checked", "run_id", run.ID, "error", err)
		}
		if wait > 0 {
			releaseHost()
			releaseLease()
			return w.postpone(ctx, run, task.Attempt, wait, fmt.Sprintf("waiting for the next hour: the limit of %d runs per hour is reached", w.runsPerHour))
		}
	}
	began := time.Now()
	result := w.caller.Call(ctx, run, task.Attempt, task.Target, task.SigningSecret)
	took := time.Since(began)
	releaseHost()
	err := w.save(ctx, task, result)
	releaseLease()

	// last, and only a warning: the history must never decide what happens to a run.
	// shortcut: with MongoDB down every call keeps its place in the pool 2 s longer, write in the background if that hurts
	if err := w.history.Record(ctx, task, result, took); err != nil {
		slog.Warn("history not written", "run_id", run.ID, "error", err)
	}
	return err
}

// save records the outcome of an attempt in Postgres and plans a retry if there will be one.
func (w *Worker) save(ctx context.Context, task domain.Task, result executor.Result) error {
	run := task.Run
	status, delay := nextStatus(result, task.Retry, task.Attempt, rand.Int64N)
	if err := run.Transition(status); err != nil {
		return err
	}

	saveCtx, cancel := context.WithTimeout(ctx, ioTimeout)
	defer cancel()
	if status == domain.RunRetrying {
		saved, retryAt, err := w.store.Retry(saveCtx, run.ID, task.Attempt, delay, result.StatusCode, result.Error)
		if err != nil {
			return err
		}
		status = saved
		if saved == domain.RunRetrying {
			if err := w.queue.RetryAt(saveCtx, run.ID, retryAt); err != nil {
				return err
			}
		}
	} else if err := w.store.Finish(saveCtx, run.ID, task.Attempt, status, result.StatusCode, result.Error); err != nil {
		return fmt.Errorf("%s: %w", status, err)
	}

	slog.Info("attempt finished", "run_id", run.ID, "job_id", run.JobID, "status", status, "attempt", task.Attempt,
		"http_status", result.StatusCode, "error", result.Error, "retry_in", delay, "lag", task.StartedAt.Sub(run.ScheduledFor))

	if status == domain.RunDead {
		// the run is already saved as DEAD, so a missing list entry is not worth repeating the call for
		if err := w.queue.Bury(saveCtx, []string{run.ID}); err != nil {
			slog.Error("dead run", "run_id", run.ID, "error", err)
		}
	}
	return nil
}

// handleOverlap deals with a run that may not start because another run of its job is going,
// or, when leaseErr is set, because we can't know whether one is.
func (w *Worker) handleOverlap(ctx context.Context, task domain.Task, leaseErr error) error {
	run := task.Run
	if leaseErr != nil {
		slog.Error("check for overlapping runs", "run_id", run.ID, "error", leaseErr)
	} else if skipOverlapping(task.Overlap, task.Attempt) {
		ctx, cancel := context.WithTimeout(ctx, ioTimeout)
		defer cancel()
		if err := w.store.SkipOverlapping(ctx, run.ID, task.Attempt); err != nil {
			return err
		}
		slog.Info("run skipped, another run of its job is still going", "run_id", run.ID, "job_id", run.JobID)
		return nil
	}
	return w.postpone(ctx, run, task.Attempt, 15*time.Second, "waiting: another run of this job is still in progress")
}

// busyHostDelay is random, so runs that wait for the same server don't all come back together.
func busyHostDelay() time.Duration { return 2*time.Second + rand.N(time.Second) }

// postpone puts a run back because its call can't be made yet. This does not count as an attempt.
// The reason is saved with the run.
func (w *Worker) postpone(ctx context.Context, run domain.Run, attempt int, delay time.Duration, reason string) error {
	ctx, cancel := context.WithTimeout(ctx, ioTimeout)
	defer cancel()
	status, retryAt, err := w.store.Postpone(ctx, run.ID, attempt, delay, reason)
	if err != nil || status != domain.RunRetrying {
		return err
	}
	slog.Debug("run postponed", "reason", reason, "run_id", run.ID, "job_id", run.JobID, "delay", delay)
	return w.queue.RetryAt(ctx, run.ID, retryAt)
}

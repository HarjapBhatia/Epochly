package scheduler

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"epochly/internal/domain"
	"epochly/internal/executor"
)

// fake is both the store and the called server
type fake struct {
	mu       sync.Mutex
	due      int // jobs that are due
	batches  int
	waiting  []domain.Task
	finished map[string]domain.RunStatus

	calling, mostCalling int
	callTime             time.Duration
	outcome              executor.Outcome
}

func (f *fake) ClaimDue(_ context.Context, limit int) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := min(limit, f.due)
	f.due -= n
	f.batches++
	return n, nil
}

func (f *fake) TakeWaiting(_ context.Context, limit int) ([]domain.Task, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := min(limit, len(f.waiting))
	taken := f.waiting[:n]
	f.waiting = f.waiting[n:]
	return taken, nil
}

func (f *fake) Start(context.Context, string) (int, time.Time, error) { return 1, time.Now(), nil }

func (f *fake) SweepStuck(context.Context) (int, error) { return 0, nil }

func (f *fake) Finish(_ context.Context, id string, _ int, status domain.RunStatus, _ int, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.finished[id] = status
	return nil
}

func (f *fake) Call(ctx context.Context, _ domain.Run, _ int, _ domain.HTTPTarget) executor.Result {
	f.mu.Lock()
	f.calling++
	f.mostCalling = max(f.mostCalling, f.calling)
	f.mu.Unlock()

	outcome := f.outcome
	select {
	case <-time.After(f.callTime):
	case <-ctx.Done():
		outcome = executor.Temporary // cut off
	}

	f.mu.Lock()
	f.calling--
	f.mu.Unlock()
	return executor.Result{Outcome: outcome}
}

func newFake(waiting int) *fake {
	f := &fake{finished: map[string]domain.RunStatus{}, outcome: executor.Success, callTime: 10 * time.Millisecond}
	for i := range waiting {
		f.waiting = append(f.waiting, domain.Task{Run: domain.Run{ID: fmt.Sprint(i), Status: domain.RunQueued}})
	}
	return f
}

func (f *fake) countFinished() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.finished)
}

func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for range 500 {
		if ok() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestRunsEverythingWithinTheLimit(t *testing.T) {
	f := newFake(200)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go New(f, f).Run(ctx)

	// 200 runs at 20 per second would need 10 s: this also proves freed slots are reused at once
	waitFor(t, "all runs", func() bool { return f.countFinished() == 200 })
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.mostCalling != maxInFlight {
		t.Errorf("most calls at once = %d, want %d", f.mostCalling, maxInFlight)
	}
}

func TestFailedCallMarksRunFailed(t *testing.T) {
	f := newFake(1)
	f.outcome = executor.Permanent
	s := New(f, f)
	s.dispatch(context.Background())
	s.inFlight.Wait()
	if f.finished["0"] != domain.RunFailed {
		t.Errorf("status = %s, want FAILED", f.finished["0"])
	}
}

func TestShutdownLetsCallsFinish(t *testing.T) {
	f := newFake(5)
	f.callTime = 300 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() {
		New(f, f).Run(ctx)
		close(stopped)
	}()

	waitFor(t, "calls to start", func() bool { f.mu.Lock(); defer f.mu.Unlock(); return f.calling == 5 })
	cancel()
	<-stopped
	for id, status := range f.finished {
		if status != domain.RunSucceeded {
			t.Errorf("run %s = %s, shutdown cut it off", id, status)
		}
	}
	if len(f.finished) != 5 {
		t.Errorf("%d runs recorded, want 5", len(f.finished))
	}
}

func TestClaimDrainsBacklog(t *testing.T) {
	f := newFake(0)
	f.due = 2*batchSize + 1
	New(f, f).claim(context.Background())
	if f.due != 0 || f.batches != 3 {
		t.Errorf("%d jobs left after %d batches, want 0 after 3", f.due, f.batches)
	}
}

package scheduler

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// fake is both the store and the queue; it only counts
type fake struct {
	mu                 sync.Mutex
	due, waiting, sent int
	retries, marked    int
	batches            int
	sendErr            error
}

func (f *fake) ClaimDue(_ context.Context, limit int) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := min(limit, f.due)
	f.due -= n
	f.waiting += n
	f.batches++
	return n, nil
}

func (f *fake) QueueNew(ctx context.Context, limit int, send sendFunc) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := min(limit, f.waiting)
	if err := send(ctx, make([]string, n)); err != nil {
		return 0, err
	}
	f.waiting -= n
	return n, nil
}

func (f *fake) Send(_ context.Context, ids []string) error {
	if f.sendErr == nil {
		f.sent += len(ids)
	}
	return f.sendErr
}

func (f *fake) PumpRetries(_ context.Context, limit int) ([]string, error) {
	n := min(limit, f.retries)
	f.retries -= n
	return make([]string, n), nil
}

func (f *fake) QueueRetries(_ context.Context, ids []string) error {
	f.marked += len(ids)
	return nil
}

func (f *fake) Bury(context.Context, []string) error                    { return nil }
func (f *fake) RequeueLost(context.Context, int, sendFunc) (int, error) { return 0, nil }
func (f *fake) BuryLost(context.Context, int, sendFunc) (int, error)    { return 0, nil }

func TestClaimDrainsBacklog(t *testing.T) {
	f := &fake{due: 2*batchSize + 1}
	New(f, f).claim(context.Background())
	if f.due != 0 || f.batches != 3 {
		t.Errorf("%d jobs left after %d batches, want 0 after 3", f.due, f.batches)
	}
}

func TestPumpDrainsRetries(t *testing.T) {
	f := &fake{retries: batchSize + 1}
	New(f, f).pumpRetries(context.Background())
	if f.marked != batchSize+1 {
		t.Errorf("%d retries marked queued, want %d", f.marked, batchSize+1)
	}
}

func TestEnqueueKeepsRunsWhenTheQueueIsDown(t *testing.T) {
	f := &fake{waiting: 3, sendErr: errors.New("valkey is down")}
	s := New(f, f)
	s.enqueue(context.Background())
	if f.waiting != 3 {
		t.Fatalf("%d runs waiting, want 3", f.waiting)
	}
	f.sendErr = nil
	s.enqueue(context.Background())
	if f.sent != 3 {
		t.Errorf("%d runs sent, want 3", f.sent)
	}
}

func TestRunSendsDueJobsAndStops(t *testing.T) {
	f := &fake{due: 700}
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() {
		New(f, f).Run(ctx)
		close(stopped)
	}()

	sent := func() int { f.mu.Lock(); defer f.mu.Unlock(); return f.sent }
	for range 500 {
		if sent() == 700 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("did not stop")
	}
	if f.sent != 700 {
		t.Errorf("%d runs sent, want 700", f.sent)
	}
}

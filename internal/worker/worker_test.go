package worker

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"epochly/internal/domain"
	"epochly/internal/executor"
	"epochly/internal/queue"
	"epochly/internal/ratelimit"
)

var later = time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)

// fake is the store, the queue, the locks and the called server
type fake struct {
	mu sync.Mutex

	messages    []queue.Message
	state       domain.RunStatus // set: Start refuses and State returns this
	stopped     bool             // the job was paused during the call
	saveErr     error
	result      executor.Result
	callTime    time.Duration
	sameHost    bool // all runs call one server
	overlap     domain.OverlapPolicy
	attempt     int  // 0 means 1
	leased      bool // another run of the job is going
	leaseErr    error
	holding     int
	settingsErr error
	historyErr  error
	recorded    int
	hostBusy    bool // too many calls per second to the server
	limitErr    error
	overLimit   bool // the user has no runs left this hour
	counted     int

	calling, mostCalling int
	saved                map[string]domain.RunStatus
	delay                time.Duration // of the last postponed run
	acked, buried        []string
	retries              map[string]time.Time
}

func newFake(messages int) *fake {
	f := &fake{
		result:  executor.Result{Outcome: executor.Success},
		saved:   map[string]domain.RunStatus{},
		retries: map[string]time.Time{},
	}
	for i := range messages {
		f.messages = append(f.messages, queue.Message{ID: fmt.Sprintf("m%d", i), RunID: fmt.Sprint(i)})
	}
	return f
}

func (f *fake) Start(_ context.Context, id string) (*domain.Task, error) {
	if f.state != "" {
		return nil, nil
	}
	return &domain.Task{
		Run:          domain.Run{ID: id, JobID: id, Status: domain.RunRunning},
		Attempt:      max(f.attempt, 1),
		CallSettings: domain.CallSettings{Version: 7},
	}, nil
}

func (f *fake) Get(_ context.Context, jobID string, minVersion int) (domain.CallSettings, error) {
	if minVersion != 7 {
		return domain.CallSettings{}, errors.New("the worker must ask for the version that Start returned")
	}
	return domain.CallSettings{
		Overlap: f.overlap,
		Target:  domain.HTTPTarget{URL: f.url(jobID)},
		Retry:   domain.RetryPolicy{MaxAttempts: 2, BaseDelay: time.Second, MaxDelay: time.Second},
	}, f.settingsErr
}

func (f *fake) Hold(context.Context, string, time.Duration) (func(), bool, error) {
	if f.leased || f.leaseErr != nil {
		return nil, false, f.leaseErr
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.holding++
	return func() { f.mu.Lock(); defer f.mu.Unlock(); f.holding-- }, true, nil
}

func (f *fake) SkipOverlapping(ctx context.Context, id string, attempt int) error {
	return f.Finish(ctx, id, attempt, domain.RunSkipped, 0, "")
}

func (f *fake) Record(context.Context, domain.Task, executor.Result, time.Duration) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recorded++
	return f.historyErr
}

func (f *fake) url(id string) string {
	if f.sameHost {
		id = "same"
	}
	return "http://" + id + ".example/"
}

func (f *fake) Postpone(ctx context.Context, id string, _ int, delay time.Duration, _ string) (domain.RunStatus, time.Time, error) {
	f.mu.Lock()
	f.delay = delay
	f.mu.Unlock()
	return f.Retry(ctx, id, 0, 0, 0, "")
}

func (f *fake) Take(context.Context, string, int, float64) (ratelimit.Decision, error) {
	return ratelimit.Decision{Allowed: !f.hostBusy && f.limitErr == nil}, f.limitErr
}

func (f *fake) CountRun(context.Context, string, int) (time.Duration, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.counted++
	if f.overLimit {
		return 40 * time.Minute, nil
	}
	return 0, f.limitErr
}

func (f *fake) State(context.Context, string) (domain.RunStatus, time.Time, error) {
	if f.state == "GONE" {
		return "", time.Time{}, domain.ErrNotFound
	}
	return f.state, later, nil
}

func (f *fake) Finish(_ context.Context, id string, _ int, status domain.RunStatus, _ int, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.saveErr == nil {
		f.saved[id] = status
	}
	return f.saveErr
}

func (f *fake) Retry(_ context.Context, id string, _ int, _ time.Duration, _ int, _ string) (domain.RunStatus, time.Time, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	status := domain.RunRetrying
	if f.stopped {
		status = domain.RunSkipped
	}
	if f.saveErr == nil {
		f.saved[id] = status
	}
	return status, later, f.saveErr
}

func (f *fake) Read(context.Context) ([]queue.Message, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.messages) == 0 {
		time.Sleep(time.Millisecond)
		return nil, nil
	}
	n := min(10, len(f.messages))
	out := f.messages[:n]
	f.messages = f.messages[n:]
	return out, nil
}

func (f *fake) Reclaim(context.Context) ([]queue.Message, error) { return nil, nil }

func (f *fake) Ack(_ context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.acked = append(f.acked, id)
	return nil
}

func (f *fake) RetryAt(_ context.Context, id string, at time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.retries[id] = at
	return nil
}

func (f *fake) Bury(_ context.Context, ids []string) error {
	f.buried = append(f.buried, ids...)
	return nil
}

func (f *fake) Call(ctx context.Context, _ domain.Run, _ int, _ domain.HTTPTarget, _ string) executor.Result {
	f.mu.Lock()
	f.calling++
	f.mostCalling = max(f.mostCalling, f.calling)
	f.mu.Unlock()

	result := f.result
	select {
	case <-time.After(f.callTime):
	case <-ctx.Done():
		result = executor.Result{Outcome: executor.Temporary, Error: "cut off"}
	}

	f.mu.Lock()
	f.calling--
	f.mu.Unlock()
	return result
}

func TestHandle(t *testing.T) {
	temporary := executor.Result{Outcome: executor.Temporary}
	cases := []struct {
		name      string
		setup     func(*fake)
		wantSaved domain.RunStatus
		wantAck   bool
		wantRetry bool
	}{
		{"success", func(*fake) {}, domain.RunSucceeded, true, false},
		{"permanent failure", func(f *fake) { f.result.Outcome = executor.Permanent }, domain.RunFailed, true, false},
		{"temporary failure", func(f *fake) { f.result = temporary }, domain.RunRetrying, true, true},
		{"job paused during the call", func(f *fake) { f.result = temporary; f.stopped = true }, domain.RunSkipped, true, false},
		{"result can't be saved", func(f *fake) { f.saveErr = errors.New("database down") }, "", false, false},
		{"retry can't be saved", func(f *fake) { f.result = temporary; f.saveErr = errors.New("database down") }, "", false, false},

		{"settings can't be loaded", func(f *fake) { f.settingsErr = errors.New("database down") }, "", false, false},
		{"history is down", func(f *fake) { f.historyErr = errors.New("mongodb down") }, domain.RunSucceeded, true, false},
		{"overlap allowed", func(f *fake) { f.overlap = domain.OverlapAllow; f.leased = true }, domain.RunSucceeded, true, false},
		{"skip, job is free", func(f *fake) { f.overlap = domain.OverlapSkip }, domain.RunSucceeded, true, false},
		{"skip, job is busy", func(f *fake) { f.overlap = domain.OverlapSkip; f.leased = true }, domain.RunSkipped, true, false},
		{"skip, job is busy, but this is a retry", func(f *fake) { f.overlap = domain.OverlapSkip; f.leased = true; f.attempt = 2 }, domain.RunRetrying, true, true},
		{"queue, job is busy", func(f *fake) { f.overlap = domain.OverlapQueue; f.leased = true }, domain.RunRetrying, true, true},
		{"can't check for overlap", func(f *fake) { f.overlap = domain.OverlapSkip; f.leaseErr = errors.New("valkey down") }, domain.RunRetrying, true, true},

		{"already finished", func(f *fake) { f.state = domain.RunSucceeded }, "", true, false},
		{"skipped", func(f *fake) { f.state = domain.RunSkipped }, "", true, false},
		{"run no longer exists", func(f *fake) { f.state = "GONE" }, "", true, false},
		{"another worker is on it", func(f *fake) { f.state = domain.RunRunning }, "", false, false},
		{"retry not due yet", func(f *fake) { f.state = domain.RunRetrying }, "", true, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFake(0)
			tc.setup(f)
			New(f, f, f, f, f, f, f, 1, 1000).handle(context.Background(), queue.Message{ID: "m", RunID: "r"})

			if f.saved["r"] != tc.wantSaved {
				t.Errorf("saved %q, want %q", f.saved["r"], tc.wantSaved)
			}
			if got := len(f.acked) == 1; got != tc.wantAck {
				t.Errorf("acked = %v, want %v", got, tc.wantAck)
			}
			if called := f.mostCalling > 0; called != (f.recorded == 1) {
				t.Errorf("called = %v, but %d attempts in the history", called, f.recorded)
			}
			if f.holding != 0 {
				t.Error("the lease was not released")
			}
			if got := f.retries["r"].Equal(later); got != tc.wantRetry {
				t.Errorf("in retry set = %v, want %v", got, tc.wantRetry)
			}
		})
	}
}

func TestLimits(t *testing.T) {
	down := errors.New("valkey down")
	cases := []struct {
		name               string
		setup              func(*fake)
		wantCall           bool
		minDelay, maxDelay time.Duration
		wantCounted        int
	}{
		{"free", func(*fake) {}, true, 0, 0, 1},
		{"server is busy", func(f *fake) { f.hostBusy = true }, false, 2 * time.Second, 3 * time.Second, 0},
		{"can't check the server's limit", func(f *fake) { f.limitErr = down }, false, 2 * time.Second, 3 * time.Second, 0},
		{"over the hourly limit", func(f *fake) { f.overLimit = true }, false, 40 * time.Minute, 40 * time.Minute, 1},
		{"a retry is not counted", func(f *fake) { f.overLimit = true; f.attempt = 2 }, true, 0, 0, 0},
		{"a skipped run is not counted", func(f *fake) { f.leased = true }, false, 0, 0, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFake(0)
			f.overlap = domain.OverlapSkip
			tc.setup(f)
			w := New(f, f, f, f, f, f, f, 1, 1000)
			w.handle(context.Background(), queue.Message{ID: "m", RunID: "r"})
			if called := f.mostCalling == 1; called != tc.wantCall {
				t.Errorf("called = %v, want %v", called, tc.wantCall)
			}
			if f.delay < tc.minDelay || f.delay > tc.maxDelay {
				t.Errorf("delay = %v, want %v to %v", f.delay, tc.minDelay, tc.maxDelay)
			}
			if f.counted != tc.wantCounted {
				t.Errorf("counted %d times, want %d", f.counted, tc.wantCounted)
			}
			if f.holding != 0 || len(w.hosts.hosts) != 0 || len(f.acked) != 1 {
				t.Errorf("left behind: %d leases, %d server places; %d acks", f.holding, len(w.hosts.hosts), len(f.acked))
			}
		})
	}
}

func TestNextStatus(t *testing.T) {
	policy := domain.RetryPolicy{MaxAttempts: 3, BaseDelay: 10 * time.Second, MaxDelay: time.Minute}
	longest := func(n int64) int64 { return n - 1 }

	cases := []struct {
		name       string
		outcome    executor.Outcome
		retryAfter time.Duration
		attempt    int
		want       domain.RunStatus
		wantDelay  time.Duration
	}{
		{"success", executor.Success, 0, 1, domain.RunSucceeded, 0},
		{"permanent", executor.Permanent, 0, 1, domain.RunFailed, 0},
		{"first failure", executor.Temporary, 0, 1, domain.RunRetrying, 10 * time.Second},
		{"second failure waits longer", executor.Temporary, 0, 2, domain.RunRetrying, 20 * time.Second},
		{"attempts used up", executor.Temporary, 0, 3, domain.RunDead, 0},
		{"server asks for longer", executor.Temporary, 45 * time.Second, 1, domain.RunRetrying, 45 * time.Second},
		{"server asks for less", executor.Temporary, time.Second, 1, domain.RunRetrying, 10 * time.Second},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			result := executor.Result{Outcome: tc.outcome, RetryAfter: tc.retryAfter}
			got, delay := nextStatus(result, policy, tc.attempt, longest)
			if got != tc.want || delay != tc.wantDelay {
				t.Errorf("got (%s, %v), want (%s, %v)", got, delay, tc.want, tc.wantDelay)
			}
		})
	}
}

func TestDeadRunIsBuried(t *testing.T) {
	f := newFake(0)
	f.result = executor.Result{Outcome: executor.Temporary}
	task := domain.Task{Run: domain.Run{ID: "r", Status: domain.RunRunning}, Attempt: 3,
		CallSettings: domain.CallSettings{Retry: domain.RetryPolicy{MaxAttempts: 3}}}
	if err := New(f, f, f, f, f, f, f, 1, 1000).execute(context.Background(), task); err != nil {
		t.Fatal(err)
	}
	if f.saved["r"] != domain.RunDead || len(f.buried) != 1 {
		t.Errorf("saved %s, buried %v", f.saved["r"], f.buried)
	}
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

func TestPoolStaysWithinTheLimit(t *testing.T) {
	f := newFake(200)
	f.callTime = 10 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go New(f, f, f, f, f, f, f, 20, 1000).Run(ctx)

	waitFor(t, "all messages", func() bool { f.mu.Lock(); defer f.mu.Unlock(); return len(f.acked) == 200 })
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.mostCalling != 20 {
		t.Errorf("most calls at once = %d, want 20", f.mostCalling)
	}
}

func TestBusyHostPostponesRuns(t *testing.T) {
	f := newFake(30)
	f.sameHost = true
	f.callTime = 200 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go New(f, f, f, f, f, f, f, 20, 1000).Run(ctx)

	waitFor(t, "all messages", func() bool { f.mu.Lock(); defer f.mu.Unlock(); return len(f.acked) == 30 })
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.mostCalling != 5 {
		t.Errorf("most calls at once to one host = %d, want 5", f.mostCalling)
	}
	called := 0
	for id, status := range f.saved {
		if status == domain.RunSucceeded {
			called++
		} else if !f.retries[id].Equal(later) {
			t.Errorf("run %s was neither called nor put in the retry set", id)
		}
	}
	if called < 5 || called+len(f.retries) != 30 {
		t.Errorf("%d called and %d postponed, want 30 together", called, len(f.retries))
	}
}

func TestShutdownLetsCallsFinish(t *testing.T) {
	f := newFake(5)
	f.callTime = 300 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() {
		New(f, f, f, f, f, f, f, 20, 1000).Run(ctx)
		close(stopped)
	}()

	waitFor(t, "calls to start", func() bool { f.mu.Lock(); defer f.mu.Unlock(); return f.calling == 5 })
	cancel()
	<-stopped
	for id, status := range f.saved {
		if status != domain.RunSucceeded {
			t.Errorf("run %s = %s, shutdown cut it off", id, status)
		}
	}
	if len(f.acked) != 5 {
		t.Errorf("%d messages acked, want 5", len(f.acked))
	}
}

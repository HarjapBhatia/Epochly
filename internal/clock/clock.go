package clock

import (
	"sync"
	"time"
)

type Clock interface {
	Now() time.Time
}

// the main clock
type RealClock struct{}

func (RealClock) Now() time.Time {
	return time.Now().UTC()
}

// clock for test
type FakeClock struct {
	mu sync.RWMutex
	t  time.Time
}

func NewFakeClock(t time.Time) *FakeClock {
	return &FakeClock{t: t}
}

func (f *FakeClock) Now() time.Time {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.t
}

func (f *FakeClock) Set(x time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.t = x
}

func (f *FakeClock) Advance(d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.t = f.t.Add(d)
}

package worker

import (
	"net/url"
	"strings"
	"sync"
)

const (
	maxPerHost     = 5  // calls at the same time, per worker
	callsPerSecond = 10 // of all workers together, and also how many may start at once
)

// hostOf names the server a URL belongs to. All its ports count as one server.
func hostOf(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil {
		return ""
	}
	return strings.ToLower(u.Hostname())
}

// HostLimit keeps one worker from making too many calls to the same server at the same time.
type HostLimit struct {
	mu    sync.Mutex
	hosts map[string]chan struct{} // one entry in the channel per call in progress
}

func NewHostLimit() *HostLimit {
	return &HostLimit{hosts: map[string]chan struct{}{}}
}

// TryAcquire never waits: a slow server must not hold up runs for other servers.
// When ok is true, call release after the call.
func (l *HostLimit) TryAcquire(host string) (release func(), ok bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	permits := l.hosts[host]
	if permits == nil {
		permits = make(chan struct{}, maxPerHost)
		l.hosts[host] = permits
	}
	select {
	case permits <- struct{}{}:
	default:
		return nil, false
	}

	return func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		<-permits
		if len(permits) == 0 {
			delete(l.hosts, host) // or the map would grow with every host ever called
		}
	}, true
}

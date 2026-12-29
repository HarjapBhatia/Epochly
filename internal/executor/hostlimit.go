package executor

import (
	"net/url"
	"strings"
	"sync"
)

const maxPerHost = 5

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
func (l *HostLimit) TryAcquire(rawURL string) (release func(), ok bool) {
	var host string
	if u, err := url.Parse(rawURL); err == nil {
		host = strings.ToLower(u.Hostname())
	}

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

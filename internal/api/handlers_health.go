package api

import (
	"context"
	"log/slog"
	"net/http"
	"time"
)

// Check reports whether something this server needs can be reached.
type Check struct {
	Name string
	Ping func(context.Context) error
}

func healthz(w http.ResponseWriter, _ *http.Request) {
	w.Write([]byte("ok"))
}

// readyz tells whether this server can do all of its work; healthz only that it is running.
//
// It also fails when Valkey is down, although requests still work then. Nothing acts on it yet. A load balancer that
// does would take away every API server at once in that case, so decide first whether Valkey should count.
func (s *server) readyz(w http.ResponseWriter, r *http.Request) {
	for _, check := range s.checks {
		ctx, cancel := context.WithTimeout(r.Context(), time.Second)
		err := check.Ping(ctx)
		cancel()
		if err != nil {
			slog.Warn("not ready", "check", check.Name, "error", err)
			writeError(w, http.StatusServiceUnavailable, "not_ready", check.Name+" can't be reached")
			return
		}
	}
	healthz(w, r)
}

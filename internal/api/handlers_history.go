package api

import (
	"fmt"
	"net/http"
	"time"
)

// Both handlers ask only for the caller's own attempts, so someone else's id gives an empty list.

func (s *server) jobAttempts(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		fail(w, r, err)
		return
	}
	limit, err := pageSize(r)
	if err != nil {
		fail(w, r, err)
		return
	}
	var before time.Time
	if text := r.URL.Query().Get("before"); text != "" {
		if before, err = time.Parse(time.RFC3339, text); err != nil {
			fail(w, r, fmt.Errorf("%w: before must be a time like 2026-12-30T09:00:00Z", errBadRequest))
			return
		}
	}

	attempts, err := s.history.JobAttempts(r.Context(), userID(r), id, before, limit)
	if err != nil {
		fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"attempts": attempts})
}

func (s *server) runAttempts(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		fail(w, r, err)
		return
	}
	attempts, err := s.history.RunAttempts(r.Context(), userID(r), id)
	if err != nil {
		fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"attempts": attempts})
}

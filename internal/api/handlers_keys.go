package api

import (
	"net/http"

	"epochly/internal/auth"
)

func (s *server) createKey(w http.ResponseWriter, r *http.Request) {
	saved, key, err := s.keys.Create(r.Context(), userID(r))
	if err != nil {
		fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, struct {
		auth.Key
		Secret string `json:"key"` // only here: we can't show it again
	}{saved, key})
}

func (s *server) listKeys(w http.ResponseWriter, r *http.Request) {
	keys, err := s.keys.List(r.Context(), userID(r))
	if err != nil {
		fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"api_keys": keys})
}

func (s *server) revokeKey(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err == nil {
		err = s.keys.Revoke(r.Context(), userID(r), id)
	}
	if err != nil {
		fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

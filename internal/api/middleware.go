package api

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"net/http"
	"strings"
)

// the user seeded by the first migration; stage 14 looks up the key's real owner
const devUserID = "00000000-0000-0000-0000-000000000001"

type userIDKey struct{}

func requireKey(apiKey string, next http.Handler) http.Handler {
	want := sha256.Sum256([]byte(apiKey))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		got := sha256.Sum256([]byte(key))
		// constant time: a normal == would leak how much of the key was right
		if !ok || subtle.ConstantTimeCompare(got[:], want[:]) != 1 {
			writeError(w, http.StatusUnauthorized, "unauthorized", "missing or invalid API key")
			return
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), userIDKey{}, devUserID)))
	})
}

func userID(r *http.Request) string {
	return r.Context().Value(userIDKey{}).(string)
}

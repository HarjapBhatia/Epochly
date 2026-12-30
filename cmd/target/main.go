// target plays a user's server, for local testing only. It writes every request to target-log.jsonl.
package main

import (
	"encoding/json"
	"io"
	"log"
	"math/rand/v2"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"
	_ "time/tzdata" // zone names must work in an image without zone files
)

type entry struct {
	TS      time.Time `json:"ts"`
	Path    string    `json:"path"`
	RunID   string    `json:"run_id"`
	Attempt int       `json:"attempt"`
}

func main() {
	file, err := os.OpenFile("target-log.jsonl", os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		log.Fatal(err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/ok", func(http.ResponseWriter, *http.Request) {})
	mux.HandleFunc("/slow", func(_ http.ResponseWriter, r *http.Request) {
		ms, _ := strconv.Atoi(r.URL.Query().Get("ms"))
		select {
		case <-time.After(time.Duration(ms) * time.Millisecond):
		case <-r.Context().Done(): // the caller gave up
		}
	})
	mux.HandleFunc("/fail", func(w http.ResponseWriter, r *http.Request) {
		rate, _ := strconv.ParseFloat(r.URL.Query().Get("rate"), 64)
		if rand.Float64() < rate {
			w.WriteHeader(http.StatusInternalServerError)
		}
	})
	mux.HandleFunc("/flaky", func(w http.ResponseWriter, r *http.Request) {
		if attempt(r) <= 2 {
			w.WriteHeader(http.StatusInternalServerError)
		}
	})
	mux.HandleFunc("/ratelimit", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", "5")
		w.WriteHeader(http.StatusTooManyRequests)
	})

	log.Print("target listening on :9000")
	log.Fatal(http.ListenAndServe(":9000", logged(io.MultiWriter(os.Stdout, file), mux)))
}

func logged(out io.Writer, next http.Handler) http.Handler {
	var mu sync.Mutex
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		err := json.NewEncoder(out).Encode(entry{time.Now().UTC(), r.URL.RequestURI(), r.Header.Get("Epochly-Run-Id"), attempt(r)})
		mu.Unlock()
		if err != nil {
			log.Print("write log: ", err)
		}
		next.ServeHTTP(w, r)
	})
}

func attempt(r *http.Request) int {
	n, _ := strconv.Atoi(r.Header.Get("Epochly-Attempt"))
	return n
}

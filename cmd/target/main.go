// target plays a user's server, for local testing only. It writes every request to target-log.jsonl.
package main

import (
	"context"
	"crypto/hmac"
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

	"github.com/jackc/pgx/v5/pgxpool"

	"epochly/internal/executor"
)

type entry struct {
	TS      time.Time `json:"ts"`
	Path    string    `json:"path"`
	RunID   string    `json:"run_id"`
	Attempt int       `json:"attempt"`

	Signature string `json:"signature"` // valid, invalid, or unknown when the job's secret can't be found
}

func main() {
	file, err := os.OpenFile("target-log.jsonl", os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		log.Fatal(err)
	}

	// A real user's server knows its own secrets. This one plays every user's server, so it looks them up.
	var db *pgxpool.Pool
	if url := os.Getenv("DATABASE_URL"); url != "" {
		cfg, err := pgxpool.ParseConfig(url)
		if err != nil {
			log.Fatal("database config: ", err)
		}
		cfg.MaxConns = 2
		if db, err = pgxpool.NewWithConfig(context.Background(), cfg); err != nil {
			log.Fatal(err)
		}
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
	log.Fatal(http.ListenAndServe(":9000", logged(io.MultiWriter(os.Stdout, file), db, mux)))
}

func logged(out io.Writer, db *pgxpool.Pool, next http.Handler) http.Handler {
	var mu sync.Mutex
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		e := entry{time.Now().UTC(), r.URL.RequestURI(), r.Header.Get("Epochly-Run-Id"), attempt(r), verify(db, r)}
		mu.Lock()
		err := json.NewEncoder(out).Encode(e)
		mu.Unlock()
		if err != nil {
			log.Print("write log: ", err)
		}
		next.ServeHTTP(w, r)
	})
}

// verify is what every receiver should do.
func verify(db *pgxpool.Pool, r *http.Request) string {
	body, err := io.ReadAll(r.Body)
	if db == nil || err != nil {
		return "unknown"
	}
	runID, timestamp := r.Header.Get("Epochly-Run-Id"), r.Header.Get("Epochly-Timestamp")
	ctx, cancel := context.WithTimeout(r.Context(), time.Second)
	defer cancel()
	var secret string
	if err := db.QueryRow(ctx, `SELECT signing_secret FROM jobs JOIN runs ON runs.job_id = jobs.id
		WHERE runs.id::text = $1`, runID).Scan(&secret); err != nil {
		return "unknown"
	}

	seconds, _ := strconv.ParseInt(timestamp, 10, 64)
	tooOld := time.Since(time.Unix(seconds, 0)).Abs() > 5*time.Minute
	want := executor.Sign(secret, runID, timestamp, string(body))
	if tooOld || !hmac.Equal([]byte(want), []byte(r.Header.Get("Epochly-Signature"))) {
		return "invalid"
	}
	return "valid"
}

func attempt(r *http.Request) int {
	n, _ := strconv.Atoi(r.Header.Get("Epochly-Attempt"))
	return n
}

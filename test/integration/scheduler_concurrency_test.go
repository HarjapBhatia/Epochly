//go:build integration

// Package integration tests against real databases. Docker must be running: make test-int
package integration

import (
	"context"
	"database/sql"
	"os"
	"sync"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pressly/goose/v3"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"

	"epochly/internal/store/postgres"
)

// startPostgres returns the address of an empty, migrated database that is removed after the test.
func startPostgres(t *testing.T) string {
	t.Helper()
	ctx := t.Context()
	container, err := tcpostgres.Run(ctx, "postgres:17", tcpostgres.BasicWaitStrategies(),
		testcontainers.WithTmpfs(map[string]string{"/var/lib/postgresql/data": ""})) // in memory: faster
	testcontainers.CleanupContainer(t, container)
	if err != nil {
		t.Fatalf("start postgres: %v", err)
	}
	dsn, err := container.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}

	conn, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	migrations, err := goose.NewProvider(goose.DialectPostgres, conn, os.DirFS("../../migrations"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := migrations.Up(ctx); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	return dsn
}

func connect(t *testing.T, dsn string) *pgxpool.Pool {
	t.Helper()
	pool, err := pgxpool.New(t.Context(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func TestThreeSchedulersNeverDoubleFire(t *testing.T) {
	const jobs, schedulers, batch = 10_000, 3, 500
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	dsn := startPostgres(t)
	pool := connect(t, dsn)

	// daily jobs, so none can become due a second time while the test runs
	if _, err := pool.Exec(ctx, `
		INSERT INTO jobs (id, user_id, name, schedule_kind, schedule_text, target_method, target_url, timeout_ms,
			retry_max_attempts, retry_base_ms, retry_max_ms, overlap_policy, missed_policy, created_at, next_run_at)
		SELECT gen_random_uuid(), '00000000-0000-0000-0000-000000000001', 'job', 'interval', '24h', 'GET',
			'http://localhost/', 1000, 1, 1, 1, 'skip', 'skip',
			now() - interval '24 hours 1 second', now() - interval '1 second'
		FROM generate_series(1, $1)`, jobs); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	claimed := make([]int, schedulers)
	sent := map[string]int{} // run id -> how often it was sent to the workers
	send := func(_ context.Context, ids []string) error {
		mu.Lock()
		defer mu.Unlock()
		for _, id := range ids {
			sent[id]++
		}
		return nil
	}

	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range schedulers {
		own := connect(t, dsn) // like a separate process
		repo := postgres.NewRunRepo(own)
		wg.Go(func() {
			<-start
			// one empty batch is not the end: another scheduler may still hold the last jobs
			for left := 1; left > 0; {
				n, err := repo.ClaimDue(ctx, batch)
				if err != nil {
					t.Errorf("scheduler %d: claim: %v", i, err)
					return
				}
				claimed[i] += n
				if _, err := repo.QueueNew(ctx, batch, send); err != nil {
					t.Errorf("scheduler %d: queue: %v", i, err)
					return
				}
				if err := own.QueryRow(ctx, `SELECT
						(SELECT count(*) FROM jobs WHERE status = 'active' AND next_run_at <= now()) +
						(SELECT count(*) FROM runs WHERE status = 'SCHEDULED')`).Scan(&left); err != nil {
					t.Errorf("scheduler %d: count: %v", i, err)
					return
				}
			}
		})
	}
	close(start)
	wg.Wait()

	total := 0
	for i, n := range claimed {
		total += n
		if n == 0 {
			t.Errorf("scheduler %d claimed nothing, so the schedulers did not really compete", i)
		}
	}
	t.Logf("claimed by each scheduler: %v", claimed)
	if total != jobs {
		t.Errorf("schedulers claimed %d jobs together, want %d", total, jobs)
	}

	var runs, slots, stillDue int
	if err := pool.QueryRow(ctx, `SELECT count(*), count(DISTINCT (job_id, scheduled_for)),
		(SELECT count(*) FROM jobs WHERE next_run_at IS NULL OR next_run_at <= now()) FROM runs`).Scan(&runs, &slots, &stillDue); err != nil {
		t.Fatal(err)
	}
	if runs != jobs || slots != jobs {
		t.Errorf("%d runs for %d different slots, want %d of both", runs, slots, jobs)
	}
	if stillDue != 0 {
		t.Errorf("%d jobs have no next run in the future", stillDue)
	}
	if len(sent) != jobs {
		t.Errorf("%d runs sent to the workers, want %d", len(sent), jobs)
	}
	for id, n := range sent {
		if n != 1 {
			t.Errorf("run %s sent %d times", id, n)
		}
	}
}

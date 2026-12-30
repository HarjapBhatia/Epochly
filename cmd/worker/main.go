package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	_ "time/tzdata" // zone names must work in an image without zone files

	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/sync/errgroup"

	"epochly/internal/cache"
	"epochly/internal/config"
	"epochly/internal/executor"
	"epochly/internal/history"
	"epochly/internal/lock"
	"epochly/internal/queue"
	"epochly/internal/ratelimit"
	"epochly/internal/store/postgres"
	"epochly/internal/worker"
)

func main() {
	if err := run(); err != nil {
		slog.Error("worker stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	if cfg.ValkeyAddr == "" {
		return errors.New("VALKEY_ADDR is required")
	}
	if cfg.MongoURI == "" {
		return errors.New("MONGO_URI is required")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		return fmt.Errorf("database config: %w", err)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		return fmt.Errorf("database ping: %w", err)
	}

	client, err := queue.Connect(cfg.ValkeyAddr)
	if err != nil {
		return err
	}
	defer client.Close()
	q, err := queue.New(ctx, client)
	if err != nil {
		return err
	}

	attempts, err := history.New(cfg.MongoURI)
	if err != nil {
		return err
	}
	defer attempts.Close()

	jobs := cache.NewJobs(client, postgres.NewJobRepo(pool).CallSettings)

	slog.Info("worker running", "concurrency", cfg.WorkerConcurrency)
	group, ctx := errgroup.WithContext(ctx)
	group.Go(func() error {
		jobs.LogStats(ctx)
		return nil
	})
	group.Go(func() error {
		attempts.KeepIndexes(ctx)
		return nil
	})
	group.Go(func() error {
		worker.New(postgres.NewRunRepo(pool), jobs, q, lock.New(client), executor.NewHTTP(executor.NewGuard(cfg.AllowedInternalTargets)), attempts, ratelimit.New(client),
			cfg.WorkerConcurrency, cfg.RunsPerHour).Run(ctx)
		return nil
	})
	err = group.Wait()
	slog.Info("worker stopped")
	return err
}

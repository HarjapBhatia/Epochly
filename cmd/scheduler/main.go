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

	"epochly/internal/config"
	"epochly/internal/queue"
	"epochly/internal/scheduler"
	"epochly/internal/store/postgres"
)

func main() {
	if err := run(); err != nil {
		slog.Error("scheduler stopped", "error", err)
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

	slog.Info("scheduler running")
	group, ctx := errgroup.WithContext(ctx)
	group.Go(func() error {
		scheduler.New(postgres.NewRunRepo(pool), q).Run(ctx)
		return nil
	})
	err = group.Wait()
	slog.Info("scheduler stopped")
	return err
}

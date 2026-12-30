package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
	_ "time/tzdata" // zone names must work in an image without zone files

	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/sync/errgroup"

	"epochly/internal/api"
	"epochly/internal/cache"
	"epochly/internal/clock"
	"epochly/internal/config"
	"epochly/internal/history"
	"epochly/internal/queue"
	"epochly/internal/ratelimit"
	"epochly/internal/store/postgres"
)

func main() {
	if err := run(); err != nil {
		slog.Error("api stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	if cfg.DevAPIKey == "" {
		return errors.New("DEV_API_KEY is required")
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
	jobs := cache.NewJobRepo(postgres.NewJobRepo(pool), client)
	attempts, err := history.New(cfg.MongoURI)
	if err != nil {
		return err
	}
	defer attempts.Close()

	srv := &http.Server{
		Addr: cfg.HTTPAddr,
		Handler: api.NewHandler(jobs, postgres.NewRunRepo(pool), attempts, ratelimit.New(client), clock.RealClock{}, cfg.DevAPIKey,
			api.Check{Name: "postgres", Ping: pool.Ping},
			api.Check{Name: "valkey", Ping: func(ctx context.Context) error {
				return client.Do(ctx, client.B().Ping().Build()).Error()
			}}),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
	}

	// if one part fails, for example because the port is in use, ctx is cancelled and the other stops too
	group, ctx := errgroup.WithContext(ctx)
	group.Go(func() error {
		slog.Info("api listening", "addr", cfg.HTTPAddr)
		if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	})
	group.Go(func() error {
		<-ctx.Done()
		slog.Info("shutting down")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return srv.Shutdown(shutdownCtx)
	})
	return group.Wait()
}

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/mail"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
	_ "time/tzdata" // zone names must work in an image without zone files

	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/sync/errgroup"

	"epochly/internal/api"
	"epochly/internal/cache"
	"epochly/internal/clock"
	"epochly/internal/config"
	"epochly/internal/executor"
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

	if len(os.Args) > 1 {
		return command(ctx, postgres.NewKeyRepo(pool), os.Args[1:])
	}

	client, err := queue.Connect(cfg.ValkeyAddr)
	if err != nil {
		return err
	}
	defer client.Close()
	repo := postgres.NewJobRepo(pool)
	var router *postgres.Router
	if cfg.ReplicaURL != "" {
		replica, err := pgxpool.New(ctx, cfg.ReplicaURL) // does not connect yet: the API works without it
		if err != nil {
			return fmt.Errorf("replica config: %w", err)
		}
		defer replica.Close()
		router = postgres.NewRouter(replica, client)
		repo = repo.WithReplica(router)
	}
	jobs := cache.NewJobRepo(repo, client)
	keys := cache.NewKeyRepo(postgres.NewKeyRepo(pool), client)
	attempts, err := history.New(cfg.MongoURI)
	if err != nil {
		return err
	}
	defer attempts.Close()

	srv := &http.Server{
		Addr: cfg.HTTPAddr,
		Handler: api.NewHandler(jobs, postgres.NewRunRepo(pool), attempts, keys, ratelimit.New(client),
			executor.NewGuard(cfg.AllowedInternalTargets).CheckURL, clock.RealClock{},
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
	group.Go(func() error {
		keys.LogStats(ctx)
		return nil
	})
	if router != nil {
		group.Go(func() error {
			router.Watch(ctx)
			return nil
		})
	}
	return group.Wait()
}

// command handles "api create-key EMAIL". It is how a user gets their first key; with that one they can make more.
func command(ctx context.Context, keys *postgres.KeyRepo, args []string) error {
	if len(args) != 2 || args[0] != "create-key" {
		return errors.New("usage: api [create-key EMAIL]")
	}
	email, err := mail.ParseAddress(args[1])
	if err != nil {
		return fmt.Errorf("email: %w", err)
	}
	userID, err := keys.SaveUser(ctx, strings.ToLower(email.Address))
	if err != nil {
		return err
	}
	_, key, err := keys.Create(ctx, userID)
	if err != nil {
		return err
	}
	fmt.Println(key)
	return nil
}

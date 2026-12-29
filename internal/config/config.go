package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
)

type Config struct {
	HTTPAddr          string
	DatabaseURL       string
	ValkeyAddr        string
	MongoURI          string
	DevAPIKey         string // temporary login until real API keys (stage 14)
	WorkerConcurrency int    // calls one worker makes at the same time
	RunsPerHour       int    // per user, more wait for the next hour
}

// Load reads settings from environment variables.
func Load() (Config, error) {
	cfg := Config{
		HTTPAddr:    os.Getenv("HTTP_ADDR"),
		DatabaseURL: os.Getenv("DATABASE_URL"),
		ValkeyAddr:  os.Getenv("VALKEY_ADDR"),
		MongoURI:    os.Getenv("MONGO_URI"),
		DevAPIKey:   os.Getenv("DEV_API_KEY"),
	}

	if cfg.HTTPAddr == "" {
		cfg.HTTPAddr = ":8080"
	}
	if cfg.DatabaseURL == "" {
		return Config{}, errors.New("DATABASE_URL is required")
	}
	var err error
	if cfg.WorkerConcurrency, err = positive("WORKER_CONCURRENCY", 50); err != nil {
		return Config{}, err
	}
	if cfg.RunsPerHour, err = positive("RUNS_PER_HOUR", 1000); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func positive(name string, fallback int) (int, error) {
	s := os.Getenv(name)
	if s == "" {
		return fallback, nil
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < 1 {
		return 0, fmt.Errorf("%s must be a positive number, got %q", name, s)
	}
	return n, nil
}

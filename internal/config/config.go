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
}

// Load reads settings from environment variables.
func Load() (Config, error) {
	cfg := Config{
		HTTPAddr:          os.Getenv("HTTP_ADDR"),
		DatabaseURL:       os.Getenv("DATABASE_URL"),
		ValkeyAddr:        os.Getenv("VALKEY_ADDR"),
		MongoURI:          os.Getenv("MONGO_URI"),
		DevAPIKey:         os.Getenv("DEV_API_KEY"),
		WorkerConcurrency: 50,
	}

	if cfg.HTTPAddr == "" {
		cfg.HTTPAddr = ":8080"
	}
	if cfg.DatabaseURL == "" {
		return Config{}, errors.New("DATABASE_URL is required")
	}
	if s := os.Getenv("WORKER_CONCURRENCY"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 1 {
			return Config{}, fmt.Errorf("WORKER_CONCURRENCY must be a positive number, got %q", s)
		}
		cfg.WorkerConcurrency = n
	}
	return cfg, nil
}

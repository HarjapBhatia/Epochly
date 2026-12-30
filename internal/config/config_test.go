package config

import "testing"

func TestLoad(t *testing.T) {
	t.Setenv("HTTP_ADDR", "")
	t.Setenv("ALLOWED_INTERNAL_TARGETS", "")
	t.Setenv("DATABASE_URL", "postgres://example")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.HTTPAddr != ":8080" {
		t.Errorf("HTTPAddr = %q, want the default :8080", cfg.HTTPAddr)
	}
	if len(cfg.AllowedInternalTargets) != 0 {
		t.Errorf("AllowedInternalTargets = %q, must be empty by default", cfg.AllowedInternalTargets)
	}
	if cfg.DatabaseURL != "postgres://example" {
		t.Errorf("DatabaseURL = %q", cfg.DatabaseURL)
	}
}

func TestLoadNeedsDatabaseURL(t *testing.T) {
	t.Setenv("DATABASE_URL", "")

	if _, err := Load(); err == nil {
		t.Error("expected an error when DATABASE_URL is missing")
	}
}

func TestLoadNumbers(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://example")
	for value, want := range map[string]int{"": 50, "8": 8, "0": 0, "many": 0} {
		t.Setenv("WORKER_CONCURRENCY", value)
		cfg, err := Load()
		if err == nil && cfg.RunsPerHour != 1000 {
			t.Errorf("RunsPerHour = %d, want the default 1000", cfg.RunsPerHour)
		}
		if cfg.WorkerConcurrency != want || (err != nil) != (want == 0) {
			t.Errorf("%q: got %d, error %v", value, cfg.WorkerConcurrency, err)
		}
	}
}

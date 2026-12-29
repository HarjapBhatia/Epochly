//go:build integration

// Package testenv starts real services in Docker for integration tests.
package testenv

import (
	"strings"
	"testing"

	"github.com/testcontainers/testcontainers-go"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"
	"github.com/valkey-io/valkey-go"
)

// Valkey returns a client for an empty Valkey that is removed after the test.
func Valkey(t *testing.T) valkey.Client {
	t.Helper()
	container, err := tcredis.Run(t.Context(), "valkey/valkey:8.1.13")
	testcontainers.CleanupContainer(t, container)
	if err != nil {
		t.Fatalf("start valkey: %v", err)
	}
	addr, err := container.ConnectionString(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	client, err := valkey.NewClient(valkey.ClientOption{InitAddress: []string{strings.TrimPrefix(addr, "redis://")}, DisableCache: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	return client
}

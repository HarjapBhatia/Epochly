//go:build integration

package lock

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"
	"github.com/valkey-io/valkey-go"
)

func startValkey(t *testing.T) valkey.Client {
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

func TestLease(t *testing.T) {
	client := startValkey(t) // shared: every test uses its own key
	locks := New(client)
	ctx := t.Context()

	acquire := func(t *testing.T, key string, ttl time.Duration) *Lease {
		t.Helper()
		lease, err := locks.Acquire(ctx, key, ttl)
		if err != nil {
			t.Fatal(err)
		}
		return lease
	}

	t.Run("only one of many wins", func(t *testing.T) {
		var wins atomic.Int32
		var wg sync.WaitGroup
		start := make(chan struct{})
		for range 50 {
			wg.Go(func() {
				<-start
				lease, err := locks.Acquire(ctx, "race", time.Minute)
				if err != nil {
					t.Error(err)
				}
				if lease != nil {
					wins.Add(1)
				}
			})
		}
		close(start)
		wg.Wait()
		if wins.Load() != 1 {
			t.Errorf("%d winners, want 1", wins.Load())
		}
	})

	t.Run("an old holder can't touch the new holder's lease", func(t *testing.T) {
		old := acquire(t, "old", 50*time.Millisecond)
		time.Sleep(100 * time.Millisecond) // it expires
		current := acquire(t, "old", time.Minute)
		if current == nil {
			t.Fatal("an expired lease still blocks others")
		}

		if ok, err := old.Renew(ctx); ok || err != nil {
			t.Errorf("old holder renewed: %v, %v", ok, err)
		}
		if err := old.Release(ctx); err != nil {
			t.Error(err)
		}
		if acquire(t, "old", time.Minute) != nil {
			t.Error("the old holder's release deleted the new holder's lease")
		}

		if err := current.Release(ctx); err != nil {
			t.Error(err)
		}
		if acquire(t, "old", time.Minute) == nil {
			t.Error("the key is not free after its holder released it")
		}
	})

	t.Run("hold outlives the ttl, and ends with release", func(t *testing.T) {
		const ttl = 300 * time.Millisecond
		release, ok, err := locks.Hold(ctx, "hold", ttl)
		if !ok || err != nil {
			t.Fatalf("hold: %v, %v", ok, err)
		}
		time.Sleep(3 * ttl)
		if _, ok, _ := locks.Hold(ctx, "hold", ttl); ok {
			t.Error("the lease was not renewed")
		}
		release()
		if n, err := client.Do(ctx, client.B().Exists().Key("hold").Build()).AsInt64(); n != 0 || err != nil {
			t.Errorf("the key still exists after release: %d, %v", n, err)
		}
	})

	t.Run("valkey unreachable", func(t *testing.T) {
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		if _, ok, err := locks.Hold(cancelled, "down", time.Minute); ok || err == nil {
			t.Errorf("got ok=%v, error %v; want an error", ok, err)
		}
	})
}

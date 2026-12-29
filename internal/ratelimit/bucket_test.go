//go:build integration

package ratelimit

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"epochly/internal/testenv"
)

func TestLimiter(t *testing.T) {
	client := testenv.Valkey(t) // shared: every test uses its own keys
	ctx := t.Context()
	take := func(t *testing.T, key string, capacity int, perSecond float64) Decision {
		t.Helper()
		d, err := New(client).Take(ctx, key, capacity, perSecond)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}

	t.Run("servers share one bucket", func(t *testing.T) {
		var allowed atomic.Int32
		var wg sync.WaitGroup
		for range 3 {
			server := New(client)
			for range 100 {
				wg.Go(func() {
					// refills too slowly to matter here
					if d, err := server.Take(ctx, "shared", 20, 0.001); err != nil {
						t.Error(err)
					} else if d.Allowed {
						allowed.Add(1)
					}
				})
			}
		}
		wg.Wait()
		if allowed.Load() != 20 {
			t.Errorf("%d of 300 allowed, want 20", allowed.Load())
		}
	})

	t.Run("denied, then allowed after the wait", func(t *testing.T) {
		if d := take(t, "wait", 2, 5); !d.Allowed || d.Remaining != 1 {
			t.Errorf("first: %+v", d)
		}
		take(t, "wait", 2, 5)
		d := take(t, "wait", 2, 5)
		if d.Allowed || d.RetryAfter <= 0 || d.RetryAfter > 200*time.Millisecond {
			t.Fatalf("third: %+v, want denied for up to 200 ms", d)
		}
		time.Sleep(d.RetryAfter + 2*time.Millisecond)
		if d := take(t, "wait", 2, 5); !d.Allowed {
			t.Errorf("after the wait: %+v", d)
		}
	})

	t.Run("a long pause fills the bucket, not more", func(t *testing.T) {
		take(t, "pause", 3, 0.01)
		longAgo := fmt.Sprint(time.Now().Add(-24 * time.Hour).UnixMilli())
		client.Do(ctx, client.B().Hset().Key("rl:pause").FieldValue().FieldValue("updated", longAgo).Build())
		if d := take(t, "pause", 3, 0.01); !d.Allowed || d.Remaining != 2 {
			t.Errorf("got %+v, want allowed with 2 left", d)
		}
	})

	t.Run("unused buckets disappear", func(t *testing.T) {
		take(t, "ttl", 20, 100.0/60)
		ms, err := client.Do(ctx, client.B().Pttl().Key("rl:ttl").Build()).AsInt64()
		if err != nil || ms < 23_000 || ms > 24_000 {
			t.Errorf("ttl %d ms, %v; want 24 s", ms, err)
		}
	})

	t.Run("runs per hour", func(t *testing.T) {
		if time.Until(time.Now().Truncate(time.Hour).Add(time.Hour)) < 5*time.Second {
			time.Sleep(6 * time.Second) // or the hour could end during the test
		}
		l := New(client)
		for i := range 5 {
			wait, err := l.CountRun(ctx, "user-1", 3)
			if err != nil {
				t.Fatal(err)
			}
			left := time.Until(time.Now().Truncate(time.Hour).Add(time.Hour))
			if i < 3 && wait != 0 {
				t.Errorf("run %d has to wait %v", i+1, wait)
			}
			if i >= 3 && (wait-left).Abs() > 3*time.Second {
				t.Errorf("run %d waits %v, want %v, until the hour ends", i+1, wait, left)
			}
		}
		if wait, err := l.CountRun(ctx, "user-2", 3); wait != 0 || err != nil {
			t.Errorf("another user: wait %v, %v", wait, err)
		}
	})

	t.Run("valkey down", func(t *testing.T) { // last: it closes the shared client
		client.Close()
		if _, err := New(client).Take(ctx, "down", 1, 1); err == nil {
			t.Error("Take hid the error")
		}
		if _, err := New(client).CountRun(ctx, "down", 1); err == nil {
			t.Error("CountRun hid the error")
		}
	})
}

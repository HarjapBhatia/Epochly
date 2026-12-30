//go:build integration

package cache

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"epochly/internal/auth"
	"epochly/internal/domain"
	"epochly/internal/testenv"
)

func TestCache(t *testing.T) {
	client := testenv.Valkey(t) // shared: every test uses its own keys
	ctx := t.Context()
	ttl := func(key string) time.Duration {
		ms, err := client.Do(ctx, client.B().Pttl().Key(key).Build()).AsInt64()
		if err != nil {
			t.Fatal(err)
		}
		return time.Duration(ms) * time.Millisecond
	}

	// db plays Postgres
	var mu sync.Mutex
	db := domain.CallSettings{
		UserID: "user-1", Version: 1, Overlap: domain.OverlapQueue,
		Target: domain.HTTPTarget{Method: "POST", URL: "http://a/", Body: "é\"\n", Headers: map[string]string{"A": "1"}, Timeout: 1500 * time.Millisecond},
		Retry:  domain.RetryPolicy{MaxAttempts: 3, BaseDelay: time.Second, MaxDelay: time.Minute},
	}
	var loads atomic.Int32
	load := func(context.Context, string) (domain.CallSettings, error) {
		loads.Add(1)
		mu.Lock()
		defer mu.Unlock()
		return db, nil
	}

	t.Run("second read is a hit with the same values", func(t *testing.T) {
		loads.Store(0)
		c := NewJobs(client, load)
		for range 2 {
			got, err := c.Get(ctx, "same", 1)
			if err != nil || !reflect.DeepEqual(got, db) {
				t.Errorf("got %+v, %v\nwant %+v", got, err, db)
			}
		}
		if loads.Load() != 1 || c.hits.Load() != 1 || c.misses.Load() != 1 {
			t.Errorf("%d loads, %d hits, %d misses; want 1 of each", loads.Load(), c.hits.Load(), c.misses.Load())
		}
		if left := ttl("job:same"); left < 290*time.Second || left > 330*time.Second {
			t.Errorf("ttl = %v, want 300 to 330 s", left)
		}
	})

	t.Run("many misses at once make one load", func(t *testing.T) {
		loads.Store(0)
		c := NewJobs(client, func(ctx context.Context, id string) (domain.CallSettings, error) {
			time.Sleep(300 * time.Millisecond)
			return load(ctx, id)
		})
		var wg sync.WaitGroup
		for range 200 {
			wg.Go(func() {
				if got, err := c.Get(ctx, "burst", 1); err != nil || got.Target.URL != "http://a/" {
					t.Errorf("got %+v, %v", got, err)
				}
			})
		}
		wg.Wait()
		if loads.Load() != 1 {
			t.Errorf("%d loads, want 1", loads.Load())
		}
	})

	t.Run("an old copy is never used", func(t *testing.T) {
		c := NewJobs(client, load)
		if _, err := c.Get(ctx, "edited", 1); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		db.Version, db.Target.URL, db.Target.Headers = 2, "http://b/", map[string]string{"B": "2"}
		mu.Unlock()
		// the key was not deleted, as if the old copy had been stored just after the delete
		got, err := c.Get(ctx, "edited", 2)
		if err != nil || got.Target.URL != "http://b/" || len(got.Target.Headers) != 1 {
			t.Errorf("got %+v, %v; want the new settings", got, err)
		}
	})

	t.Run("damaged copy", func(t *testing.T) {
		client.Do(ctx, client.B().Set().Key("job:bad").Value("{oops").Build())
		if got, err := NewJobs(client, load).Get(ctx, "bad", 1); err != nil || got.UserID != "user-1" {
			t.Errorf("got %+v, %v", got, err)
		}
	})

	t.Run("database error is not cached", func(t *testing.T) {
		fail := true
		c := NewJobs(client, func(ctx context.Context, id string) (domain.CallSettings, error) {
			if fail {
				return domain.CallSettings{}, errors.New("down")
			}
			return load(ctx, id)
		})
		if _, err := c.Get(ctx, "err", 1); err == nil {
			t.Error("the error was hidden")
		}
		fail = false
		if _, err := c.Get(ctx, "err", 1); err != nil {
			t.Error(err)
		}
	})

	t.Run("api keys", func(t *testing.T) {
		var loads int
		good, wrong := auth.NewKey(), auth.NewKey()
		c := NewAPIKeys(client, func(_ context.Context, key string) (string, error) {
			loads++
			if key == good {
				return "user-1", nil
			}
			return "", domain.ErrNotFound
		})
		for range 3 {
			if id, err := c.UserID(ctx, good); id != "user-1" || err != nil {
				t.Errorf("good key: %q, %v", id, err)
			}
			if id, err := c.UserID(ctx, wrong); id != "" || !errors.Is(err, domain.ErrNotFound) {
				t.Errorf("wrong key: %q, %v", id, err)
			}
		}
		if _, err := c.UserID(ctx, "not a key"); !errors.Is(err, domain.ErrNotFound) {
			t.Errorf("not a key: %v", err)
		}
		if loads != 2 {
			t.Errorf("%d loads, want 2: wrong keys must be remembered too", loads)
		}
		if good, wrong := ttl(keyKey(auth.Hash(good))), ttl(keyKey(auth.Hash(wrong))); good <= 50*time.Second || good > time.Minute || wrong <= 20*time.Second || wrong > 30*time.Second {
			t.Errorf("ttl good %v, wrong %v; want 60 s and 30 s", good, wrong)
		}
	})

	t.Run("valkey down", func(t *testing.T) { // last: it closes the shared client
		client.Close()
		if got, err := NewJobs(client, load).Get(ctx, "down", 1); err != nil || got.UserID != "user-1" {
			t.Errorf("got %+v, %v; want the database's answer", got, err)
		}
	})
}

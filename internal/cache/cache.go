// Package cache keeps copies in Valkey of data that is read often and changes rarely.
// Postgres stays the truth: when Valkey is down, everything still works, only slower.
package cache

import (
	"context"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/valkey-io/valkey-go"
	"golang.org/x/sync/singleflight"
)

const (
	valkeyTimeout = time.Second
	loadTimeout   = 5 * time.Second
)

// aside is the cache-aside pattern: look in Valkey, on a miss load the value and keep it for a while.
type aside struct {
	client       valkey.Client
	name         string
	flight       singleflight.Group
	hits, misses atomic.Int64
}

// get returns the cached value if usable accepts it, else what load returns.
// Callers that miss the same flightKey at the same time share one load.
func (a *aside) get(ctx context.Context, key, flightKey string, usable func(string) bool,
	load func(context.Context) (value string, ttl time.Duration, err error)) (string, error) {
	if value, ok := a.read(ctx, key); ok && usable(value) {
		a.hits.Add(1)
		return value, nil
	}
	a.misses.Add(1)

	value, err, _ := a.flight.Do(flightKey, func() (any, error) {
		// others wait for this load too, so one caller giving up must not cancel it
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), loadTimeout)
		defer cancel()
		value, ttl, err := load(ctx)
		if err != nil {
			return "", err
		}
		a.write(ctx, key, value, ttl)
		return value, nil
	})
	return value.(string), err
}

func (a *aside) read(ctx context.Context, key string) (string, bool) {
	ctx, cancel := context.WithTimeout(ctx, valkeyTimeout)
	defer cancel()
	value, err := a.client.Do(ctx, a.client.B().Get().Key(key).Build()).ToString()
	if err != nil && !valkey.IsValkeyNil(err) {
		slog.Warn("cache not readable, using the database", "cache", a.name, "error", err)
	}
	return value, err == nil
}

func (a *aside) write(ctx context.Context, key, value string, ttl time.Duration) {
	ctx, cancel := context.WithTimeout(ctx, valkeyTimeout)
	defer cancel()
	if err := a.client.Do(ctx, a.client.B().Set().Key(key).Value(value).Px(ttl).Build()).Error(); err != nil {
		slog.Warn("cache not writable", "cache", a.name, "error", err)
	}
}

// remove is called after a change was saved in Postgres. It deletes instead of overwriting,
// so two changes at the same time can't leave the older one behind.
func (a *aside) remove(ctx context.Context, key string) error {
	// the change is already saved, so this must happen even if the caller has gone away
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), valkeyTimeout)
	defer cancel()
	if err := a.client.Do(ctx, a.client.B().Del().Key(key).Build()).Error(); err != nil {
		return fmt.Errorf("remove %s from cache: %w", key, err)
	}
	return nil
}

// LogStats writes a line every minute in which the cache was used, until ctx ends.
func (a *aside) LogStats(ctx context.Context) {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		hits, misses := a.hits.Swap(0), a.misses.Swap(0)
		if total := hits + misses; total > 0 {
			slog.Info("cache use in the last minute", "cache", a.name, "hits", hits, "misses", misses, "hit_percent", 100*hits/total)
		}
	}
}

// Package lock lets one worker hold something across all machines, for a limited time.
package lock

import (
	"context"
	"crypto/rand"
	"fmt"
	"log/slog"
	"time"

	"github.com/valkey-io/valkey-go"
)

const ioTimeout = 5 * time.Second

// Both scripts act only if the key still holds our token. After a lease has expired,
// someone else may own the key, and we must not touch their lease.
var (
	renewScript = valkey.NewLuaScript(`
if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('PEXPIRE', KEYS[1], ARGV[2]) end
return 0`)
	releaseScript = valkey.NewLuaScript(`
if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end
return 0`)
)

type Locks struct {
	client valkey.Client
}

func New(client valkey.Client) *Locks { return &Locks{client: client} }

// Lease is a lock that ends by itself after its ttl, so a crashed holder can't block others forever.
type Lease struct {
	client valkey.Client
	key    string
	token  string // random, only the holder knows it
	ttl    time.Duration
}

// Acquire returns nil when someone else holds the key.
func (l *Locks) Acquire(ctx context.Context, key string, ttl time.Duration) (*Lease, error) {
	lease := &Lease{client: l.client, key: key, token: rand.Text(), ttl: ttl}
	err := l.client.Do(ctx, l.client.B().Set().Key(key).Value(lease.token).Nx().PxMilliseconds(ttl.Milliseconds()).Build()).Error()
	if valkey.IsValkeyNil(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("acquire lease: %w", err)
	}
	return lease, nil
}

// Renew starts the ttl again. It returns false when the lease was lost.
func (l *Lease) Renew(ctx context.Context) (bool, error) {
	n, err := renewScript.Exec(ctx, l.client, []string{l.key}, []string{l.token, fmt.Sprint(l.ttl.Milliseconds())}).AsInt64()
	if err != nil {
		return false, fmt.Errorf("renew lease: %w", err)
	}
	return n == 1, nil
}

// Release frees the key for others. It does nothing when the lease was already lost.
func (l *Lease) Release(ctx context.Context) error {
	if err := releaseScript.Exec(ctx, l.client, []string{l.key}, []string{l.token}).Error(); err != nil {
		return fmt.Errorf("release lease: %w", err)
	}
	return nil
}

// Hold acquires a lease and keeps renewing it until release is called.
// ok is false when someone else holds the key.
func (l *Locks) Hold(ctx context.Context, key string, ttl time.Duration) (release func(), ok bool, err error) {
	acquireCtx, cancel := context.WithTimeout(ctx, ioTimeout)
	defer cancel()
	lease, err := l.Acquire(acquireCtx, key, ttl)
	if err != nil || lease == nil {
		return nil, false, err
	}

	beatCtx, stop := context.WithCancel(ctx)
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		lease.heartbeat(beatCtx)
	}()

	return func() {
		stop()
		<-stopped
		releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), ioTimeout)
		defer cancel()
		if err := lease.Release(releaseCtx); err != nil {
			slog.Warn("the lease will end by itself", "key", key, "ttl", ttl, "error", err)
		}
	}, true, nil
}

func (l *Lease) heartbeat(ctx context.Context) {
	ticker := time.NewTicker(l.ttl / 3)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		renewCtx, cancel := context.WithTimeout(ctx, ioTimeout)
		ok, err := l.Renew(renewCtx)
		cancel()
		switch {
		case ctx.Err() != nil:
			return
		case err != nil:
			slog.Warn("lease not renewed, trying again", "key", l.key, "error", err)
		case !ok:
			slog.Warn("lost the lease, another run may start now", "key", l.key)
			return
		}
	}
}

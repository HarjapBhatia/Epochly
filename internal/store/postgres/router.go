package postgres

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/valkey-io/valkey-go"
)

const (
	checkReplicaEvery = 2 * time.Second
	routerTimeout     = time.Second
	recentWrite       = 5 * time.Second // this long after a change, a user reads from the primary
)

// Router decides which reads may come from the replica. Only lists do: claims, run states, edits and
// API keys always use the primary, because old data there would cause a wrong action.
type Router struct {
	replica *pgxpool.Pool
	client  valkey.Client
	fresh   atomic.Bool
}

func NewRouter(replica *pgxpool.Pool, client valkey.Client) *Router {
	return &Router{replica: replica, client: client}
}

// Watch keeps checking the replica until ctx ends. Before the first good check, the primary is used.
func (r *Router) Watch(ctx context.Context) {
	ticker := time.NewTicker(checkReplicaEvery)
	defer ticker.Stop()
	for {
		fresh, err := r.check(ctx)
		if ctx.Err() != nil {
			return
		}
		if r.fresh.Swap(fresh) != fresh {
			slog.Info("replica checked", "used_for_reads", fresh, "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// check reports whether the replica follows the primary and is at most 10 s behind.
// The time of the last change alone says nothing: with a quiet primary it is old on a perfect replica too.
func (r *Router) check(ctx context.Context) (fresh bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, routerTimeout)
	defer cancel()
	err = r.replica.QueryRow(ctx, `
		SELECT pg_is_in_recovery()
			AND EXISTS (SELECT FROM pg_stat_wal_receiver WHERE status = 'streaming')
			AND (pg_last_wal_receive_lsn() = pg_last_wal_replay_lsn()
				OR coalesce(pg_last_xact_replay_timestamp() > now() - interval '10 seconds', false))`).Scan(&fresh)
	return fresh, err
}

func lastWriteKey(userID string) string { return "lw:" + userID }

// wrote remembers that a user changed something, so their next lists show it.
func (r *Router) wrote(ctx context.Context, userID string) {
	if r == nil {
		return
	}
	// the change is saved, so this must happen even if the user has gone away
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), routerTimeout)
	defer cancel()
	if err := r.client.Do(ctx, r.client.B().Set().Key(lastWriteKey(userID)).Value("1").Px(recentWrite).Build()).Error(); err != nil {
		slog.Warn("last write not remembered", "error", err)
	}
}

// useReplica is false whenever we can't be sure.
func (r *Router) useReplica(ctx context.Context, userID string) bool {
	if r == nil || !r.fresh.Load() {
		return false
	}
	ctx, cancel := context.WithTimeout(ctx, routerTimeout)
	defer cancel()
	n, err := r.client.Do(ctx, r.client.B().Exists().Key(lastWriteKey(userID)).Build()).AsInt64()
	return err == nil && n == 0
}

package cache

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/valkey-io/valkey-go"

	"epochly/internal/auth"
	"epochly/internal/domain"
	"epochly/internal/store/postgres"
)

const (
	keyTTL        = 60 * time.Second // also how long a revoked key could still work, unless it is removed here
	invalidKeyTTL = 30 * time.Second
	invalidKey    = "invalid"
)

// APIKeys remembers which user a key belongs to, and which keys are wrong, so guessing the same
// key again doesn't reach the database.
type APIKeys struct {
	aside
	load func(ctx context.Context, key string) (userID string, err error)
}

// NewAPIKeys needs a load that returns domain.ErrNotFound for a wrong key.
func NewAPIKeys(client valkey.Client, load func(context.Context, string) (string, error)) *APIKeys {
	return &APIKeys{aside: aside{client: client, name: "api keys"}, load: load}
}

func keyKey(hash string) string { return "apikey:" + hash }

// UserID returns the owner of a key, or domain.ErrNotFound. Only the key's hash goes to Valkey.
func (c *APIKeys) UserID(ctx context.Context, key string) (string, error) {
	if _, ok := auth.Prefix(key); !ok {
		return "", domain.ErrNotFound
	}
	hash := auth.Hash(key)
	userID, err := c.get(ctx, keyKey(hash), hash, func(string) bool { return true },
		func(ctx context.Context) (string, time.Duration, error) {
			userID, err := c.load(ctx, key)
			if errors.Is(err, domain.ErrNotFound) {
				return invalidKey, invalidKeyTTL, nil
			}
			return userID, keyTTL, err
		})
	if err != nil {
		return "", err
	}
	if userID == invalidKey {
		return "", domain.ErrNotFound
	}
	return userID, nil
}

// KeyRepo is the key repository for the API: logins use the cache, and revoking a key clears it there.
type KeyRepo struct {
	*postgres.KeyRepo
	*APIKeys
}

func NewKeyRepo(repo *postgres.KeyRepo, client valkey.Client) *KeyRepo {
	return &KeyRepo{KeyRepo: repo, APIKeys: NewAPIKeys(client, repo.Owner)}
}

// Revoke normally works at once. If Valkey can't be reached, or a login with this key is being checked
// at this very moment, the key can work for up to a minute longer.
func (r *KeyRepo) Revoke(ctx context.Context, userID, id string) error {
	hash, err := r.KeyRepo.Revoke(ctx, userID, id)
	if err != nil {
		return err
	}
	if err := r.remove(ctx, keyKey(hash)); err != nil {
		slog.Warn("a revoked key stays cached", "key_id", id, "ttl", keyTTL, "error", err)
	}
	return nil
}

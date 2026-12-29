package cache

import (
	"context"
	"errors"
	"time"

	"github.com/valkey-io/valkey-go"

	"epochly/internal/domain"
)

const (
	keyTTL        = 60 * time.Second // also how long a revoked key could still work, unless it is removed here
	invalidKeyTTL = 30 * time.Second
	invalidKey    = "invalid"
)

// APIKeys remembers which user a key belongs to, and which keys are wrong, so guessing keys
// doesn't reach the database. Stage 14 connects it to the API, when real keys exist.
type APIKeys struct {
	aside
	load func(ctx context.Context, keyHash string) (userID string, err error)
}

// NewAPIKeys needs a load that returns domain.ErrNotFound for a wrong key.
func NewAPIKeys(client valkey.Client, load func(context.Context, string) (string, error)) *APIKeys {
	return &APIKeys{aside: aside{client: client, name: "api keys"}, load: load}
}

// UserID returns the owner of a key, or domain.ErrNotFound. It takes the key's hash: the key itself is never stored.
func (c *APIKeys) UserID(ctx context.Context, keyHash string) (string, error) {
	userID, err := c.get(ctx, "apikey:"+keyHash, keyHash, func(string) bool { return true },
		func(ctx context.Context) (string, time.Duration, error) {
			userID, err := c.load(ctx, keyHash)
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

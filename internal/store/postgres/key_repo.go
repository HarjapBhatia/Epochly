package postgres

import (
	"context"
	"errors"
	"fmt"
	"uuid"

	"github.com/jackc/pgx/v5"

	"epochly/internal/auth"
	"epochly/internal/domain"
	"epochly/internal/store/postgres/db"
)

type KeyRepo struct {
	q *db.Queries
}

func NewKeyRepo(conn db.DBTX) *KeyRepo { return &KeyRepo{q: db.New(conn)} }

// SaveUser returns the id of the user with this email, who is created if needed.
func (r *KeyRepo) SaveUser(ctx context.Context, email string) (string, error) {
	id, err := r.q.SaveUser(ctx, db.SaveUserParams{ID: uuid.NewV7().String(), Email: email})
	if err != nil {
		return "", fmt.Errorf("save user: %w", err)
	}
	return id, nil
}

// Create returns the new key itself too. It can't be read again later.
func (r *KeyRepo) Create(ctx context.Context, userID string) (saved auth.Key, key string, err error) {
	key = auth.NewKey()
	prefix, _ := auth.Prefix(key)
	row, err := r.q.CreateAPIKey(ctx, db.CreateAPIKeyParams{
		ID: uuid.NewV7().String(), UserID: userID, Prefix: prefix, KeyHash: auth.Hash(key),
	})
	if err != nil {
		return auth.Key{}, "", fmt.Errorf("create api key: %w", err)
	}
	return toKey(row), key, nil
}

// Owner returns the user a key belongs to, or domain.ErrNotFound for a wrong or revoked key.
func (r *KeyRepo) Owner(ctx context.Context, key string) (string, error) {
	prefix, ok := auth.Prefix(key)
	if !ok {
		return "", domain.ErrNotFound
	}
	row, err := r.q.FindAPIKey(ctx, prefix)
	if errors.Is(err, pgx.ErrNoRows) || err == nil && !auth.Matches(key, row.KeyHash) {
		return "", domain.ErrNotFound
	}
	if err != nil {
		return "", fmt.Errorf("find api key: %w", err)
	}
	return row.UserID, nil
}

// List returns the user's newest 100 keys, revoked ones too.
func (r *KeyRepo) List(ctx context.Context, userID string) ([]auth.Key, error) {
	rows, err := r.q.ListAPIKeys(ctx, userID)
	if err != nil {
		return nil, fmt.Errorf("list api keys: %w", err)
	}
	keys := make([]auth.Key, 0, len(rows))
	for _, row := range rows {
		keys = append(keys, toKey(row))
	}
	return keys, nil
}

// Revoke returns the hash of the revoked key, so it can be removed from the cache.
func (r *KeyRepo) Revoke(ctx context.Context, userID, id string) (hash string, err error) {
	hash, err = r.q.RevokeAPIKey(ctx, db.RevokeAPIKeyParams{ID: id, UserID: userID})
	if errors.Is(err, pgx.ErrNoRows) {
		return "", domain.ErrNotFound
	}
	if err != nil {
		return "", fmt.Errorf("revoke api key: %w", err)
	}
	return hash, nil
}

func toKey(row db.ApiKey) auth.Key {
	return auth.Key{ID: row.ID, Prefix: row.Prefix, CreatedAt: row.CreatedAt.UTC(), RevokedAt: row.RevokedAt}
}

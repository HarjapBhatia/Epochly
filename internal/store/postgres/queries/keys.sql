-- name: SaveUser :one
-- the update changes nothing, but makes the query return the id of a user who already exists
INSERT INTO users (id, email) VALUES (@id, @email)
ON CONFLICT (email) DO UPDATE SET email = excluded.email
RETURNING id;

-- name: CreateAPIKey :one
INSERT INTO api_keys (id, user_id, prefix, key_hash) VALUES (@id, @user_id, @prefix, @key_hash)
RETURNING *;

-- name: FindAPIKey :one
SELECT user_id, key_hash FROM api_keys WHERE prefix = @prefix AND revoked_at IS NULL;

-- name: ListAPIKeys :many
SELECT * FROM api_keys WHERE user_id = @user_id ORDER BY id DESC LIMIT 100;

-- name: RevokeAPIKey :one
UPDATE api_keys SET revoked_at = coalesce(revoked_at, now())
WHERE id = @id AND user_id = @user_id
RETURNING key_hash;

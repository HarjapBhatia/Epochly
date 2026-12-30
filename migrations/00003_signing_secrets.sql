-- +goose Up
-- Postgres makes the secret: 244 random bits from two random uuids
ALTER TABLE jobs ALTER COLUMN signing_secret
    SET DEFAULT 'epsig_' || replace(gen_random_uuid()::text || gen_random_uuid()::text, '-', '');
-- the higher version makes workers drop cached settings that have no secret yet
UPDATE jobs SET signing_secret = DEFAULT, version = version + 1 WHERE signing_secret IS NULL;
ALTER TABLE jobs ALTER COLUMN signing_secret SET NOT NULL;

-- +goose Down
ALTER TABLE jobs ALTER COLUMN signing_secret DROP NOT NULL;
ALTER TABLE jobs ALTER COLUMN signing_secret DROP DEFAULT;

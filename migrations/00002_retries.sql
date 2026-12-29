-- +goose Up
ALTER TABLE runs DROP CONSTRAINT runs_status_check;
ALTER TABLE runs ADD CONSTRAINT runs_status_check
    CHECK (status IN ('SCHEDULED', 'QUEUED', 'RUNNING', 'RETRYING', 'SUCCEEDED', 'FAILED', 'SKIPPED', 'DEAD'));

-- when a RETRYING run may start again
ALTER TABLE runs ADD COLUMN retry_at timestamptz;
UPDATE runs SET retry_at = now() WHERE status = 'RETRYING';

-- +goose Down
UPDATE runs SET status = 'FAILED' WHERE status = 'DEAD';
ALTER TABLE runs DROP COLUMN retry_at;
ALTER TABLE runs DROP CONSTRAINT runs_status_check;
ALTER TABLE runs ADD CONSTRAINT runs_status_check
    CHECK (status IN ('SCHEDULED', 'QUEUED', 'RUNNING', 'RETRYING', 'SUCCEEDED', 'FAILED', 'SKIPPED'));

-- +goose Up
CREATE TABLE users (
    id         uuid PRIMARY KEY,
    email      text NOT NULL UNIQUE,
    plan       text NOT NULL DEFAULT 'free',
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE api_keys (
    id         uuid PRIMARY KEY,
    user_id    uuid NOT NULL REFERENCES users (id),
    prefix     text NOT NULL UNIQUE,
    key_hash   text NOT NULL,
    scopes     text[] NOT NULL DEFAULT '{}',
    created_at timestamptz NOT NULL DEFAULT now(),
    revoked_at timestamptz
);

CREATE TABLE jobs (
    id                 uuid PRIMARY KEY,
    user_id            uuid NOT NULL REFERENCES users (id),
    name               text NOT NULL,
    schedule_kind      text NOT NULL CHECK (schedule_kind IN ('cron', 'interval', 'once')),
    schedule_text      text NOT NULL,
    timezone           text NOT NULL DEFAULT 'UTC',
    target_method      text NOT NULL,
    target_url         text NOT NULL,
    target_headers     jsonb NOT NULL DEFAULT '{}',
    target_body        text NOT NULL DEFAULT '',
    timeout_ms         integer NOT NULL,
    retry_max_attempts integer NOT NULL,
    retry_base_ms      bigint NOT NULL,
    retry_max_ms       bigint NOT NULL,
    overlap_policy     text NOT NULL CHECK (overlap_policy IN ('allow', 'skip', 'queue')),
    missed_policy      text NOT NULL CHECK (missed_policy IN ('fire_once', 'skip', 'catch_up')),
    signing_secret     text,
    status             text NOT NULL DEFAULT 'active'
                       CHECK (status IN ('active', 'paused', 'completed', 'invalid', 'deleted')),
    next_run_at        timestamptz,
    version            integer NOT NULL DEFAULT 1,
    created_at         timestamptz NOT NULL DEFAULT now(),
    updated_at         timestamptz NOT NULL DEFAULT now()
);

-- only active jobs, sorted by next run: this is the scheduler's "heap"
CREATE INDEX jobs_due_idx ON jobs (next_run_at) WHERE status = 'active';

CREATE TABLE runs (
    id               uuid PRIMARY KEY,
    job_id           uuid NOT NULL REFERENCES jobs (id),
    scheduled_for    timestamptz NOT NULL,
    status           text NOT NULL DEFAULT 'SCHEDULED'
                     CHECK (status IN ('SCHEDULED', 'QUEUED', 'RUNNING', 'RETRYING', 'SUCCEEDED', 'FAILED', 'SKIPPED')),
    attempts         integer NOT NULL DEFAULT 0,
    last_status_code integer,
    last_error       text,
    created_at       timestamptz NOT NULL DEFAULT now(),
    queued_at        timestamptz,
    started_at       timestamptz,
    finished_at      timestamptz,
    -- one run per job per slot; also serves "this job's recent runs"
    CONSTRAINT runs_one_per_slot UNIQUE (job_id, scheduled_for)
);

-- for finding stuck runs
CREATE INDEX runs_status_idx ON runs (status, created_at);

-- development user, so stage 4 has an owner for jobs
INSERT INTO users (id, email) VALUES ('00000000-0000-0000-0000-000000000001', 'dev@epochly.local');

-- +goose Down
DROP TABLE runs;
DROP TABLE jobs;
DROP TABLE api_keys;
DROP TABLE users;
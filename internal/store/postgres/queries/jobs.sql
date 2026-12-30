-- name: CreateJob :one
INSERT INTO jobs (
    id, user_id, name, schedule_kind, schedule_text, timezone,
    target_method, target_url, target_headers, target_body, timeout_ms,
    retry_max_attempts, retry_base_ms, retry_max_ms,
    overlap_policy, missed_policy, status, next_run_at, created_at
) VALUES (
    @id, @user_id, @name, @schedule_kind, @schedule_text, @timezone,
    @target_method, @target_url, @target_headers, @target_body, @timeout_ms,
    @retry_max_attempts, @retry_base_ms, @retry_max_ms,
    @overlap_policy, @missed_policy, @status, @next_run_at, @created_at
)
RETURNING *;

-- name: GetJob :one
SELECT * FROM jobs
WHERE id = @id AND user_id = @user_id AND status <> 'deleted';

-- name: ListJobs :many
SELECT * FROM jobs
WHERE user_id = @user_id AND status <> 'deleted' AND id > @after_id
ORDER BY id
LIMIT @page_size;

-- name: UpdateJob :one
UPDATE jobs SET
    name = @name,
    schedule_kind = @schedule_kind,
    schedule_text = @schedule_text,
    timezone = @timezone,
    target_method = @target_method,
    target_url = @target_url,
    target_headers = @target_headers,
    target_body = @target_body,
    timeout_ms = @timeout_ms,
    retry_max_attempts = @retry_max_attempts,
    retry_base_ms = @retry_base_ms,
    retry_max_ms = @retry_max_ms,
    overlap_policy = @overlap_policy,
    missed_policy = @missed_policy,
    -- the scheduler moves next_run_at without raising the version, so touch it only for a new schedule
    next_run_at = CASE
        WHEN status = 'active' AND (schedule_kind, schedule_text, timezone)
            IS DISTINCT FROM (@schedule_kind, @schedule_text, @timezone)
        THEN @next_run_at
        ELSE next_run_at
    END,
    version = version + 1,
    updated_at = now()
WHERE id = @id AND user_id = @user_id AND status <> 'deleted' AND version = @version
RETURNING *;

-- name: SetJobStatus :one
-- pausing or deleting also skips the job's runs that are waiting to start or retry
WITH skipped AS (
    UPDATE runs SET
        status = 'SKIPPED',
        finished_at = now(),
        -- without an attempt there is no error to keep, only the reason it was waiting
        last_error = CASE WHEN runs.attempts = 0 THEN 'the job was paused or deleted'
            ELSE coalesce(runs.last_error, 'the job was paused or deleted') END
    FROM jobs
    WHERE jobs.id = @id AND jobs.user_id = @user_id AND runs.job_id = jobs.id
        AND @status::text IN ('paused', 'deleted')
        AND runs.status IN ('SCHEDULED', 'QUEUED', 'RETRYING')
)
UPDATE jobs SET
    status = @status::text,
    next_run_at = @next_run_at,
    version = version + 1,
    updated_at = now()
WHERE jobs.id = @id AND jobs.user_id = @user_id AND jobs.status <> 'deleted'
RETURNING *;

-- name: RotateSecret :one
UPDATE jobs SET signing_secret = DEFAULT, version = version + 1, updated_at = now()
WHERE id = @id AND user_id = @user_id AND status <> 'deleted'
RETURNING *;

-- name: GetCallSettings :one
SELECT user_id, version, signing_secret, target_method, target_url, target_headers, target_body, timeout_ms,
    retry_max_attempts, retry_base_ms, retry_max_ms, overlap_policy
FROM jobs WHERE id = @id;

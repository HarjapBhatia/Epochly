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
    next_run_at = @next_run_at,
    version = version + 1,
    updated_at = now()
WHERE id = @id AND user_id = @user_id AND status <> 'deleted' AND version = @version
RETURNING *;

-- name: SetJobStatus :one
UPDATE jobs SET
    status = @status,
    next_run_at = @next_run_at,
    version = version + 1,
    updated_at = now()
WHERE id = @id AND user_id = @user_id AND status <> 'deleted'
RETURNING *;

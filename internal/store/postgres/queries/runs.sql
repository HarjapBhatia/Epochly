-- name: CreateRunNow :one
INSERT INTO runs (id, job_id, scheduled_for)
SELECT @id, jobs.id, now()
FROM jobs
WHERE jobs.id = @job_id AND jobs.user_id = @user_id AND jobs.status = 'active'
RETURNING *;

-- name: DueJobs :many
-- SKIP LOCKED: another scheduler's jobs are passed over, not waited for
SELECT * FROM jobs
WHERE status = 'active' AND next_run_at <= now()
ORDER BY next_run_at
LIMIT @batch_size
FOR UPDATE SKIP LOCKED;

-- name: CreateRun :batchexec
INSERT INTO runs (id, job_id, scheduled_for)
VALUES (@id, @job_id, @scheduled_for)
ON CONFLICT (job_id, scheduled_for) DO NOTHING;

-- name: AdvanceJob :batchexec
UPDATE jobs SET status = @status, next_run_at = @next_run_at
WHERE id = @id;

-- name: TakeWaitingRuns :many
WITH waiting AS MATERIALIZED (
    SELECT id FROM runs
    WHERE status = 'SCHEDULED'
    ORDER BY created_at
    LIMIT @max_runs
    FOR UPDATE SKIP LOCKED
)
UPDATE runs SET status = 'QUEUED', queued_at = now()
FROM waiting, jobs
WHERE runs.id = waiting.id AND jobs.id = runs.job_id
RETURNING runs.id, runs.job_id, runs.scheduled_for, runs.status,
    jobs.target_method, jobs.target_url, jobs.target_headers, jobs.target_body, jobs.timeout_ms;

-- name: StartRun :one
UPDATE runs SET status = 'RUNNING', attempts = attempts + 1, started_at = now()
WHERE id = @id AND status = 'QUEUED'
RETURNING attempts, started_at;

-- name: FinishRun :execrows
UPDATE runs SET status = @status, last_status_code = @last_status_code, last_error = @last_error, finished_at = now()
WHERE id = @id AND status = 'RUNNING';

-- name: CreateRunNow :one
INSERT INTO runs (id, job_id, scheduled_for)
SELECT @id, jobs.id, now()
FROM jobs
WHERE jobs.id = @job_id AND jobs.user_id = @user_id AND jobs.status = 'active'
RETURNING *;

-- name: DueJobs :many
-- SKIP LOCKED: another scheduler's jobs are passed over, not waited for
SELECT sqlc.embed(jobs), now()::timestamptz AS db_now FROM jobs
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
-- a run still QUEUED after 30 s was taken by a scheduler that died before starting it
WITH waiting AS MATERIALIZED (
    SELECT id FROM runs
    WHERE status IN ('SCHEDULED', 'RETRYING')
        OR (status = 'QUEUED' AND queued_at < now() - interval '30 seconds')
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
-- the attempt must match too: a call that was given up as stuck must not end its replacement
UPDATE runs SET status = @status, last_status_code = @last_status_code, last_error = @last_error, finished_at = now()
WHERE id = @id AND status = 'RUNNING' AND attempts = @attempt;

-- name: SweepStuckRuns :execrows
-- a call can't outlive its timeout, so 5 minutes past it nobody is working on the run any more
UPDATE runs SET
    status = CASE WHEN runs.attempts < jobs.retry_max_attempts THEN 'RETRYING' ELSE 'FAILED' END,
    finished_at = CASE WHEN runs.attempts < jobs.retry_max_attempts THEN NULL ELSE now() END,
    last_status_code = NULL,
    last_error = 'the scheduler stopped during the call'
FROM jobs
WHERE jobs.id = runs.job_id AND runs.status = 'RUNNING'
    AND runs.started_at < now() - jobs.timeout_ms * interval '1 millisecond' - interval '5 minutes';

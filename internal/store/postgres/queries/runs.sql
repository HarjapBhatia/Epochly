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

-- name: QueueNewRuns :many
UPDATE runs SET status = 'QUEUED', queued_at = now()
WHERE id IN (
    SELECT id FROM runs
    WHERE status = 'SCHEDULED'
    ORDER BY created_at
    LIMIT @max_runs
    FOR UPDATE SKIP LOCKED
)
RETURNING id;

-- name: QueueRetries :exec
-- records that these runs went from the retry set to the stream; a worker may already have started one
UPDATE runs SET status = 'QUEUED', queued_at = now()
WHERE id IN (
    SELECT id FROM runs
    WHERE id = ANY(@ids::uuid[]) AND status = 'RETRYING' AND retry_at <= now()
    FOR UPDATE SKIP LOCKED
);

-- name: RequeueLostRuns :many
-- runs whose message must be gone: nothing has happened for 5 minutes longer than it could take
UPDATE runs SET
    status = 'QUEUED',
    queued_at = now(),
    last_error = CASE WHEN status = 'RUNNING' THEN 'the worker stopped during the call' ELSE last_error END
WHERE id IN (
    SELECT runs.id FROM runs JOIN jobs ON jobs.id = runs.job_id
    WHERE (runs.status = 'QUEUED'
            AND runs.queued_at < now() - jobs.timeout_ms * interval '1 millisecond' - interval '5 minutes')
        OR (runs.status = 'RETRYING' AND runs.retry_at < now() - interval '5 minutes')
        OR (runs.status = 'RUNNING' AND runs.attempts < jobs.retry_max_attempts
            AND runs.started_at < now() - jobs.timeout_ms * interval '1 millisecond' - interval '5 minutes')
    LIMIT @max_runs
    FOR UPDATE OF runs SKIP LOCKED
)
RETURNING id;

-- name: BuryLostRuns :many
-- the same, for runs that have no attempts left
UPDATE runs SET
    status = 'DEAD',
    finished_at = now(),
    last_status_code = NULL,
    last_error = 'the worker stopped during the call'
WHERE id IN (
    SELECT runs.id FROM runs JOIN jobs ON jobs.id = runs.job_id
    WHERE runs.status = 'RUNNING' AND runs.attempts >= jobs.retry_max_attempts
        AND runs.started_at < now() - jobs.timeout_ms * interval '1 millisecond' - interval '5 minutes'
    LIMIT @max_runs
    FOR UPDATE OF runs SKIP LOCKED
)
RETURNING id;

-- name: StartRun :one
-- SCHEDULED: the scheduler sent the message but has not committed QUEUED yet; this waits for it.
-- RUNNING: takes over from a worker that died, once its call must have timed out.
UPDATE runs SET
    status = 'RUNNING',
    attempts = runs.attempts + 1,
    queued_at = coalesce(runs.queued_at, now()),
    started_at = now(),
    retry_at = NULL
FROM jobs
WHERE runs.id = @id AND jobs.id = runs.job_id
    AND jobs.status NOT IN ('paused', 'deleted')
    AND (runs.status IN ('SCHEDULED', 'QUEUED')
        OR (runs.status = 'RETRYING' AND runs.retry_at <= now())
        OR (runs.status = 'RUNNING' AND runs.attempts < jobs.retry_max_attempts
            AND runs.started_at < now() - jobs.timeout_ms * interval '1 millisecond' - interval '15 seconds'))
RETURNING runs.id, runs.job_id, runs.scheduled_for, runs.status, runs.attempts, runs.started_at, jobs.version;

-- name: SkipStoppedRun :exec
UPDATE runs SET
    status = 'SKIPPED',
    finished_at = now(),
    -- without an attempt there is no error to keep, only the reason it was waiting
    last_error = CASE WHEN runs.attempts = 0 THEN 'the job was paused or deleted'
        ELSE coalesce(runs.last_error, 'the job was paused or deleted') END
FROM jobs
WHERE runs.id = @id AND jobs.id = runs.job_id
    AND jobs.status IN ('paused', 'deleted')
    AND runs.status IN ('SCHEDULED', 'QUEUED', 'RETRYING');

-- name: GetRunState :one
SELECT status, retry_at FROM runs WHERE id = @id;

-- name: FinishRun :execrows
-- the attempt must match too: a call that was given up as stuck must not end its replacement
UPDATE runs SET status = @status, last_status_code = @last_status_code, last_error = @last_error, finished_at = now()
WHERE id = @id AND status = 'RUNNING' AND attempts = @attempt;

-- name: RetryRun :one
-- a job that was paused or deleted during the call gets no retry
UPDATE runs SET
    status = CASE WHEN jobs.status IN ('paused', 'deleted') THEN 'SKIPPED' ELSE 'RETRYING' END,
    finished_at = CASE WHEN jobs.status IN ('paused', 'deleted') THEN now() END,
    retry_at = now() + interval '1 millisecond' * @delay_ms::bigint,
    last_status_code = @last_status_code,
    last_error = @last_error
FROM jobs
WHERE runs.id = @id AND jobs.id = runs.job_id AND runs.status = 'RUNNING' AND runs.attempts = @attempt
RETURNING runs.status, runs.retry_at;

-- name: PostponeRun :one
-- undoes StartRun: the call was not made, so it does not count as an attempt
UPDATE runs SET
    status = CASE WHEN jobs.status IN ('paused', 'deleted') THEN 'SKIPPED' ELSE 'RETRYING' END,
    finished_at = CASE WHEN jobs.status IN ('paused', 'deleted') THEN now() END,
    attempts = runs.attempts - 1,
    started_at = NULL,
    -- a run that was called before keeps the error of that call
    last_error = CASE WHEN runs.attempts > 1 THEN runs.last_error ELSE @reason END,
    retry_at = now() + interval '1 millisecond' * @delay_ms::bigint
FROM jobs
WHERE runs.id = @id AND jobs.id = runs.job_id AND runs.status = 'RUNNING' AND runs.attempts = @attempt
RETURNING runs.status, runs.retry_at;

-- name: SkipOverlappingRun :execrows
-- undoes StartRun, like PostponeRun, but for good
UPDATE runs SET
    status = 'SKIPPED',
    finished_at = now(),
    attempts = attempts - 1,
    started_at = NULL,
    last_error = 'another run of this job was still in progress'
WHERE id = @id AND status = 'RUNNING' AND attempts = @attempt;

-- name: CreateRunNow :one
INSERT INTO runs (id, job_id, scheduled_for)
SELECT @id, jobs.id, now()
FROM jobs
WHERE jobs.id = @job_id AND jobs.user_id = @user_id AND jobs.status = 'active'
RETURNING *;

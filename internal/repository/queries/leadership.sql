-- name: LeadershipTableExists :one
-- Whether the migrations created the table yet: a server reads the row before it migrates, so a
-- server of another installation never changes a database it may not lead.
SELECT (to_regclass('leadership') IS NOT NULL)::boolean AS present;

-- name: LockLeadership :exec
-- The leader's session advisory lock, one fixed key per database (B81), held until the session
-- ends; it waits for the session that holds it.
SELECT pg_advisory_lock(@lock_key::bigint);

-- name: TryLockLeadership :one
-- The leader's lock unless another session holds it: cmd/migrate refuses to run beside a leader.
SELECT pg_try_advisory_lock(@lock_key::bigint)::boolean AS taken;

-- name: GetLeadership :one
SELECT installation_id, epoch FROM leadership WHERE singleton;

-- name: GetAdmission :one
-- What a new session of the pool is admitted by (B161). What synchronous_commit is now is set for
-- the session, or a reload of the server's configuration could loosen an admitted one.
SELECT epoch, current_setting('application_name')::text AS application_name,
    current_setting('client_min_messages')::text AS client_min_messages,
    set_config('synchronous_commit', current_setting('synchronous_commit'), false)::text AS synchronous_commit
FROM leadership WHERE singleton;

-- name: GetSessionSettings :one
-- What is effective in the session, before the tables exist too; synchronous_commit stays, as in
-- GetAdmission.
SELECT current_setting('application_name')::text AS application_name,
    current_setting('client_min_messages')::text AS client_min_messages,
    set_config('synchronous_commit', current_setting('synchronous_commit'), false)::text AS synchronous_commit;

-- name: InsertLeadership :execrows
-- The first server's row; a row that exists already is kept.
INSERT INTO leadership (installation_id) VALUES (@installation_id)
ON CONFLICT (singleton) DO NOTHING;

-- name: RaiseLeadershipEpoch :one
UPDATE leadership SET epoch = epoch + 1, acquired_at = now()
WHERE singleton AND installation_id = @installation_id
RETURNING epoch;

-- name: TerminateInstallationSessions :many
-- The drain (B81): ends every session of the installation but the one that runs it, the leader's
-- lock session, each call waiting up to the timeout for the backend's end; terminated is false for
-- a backend that did not end in time or had ended already.
SELECT pid, pg_terminate_backend(pid, @timeout_milliseconds::bigint) AS terminated
FROM pg_catalog.pg_stat_activity
WHERE application_name LIKE @session_prefix::text || '%' AND pid <> pg_backend_pid()
LIMIT 10000;

-- name: CountInstallationSessions :one
-- The sessions of the installation besides the one that asks, after the drain.
SELECT count(*) FROM pg_catalog.pg_stat_activity
WHERE application_name LIKE @session_prefix::text || '%' AND pid <> pg_backend_pid();

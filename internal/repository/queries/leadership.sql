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
-- the session, or a reload of the server's configuration could loosen an admitted one. instance is
-- as in GetSessionSettings.
SELECT epoch, current_setting('application_name')::text AS application_name,
    current_setting('client_min_messages')::text AS client_min_messages,
    set_config('synchronous_commit', current_setting('synchronous_commit'), false)::text AS synchronous_commit,
    pg_postmaster_start_time()::timestamptz AS instance
FROM leadership WHERE singleton;

-- name: GetSessionSettings :one
-- What is effective in the session, before the tables exist too; synchronous_commit stays, as in
-- GetAdmission. instance is when the database server that answers started: it tells one instance of
-- the database from another.
SELECT current_setting('application_name')::text AS application_name,
    current_setting('client_min_messages')::text AS client_min_messages,
    set_config('synchronous_commit', current_setting('synchronous_commit'), false)::text AS synchronous_commit,
    current_setting('idle_in_transaction_session_timeout')::text AS idle_in_transaction,
    pg_postmaster_start_time()::timestamptz AS instance;

-- name: InsertLeadership :execrows
-- The first server's row; a row that exists already is kept.
INSERT INTO leadership (installation_id) VALUES (@installation_id)
ON CONFLICT (singleton) DO NOTHING;

-- name: ReplicateLeadership :exec
-- Writes the row as it is: a commit that reached the second instance, and with it all before it.
UPDATE leadership SET installation_id = installation_id WHERE singleton;

-- name: RaiseLeadershipEpoch :one
-- acquired_at is the clock's time, not the statement's: the claim compares it (B162).
UPDATE leadership SET epoch = epoch + 1, acquired_at = clock_timestamp(), process = @process, confirmed_at = NULL
WHERE singleton AND installation_id = @installation_id
RETURNING epoch;

-- name: TerminateInstallationSessions :many
-- The drain (B81, B165): ends every session of the installation but the one that runs it and those
-- named exactly as a lock or a report session, each call waiting up to the timeout for the
-- backend's end; terminated is false for a backend that did not end in time or had ended already.
SELECT pid, pg_terminate_backend(pid, @timeout_milliseconds::bigint) AS terminated
FROM pg_catalog.pg_stat_activity
WHERE application_name LIKE @session_prefix::text || '%' AND pid <> pg_backend_pid()
    AND NOT (length(application_name) = @spared_length::int AND right(application_name, 2) IN (':k', ':r'))
LIMIT 10000;

-- name: CountInstallationSessions :one
-- What the drain should have ended and is still there.
SELECT count(*) FROM pg_catalog.pg_stat_activity
WHERE application_name LIKE @session_prefix::text || '%' AND pid <> pg_backend_pid()
    AND NOT (length(application_name) = @spared_length::int AND right(application_name, 2) IN (':k', ':r'));

-- name: LeadershipStandbyColumns :one
-- Whether the migration that names the leading process ran: a database from before it is migrated
-- before its epoch is raised.
SELECT EXISTS (
    SELECT 1 FROM pg_catalog.pg_attribute
    WHERE attrelid = to_regclass('leadership') AND attname = 'confirmed_at' AND NOT attisdropped
) AS present;

-- name: ConfirmLeadership :one
-- No row is a leader that another one replaced; PostgreSQL checks the condition again after a wait
-- for the raise's row lock.
UPDATE leadership SET confirmed_at = clock_timestamp()
WHERE singleton AND epoch = @epoch AND process = @process
RETURNING confirmed_at::timestamptz;

-- name: ReportServerProcess :exec
INSERT INTO server_processes (process, address, release, schema_version, state, healthy, seen_at)
VALUES (@process, @address, @release, @schema_version, @state, @healthy, clock_timestamp())
ON CONFLICT (process) DO UPDATE SET address = EXCLUDED.address, release = EXCLUDED.release,
    schema_version = EXCLUDED.schema_version, state = EXCLUDED.state,
    healthy = EXCLUDED.healthy, seen_at = EXCLUDED.seen_at;

-- name: DeleteGoneServerProcesses :exec
DELETE FROM server_processes WHERE seen_at < clock_timestamp() - interval '1 day';

-- name: CountWarmStandbys :one
-- The standbys that could take over (B164): they said so in a report that is not old.
SELECT count(*) FROM server_processes
WHERE process <> @process AND state = 'standby' AND healthy
    AND seen_at > clock_timestamp() - make_interval(secs => @stale_seconds::float8);

-- name: ObserveLeader :one
-- What a standby looks at (B162): who holds the lock, and what the row says.
SELECT coalesce((
    SELECT l.pid FROM pg_catalog.pg_locks l
    WHERE l.locktype = 'advisory' AND l.granted AND l.objsubid = 1
        AND l.database = (SELECT d.oid FROM pg_catalog.pg_database d WHERE d.datname = current_database())
        AND l.classid = (@lock_key::bigint >> 32)::oid AND l.objid = (@lock_key::bigint & 4294967295)::oid
    LIMIT 1
), 0)::int AS holder,
    coalesce((
        SELECT a.application_name FROM pg_catalog.pg_locks l JOIN pg_catalog.pg_stat_activity a ON a.pid = l.pid
        WHERE l.locktype = 'advisory' AND l.granted AND l.objsubid = 1
            AND l.database = (SELECT d.oid FROM pg_catalog.pg_database d WHERE d.datname = current_database())
            AND l.classid = (@lock_key::bigint >> 32)::oid AND l.objid = (@lock_key::bigint & 4294967295)::oid
        LIMIT 1
    ), '')::text AS holder_name,
    epoch, process, confirmed_at
FROM leadership WHERE singleton;

-- name: ClaimForcedTakeover :execrows
-- One standby wins; at most once in the cooldown for the installation (B162), unless nobody raised
-- or confirmed since a claim 10 s old: its claimant died or stands still, and another finishes it.
UPDATE leadership SET forced_at = clock_timestamp(), forced_by = @process::text
WHERE singleton AND epoch = @epoch AND confirmed_at IS NOT DISTINCT FROM sqlc.narg(confirmed_at)::timestamptz
    AND (forced_at IS NULL OR forced_at < clock_timestamp() - make_interval(secs => @cooldown_seconds::float8)
        OR (forced_at < clock_timestamp() - make_interval(secs => @abandoned_seconds::float8) AND acquired_at < forced_at
            AND (confirmed_at IS NULL OR confirmed_at < forced_at)));

-- name: LeaderLockHeld :one
-- Whether any session holds the leader's lock: what a candidate that lets others go first sees.
SELECT EXISTS (
    SELECT 1 FROM pg_catalog.pg_locks l
    WHERE l.locktype = 'advisory' AND l.granted AND l.objsubid = 1
        AND l.database = (SELECT d.oid FROM pg_catalog.pg_database d WHERE d.datname = current_database())
        AND l.classid = (@lock_key::bigint >> 32)::oid AND l.objid = (@lock_key::bigint & 4294967295)::oid
) AS held;

-- name: ClaimHandover :execrows
-- A leader whose own storage fails marks the handover as a forced takeover is marked, at most
-- once in the cooldown, and only while a standby that reported lately that it is healthy is still
-- there: its lock session, which it keeps while it asks, is connected now (B160).
UPDATE leadership SET forced_at = clock_timestamp(), forced_by = @process::text
WHERE singleton AND epoch = @epoch AND process = @process::text
    AND (forced_at IS NULL OR forced_at < clock_timestamp() - make_interval(secs => @cooldown_seconds::float8))
    AND EXISTS (SELECT 1 FROM server_processes s
        JOIN pg_catalog.pg_stat_activity a
            ON a.application_name = @session_prefix::text || s.process || ':k' AND a.datname = current_database()
        WHERE s.process <> @process::text AND s.state = 'standby' AND s.healthy
            AND s.seen_at > clock_timestamp() - make_interval(secs => @fresh_seconds::float8));

-- name: EndLeaderSession :many
-- Ends the lock session that was observed, only while the row is as it was observed; claimed is
-- false for a holder that never raised the epoch, which is ended by its pid alone.
SELECT pg_terminate_backend(l.pid, 5000) AS terminated
FROM pg_catalog.pg_locks l, leadership s
WHERE l.locktype = 'advisory' AND l.granted AND l.objsubid = 1
    AND l.database = (SELECT d.oid FROM pg_catalog.pg_database d WHERE d.datname = current_database())
    AND l.classid = (@lock_key::bigint >> 32)::oid AND l.objid = (@lock_key::bigint & 4294967295)::oid
    AND l.pid = @holder::int AND s.epoch = @epoch AND s.confirmed_at IS NOT DISTINCT FROM sqlc.narg(confirmed_at)::timestamptz
    AND (NOT @claimed::boolean OR s.forced_by = @process::text)
LIMIT 1;

-- name: GetPromisedGrace :one
SELECT promised_grace_seconds FROM leadership WHERE singleton;

-- name: RaisePromisedGrace :execrows
-- No row is a leader another one replaced (B85).
UPDATE leadership SET promised_grace_seconds = greatest(promised_grace_seconds, @seconds::bigint)
WHERE singleton AND epoch = @epoch;

-- name: SetPromisedGrace :execrows
UPDATE leadership SET promised_grace_seconds = @seconds::bigint WHERE singleton AND epoch = @epoch;

-- name: ViewLeader :one
-- Who leads, as a standby's copies ask (B166): whether somebody but the asker's own lock session
-- holds the lock, whether that is the lock session of the row's process, the row's epoch and process, where that process is reached, and the database's time.
SELECT EXISTS (
    SELECT 1 FROM pg_catalog.pg_locks l JOIN pg_catalog.pg_stat_activity a ON a.pid = l.pid
    WHERE l.locktype = 'advisory' AND l.granted AND l.objsubid = 1
        AND l.database = (SELECT d.oid FROM pg_catalog.pg_database d WHERE d.datname = current_database())
        AND l.classid = (@lock_key::bigint >> 32)::oid AND l.objid = (@lock_key::bigint & 4294967295)::oid
        AND a.application_name <> @own_lock_session::text
) AS held,
    EXISTS (
        SELECT 1 FROM pg_catalog.pg_locks l JOIN pg_catalog.pg_stat_activity a ON a.pid = l.pid
        WHERE l.locktype = 'advisory' AND l.granted AND l.objsubid = 1
            AND l.database = (SELECT d.oid FROM pg_catalog.pg_database d WHERE d.datname = current_database())
            AND l.classid = (@lock_key::bigint >> 32)::oid AND l.objid = (@lock_key::bigint & 4294967295)::oid
            AND a.application_name <> @own_lock_session::text
            AND right(a.application_name, length(s.process) + 3) = ':' || s.process || ':k'
    ) AS held_by_process,
    s.epoch, coalesce(s.process, '')::text AS process, coalesce(p.address, '')::text AS address,
    clock_timestamp()::timestamptz AS now
FROM leadership s LEFT JOIN server_processes p ON p.process = s.process
WHERE s.singleton;

-- name: ListServerPeers :many
-- The other servers that say where they are reached and reported lately.
SELECT process, address FROM server_processes
WHERE process <> @process AND address <> '' AND seen_at > clock_timestamp() - make_interval(secs => @within_seconds::float8)
ORDER BY process
LIMIT 32;

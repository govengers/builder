-- name: ConnectAgent :one
-- An agent's hello (design B82): its row with the hello's session, version, limits and slots,
-- and the generation raised; the connection of that generation is the current one.
-- Only for an active agent key, which the insert locks (FOR SHARE): a revocation either precedes
-- it, and nothing is inserted, or waits for its commit and then reaches the hub's feed.
INSERT INTO agents (key_id, session, version, cpus, memory_bytes, processes, capacity, generation, connected_at)
SELECT k.id, @session, @version, @cpus, @memory_bytes, @processes, @capacity, 1, now()
FROM api_keys k WHERE k.id = @key_id AND k.role = 'agent' AND k.revoked_at IS NULL
FOR SHARE
ON CONFLICT (key_id) DO UPDATE SET
    session = EXCLUDED.session, version = EXCLUDED.version, cpus = EXCLUDED.cpus, memory_bytes = EXCLUDED.memory_bytes,
    processes = EXCLUDED.processes, capacity = EXCLUDED.capacity, generation = agents.generation + 1,
    connected_at = EXCLUDED.connected_at, disconnected_at = NULL, pulling = '{}'
RETURNING generation, forgotten_session, forgotten_at;

-- name: DisconnectAgent :execrows
-- The end of the connection of a generation; a newer one's row stays as it is.
UPDATE agents SET disconnected_at = now(), pulling = '{}'
WHERE key_id = @key_id AND generation = @generation AND disconnected_at IS NULL;

-- name: DrainAgent :execrows
-- A connected agent that drains has no slots any more; its next hello names them anew.
UPDATE agents SET capacity = 0 WHERE key_id = @key_id AND generation = @generation AND capacity > 0;

-- name: ListAgents :many
SELECT a.key_id, k.name, a.session, a.version, a.cpus, a.memory_bytes, a.processes, a.capacity, a.generation,
    a.connected_at, a.disconnected_at, a.forgotten_session, a.forgotten_at, a.pulling
FROM agents a JOIN api_keys k ON k.id = a.key_id
ORDER BY a.connected_at DESC, a.key_id DESC LIMIT 1000;

-- name: ListAbsentAgents :many
-- The agents the fleet expects and does not hold a connection of: those with a key that is not
-- revoked, not forgotten since their last connection and not among connected (builder_agents_absent).
-- One page by key after the key after: the caller reads every page, a cut list would hide an absence.
SELECT a.key_id FROM agents a JOIN api_keys k ON k.id = a.key_id
WHERE k.revoked_at IS NULL AND (a.forgotten_at IS NULL OR a.connected_at > a.forgotten_at)
    AND NOT (a.key_id = ANY(@connected::uuid[])) AND a.key_id > @after::uuid
ORDER BY a.key_id LIMIT @page_size;

-- name: GetAgent :one
SELECT a.key_id, k.name, a.session, a.version, a.cpus, a.memory_bytes, a.processes, a.capacity, a.generation,
    a.connected_at, a.disconnected_at, a.forgotten_session, a.forgotten_at, a.pulling
FROM agents a JOIN api_keys k ON k.id = a.key_id
WHERE a.key_id = @key_id;

-- name: ForgetAgent :execrows
-- An admin declares an agent gone (B85): the session it has now is the forgotten one. The hub
-- decides that the agent has no current connection, under the agent's lock, so none connects
-- meanwhile; a disconnect whose write was lost is written here.
UPDATE agents SET forgotten_session = session, forgotten_at = now(), disconnected_at = coalesce(disconnected_at, now())
WHERE key_id = @key_id;

-- name: ClearForgottenSession :execrows
-- The forgotten session's hello was reconciled (B85): its runs were given up, and the session is
-- an ordinary one from now on. Only the forget the reconciliation answered (its time): a newer
-- forget, of this session or another, stays.
UPDATE agents SET forgotten_session = NULL
WHERE key_id = @key_id AND forgotten_session = @session AND forgotten_at = @forgotten_at;

-- name: ListStaleAgents :many
-- Every agent marked connected but the connections a server holds, each by its key and
-- generation: a disconnect a pause or a stop lost, a process that died (B82). A connection of a
-- later generation than the one kept is listed too: none of this server holds it.
-- At most 1000 (staleAgentsAPass); the hub marks each under the agent's lock and lists again.
SELECT key_id, generation FROM agents
WHERE disconnected_at IS NULL
  AND coalesce((@kept_generations::bigint[])[array_position(@kept_keys::uuid[], key_id)], 0) <> generation
ORDER BY key_id LIMIT 1000;

-- name: SetAgentPulling :execrows
-- What the connection of generation says it pulls (B145); an older connection's word, and one that
-- changes nothing, writes nothing.
UPDATE agents SET pulling = @pulling
WHERE key_id = @key_id AND generation = @generation AND disconnected_at IS NULL AND pulling <> @pulling;

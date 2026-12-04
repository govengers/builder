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
    connected_at = EXCLUDED.connected_at, disconnected_at = NULL
RETURNING generation;

-- name: DisconnectAgent :execrows
-- The end of the connection of a generation; a newer one's row stays as it is.
UPDATE agents SET disconnected_at = now()
WHERE key_id = @key_id AND generation = @generation AND disconnected_at IS NULL;

-- name: ListAgents :many
SELECT a.key_id, k.name, a.session, a.version, a.cpus, a.memory_bytes, a.processes, a.capacity, a.generation,
    a.connected_at, a.disconnected_at
FROM agents a JOIN api_keys k ON k.id = a.key_id
ORDER BY a.connected_at DESC, a.key_id DESC LIMIT 1000;

-- name: DisconnectAgentsBut :many
-- Every agent marked connected but the connections a server holds or is making, each by its key
-- and generation: a disconnect a pause or a stop lost, a process that died (B82). A connection of
-- a later generation than the one kept is marked too: none of this server holds it.
-- At most 1000 a pass (disconnectAgentsAPass); the hub runs passes until one marks fewer.
WITH stale AS (
    SELECT key_id FROM agents
    WHERE disconnected_at IS NULL
      AND coalesce((@kept_generations::bigint[])[array_position(@kept_keys::uuid[], key_id)], 0) <> generation
    ORDER BY key_id LIMIT 1000
    FOR UPDATE
)
UPDATE agents a SET disconnected_at = now()
FROM stale WHERE a.key_id = stale.key_id
RETURNING a.key_id, a.generation;

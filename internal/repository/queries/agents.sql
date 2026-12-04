-- name: ConnectAgent :one
-- An agent's hello (design B82): its row with the hello's session, version, limits and slots,
-- and the generation raised; the connection of that generation is the current one.
INSERT INTO agents (key_id, session, version, cpus, memory_bytes, processes, capacity, generation, connected_at)
VALUES (@key_id, @session, @version, @cpus, @memory_bytes, @processes, @capacity, 1, now())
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

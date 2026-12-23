-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- The payload of a build's or a unit's assignment (B123, B130): what its `assign` carries beside the
-- run's (a build's plan and frozen environment, a unit's binary, directory, flags and timeout), kept
-- so a welcome after a reconnect or a leader's restart delivers it again as it was. NULL for an M3
-- command, whose assign is its run's. Nullable, no default: adding it rewrites nothing. The bound:
-- a plan of at most 2 500 candidates of 256 bytes (B120, units.MaximumCandidates).
ALTER TABLE assignments ADD COLUMN payload jsonb;
ALTER TABLE assignments ADD CONSTRAINT assignments_payload CHECK (octet_length(payload::text) <= 2097152) NOT VALID;

package repository

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository/internal/sqlc"
)

// AgentRepository stores the agents that connected (design B82), each write with its audit row.
type AgentRepository struct {
	transactions transactions
}

// AgentRepositoryOptions are the dependencies of an AgentRepository; both are required.
type AgentRepositoryOptions struct {
	Pool    *pgxpool.Pool
	Auditor Auditor
}

// NewAgentRepository fails without the pool or the auditor.
func NewAgentRepository(options *AgentRepositoryOptions) (*AgentRepository, error) {
	if options == nil {
		return nil, fmt.Errorf("agent repository: options are required")
	}
	created, err := newTransactions(options.Pool, options.Auditor)
	if err != nil {
		return nil, err
	}
	return &AgentRepository{transactions: created}, nil
}

// Connect records an agent's hello and raises its generation, which it answers: the connection
// of that generation is the agent's current one. A key that is no active agent key any more is
// model.ErrNotFound: nothing is written.
func (r *AgentRepository) Connect(ctx context.Context, key uuid.UUID, connection model.AgentConnection) (int64, error) {
	var generation int64
	change := Change{Operation: "connectAgent", Parameters: map[string]any{
		"agent": key, "session": connection.Session, "version": connection.Version, "capacity": connection.Capacity,
	}}
	err := r.transactions.write(ctx, change, func(ctx context.Context, queries *sqlc.Queries) error {
		var err error
		generation, err = queries.ConnectAgent(ctx, sqlc.ConnectAgentParams{
			KeyID: key, Session: connection.Session, Version: connection.Version, Cpus: connection.Limits.CPUs,
			MemoryBytes: connection.Limits.MemoryBytes, Processes: int64(connection.Limits.Processes), Capacity: int64(connection.Capacity),
		})
		return err
	})
	if err != nil {
		return 0, fmt.Errorf("connect agent %s: %w", key, mapError(err))
	}
	return generation, nil
}

// Disconnect records the end of the connection of generation; the end of an older one, which a
// newer hello replaced, changes nothing.
func (r *AgentRepository) Disconnect(ctx context.Context, key uuid.UUID, generation int64) error {
	change := Change{Operation: "disconnectAgent", Parameters: map[string]any{"agent": key, "generation": generation}}
	err := r.transactions.write(ctx, change, func(ctx context.Context, queries *sqlc.Queries) error {
		ended, err := queries.DisconnectAgent(ctx, sqlc.DisconnectAgentParams{KeyID: key, Generation: generation})
		if err == nil && ended == 0 {
			return errNoChange
		}
		return err
	})
	if err != nil {
		return fmt.Errorf("disconnect agent %s: %w", key, mapError(err))
	}
	return nil
}

// DisconnectAllBut marks every agent disconnected that is marked connected, but the agents of
// kept, and answers how many it marked: the disconnects a pause or a stop lost, and the rows of a
// process that died (B82).
func (r *AgentRepository) DisconnectAllBut(ctx context.Context, kept []uuid.UUID) (int, error) {
	var marked int64
	change := Change{Operation: "disconnectAgents", Parameters: map[string]any{"kept": len(kept)}}
	err := r.transactions.write(ctx, change, func(ctx context.Context, queries *sqlc.Queries) error {
		var err error
		marked, err = queries.DisconnectAgentsBut(ctx, kept)
		if err == nil && marked == 0 {
			return errNoChange
		}
		return err
	})
	if err != nil {
		return 0, fmt.Errorf("disconnect the agents without a connection: %w", mapError(err))
	}
	return int(marked), nil
}

// List answers the agents, the most recently connected first, at most 1000.
func (r *AgentRepository) List(ctx context.Context) ([]model.Agent, error) {
	rows, err := sqlc.New(r.transactions.database(ctx)).ListAgents(ctx)
	if err != nil {
		return nil, fmt.Errorf("list agents: %w", mapError(err))
	}
	agents := make([]model.Agent, 0, len(rows))
	for _, row := range rows {
		agents = append(agents, model.Agent{
			KeyID: row.KeyID, Name: row.Name, Session: row.Session, Version: row.Version,
			Limits:   model.AgentLimits{CPUs: row.Cpus, MemoryBytes: row.MemoryBytes, Processes: int(row.Processes)},
			Capacity: int(row.Capacity), Generation: row.Generation, ConnectedAt: row.ConnectedAt, DisconnectedAt: row.DisconnectedAt,
		})
	}
	return agents, nil
}

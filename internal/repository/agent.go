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

// DisconnectAllBut marks every agent disconnected that is marked connected, but the connections
// of kept (key and generation), at most disconnectAgentsAPass, and answers how many it marked and
// whether more may be left: the disconnects a pause or a stop lost, and the rows of a process that
// died (B82). Each marked agent gets its audit row.
func (r *AgentRepository) DisconnectAllBut(ctx context.Context, kept map[uuid.UUID]int64) (marked int, more bool, err error) {
	keys, generations := make([]uuid.UUID, 0, len(kept)), make([]int64, 0, len(kept))
	for key, generation := range kept {
		keys, generations = append(keys, key), append(generations, generation)
	}
	change := Change{Operation: "disconnectAgents", Parameters: map[string]any{"kept": len(kept)}}
	err = r.transactions.write(ctx, change, func(ctx context.Context, queries *sqlc.Queries) error {
		rows, err := queries.DisconnectAgentsBut(ctx, sqlc.DisconnectAgentsButParams{KeptKeys: keys, KeptGenerations: generations})
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			return errNoChange
		}
		for _, row := range rows {
			if err := r.transactions.record(ctx, "disconnectAgent", map[string]any{
				"agent": row.KeyID, "generation": row.Generation, "reason": "no connection of the leader holds it",
			}); err != nil {
				return err
			}
		}
		marked = len(rows)
		return nil
	})
	if err != nil {
		return 0, false, fmt.Errorf("disconnect the agents without a connection: %w", mapError(err))
	}
	return marked, marked == disconnectAgentsAPass, nil
}

// disconnectAgentsAPass is the LIMIT of DisconnectAgentsBut.
const disconnectAgentsAPass = 1000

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

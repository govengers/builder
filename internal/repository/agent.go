package repository

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository/internal/sqlc"
)

// AgentRepository stores the agents that connected (design B82), each write with its audit row.
type AgentRepository struct {
	transactions transactions
	// absentPage is how many absent agents Absent reads at once.
	absentPage int32
}

// absentPage is AgentRepository's page of absent agents.
const absentPage = 1000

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
	return &AgentRepository{transactions: created, absentPage: absentPage}, nil
}

// Connect records an agent's hello and raises its generation, which it answers: the connection
// of that generation is the agent's current one. A key that is no active agent key any more is
// model.ErrNotFound: nothing is written.
func (r *AgentRepository) Connect(ctx context.Context, key uuid.UUID, connection model.AgentConnection) (generation int64, forgotten *time.Time, err error) {
	change := Change{Operation: "connectAgent", Parameters: map[string]any{
		"agent": key, "session": connection.Session, "version": connection.Version, "capacity": connection.Capacity,
	}}
	err = r.transactions.write(ctx, change, func(ctx context.Context, queries *sqlc.Queries) error {
		row, err := queries.ConnectAgent(ctx, sqlc.ConnectAgentParams{
			KeyID: key, Session: connection.Session, Version: connection.Version, Cpus: connection.Limits.CPUs,
			MemoryBytes: connection.Limits.MemoryBytes, Processes: int64(connection.Limits.Processes), Capacity: int64(connection.Capacity),
		})
		generation = row.Generation
		if row.ForgottenSession != nil && *row.ForgottenSession == connection.Session {
			forgotten = row.ForgottenAt
		}
		return err
	})
	if err != nil {
		return 0, nil, fmt.Errorf("connect agent %s: %w", key, mapError(err))
	}
	return generation, forgotten, nil
}

// Forget declares an agent gone (B85, forgetAgent): its session now is the forgotten one, and its
// row disconnected if a lost write left it connected, with its audit row; the caller decided that
// the agent has no current connection. An unknown agent is model.ErrNotFound.
func (r *AgentRepository) Forget(ctx context.Context, key uuid.UUID) (*model.Agent, error) {
	var forgotten *model.Agent
	change := Change{Operation: "forgetAgent", Parameters: map[string]any{"agent": key}}
	err := r.transactions.write(ctx, change, func(ctx context.Context, queries *sqlc.Queries) error {
		if _, err := queries.ForgetAgent(ctx, key); err != nil {
			return err
		}
		row, err := queries.GetAgent(ctx, key)
		if err != nil {
			return err
		}
		forgotten = new(agentOf(sqlc.ListAgentsRow(row)))
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("forget agent %s: %w", key, mapError(err))
	}
	return forgotten, nil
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

// SetPulling records the images the connection of generation says it pulls (B145).
func (r *AgentRepository) SetPulling(ctx context.Context, key uuid.UUID, generation int64, images []string) error {
	change := Change{Operation: "setAgentPulling", Parameters: map[string]any{"agent": key, "generation": generation}}
	err := r.transactions.write(ctx, change, func(ctx context.Context, queries *sqlc.Queries) error {
		written, err := queries.SetAgentPulling(ctx, sqlc.SetAgentPullingParams{KeyID: key, Generation: generation, Pulling: images})
		if err == nil && written == 0 {
			return errNoChange
		}
		return err
	})
	if err != nil {
		return fmt.Errorf("record what agent %s pulls: %w", key, mapError(err))
	}
	return nil
}

// Drain records that the agent of the connection of generation takes no runs any more: its
// capacity is none until its next hello. A replaced connection's changes nothing.
func (r *AgentRepository) Drain(ctx context.Context, key uuid.UUID, generation int64) error {
	change := Change{Operation: "drainAgent", Parameters: map[string]any{"agent": key, "generation": generation}}
	err := r.transactions.write(ctx, change, func(ctx context.Context, queries *sqlc.Queries) error {
		drained, err := queries.DrainAgent(ctx, sqlc.DrainAgentParams{KeyID: key, Generation: generation})
		if err == nil && drained == 0 {
			return errNoChange
		}
		return err
	})
	if err != nil {
		return fmt.Errorf("drain agent %s: %w", key, mapError(err))
	}
	return nil
}

// Stale answers the agents marked connected but the connections of kept (key and generation), at
// most staleAgentsAPass, and whether more may be left: the disconnects a pause or a stop lost, and
// the rows of a process that died (B82).
func (r *AgentRepository) Stale(ctx context.Context, kept map[uuid.UUID]int64) (stale []model.AgentGeneration, more bool, err error) {
	keys, generations := make([]uuid.UUID, 0, len(kept)), make([]int64, 0, len(kept))
	for key, generation := range kept {
		keys, generations = append(keys, key), append(generations, generation)
	}
	rows, err := sqlc.New(r.transactions.database(ctx)).ListStaleAgents(ctx, sqlc.ListStaleAgentsParams{KeptKeys: keys, KeptGenerations: generations})
	if err != nil {
		return nil, false, fmt.Errorf("list the agents without a connection: %w", mapError(err))
	}
	stale = make([]model.AgentGeneration, 0, len(rows))
	for _, row := range rows {
		stale = append(stale, model.AgentGeneration{Key: row.KeyID, Generation: row.Generation})
	}
	return stale, len(rows) == staleAgentsAPass, nil
}

// staleAgentsAPass is the LIMIT of ListStaleAgents.
const staleAgentsAPass = 1000

// List answers the agents, the most recently connected first, at most 1000.
func (r *AgentRepository) List(ctx context.Context) ([]model.Agent, error) {
	rows, err := sqlc.New(r.transactions.database(ctx)).ListAgents(ctx)
	if err != nil {
		return nil, fmt.Errorf("list agents: %w", mapError(err))
	}
	agents := make([]model.Agent, 0, len(rows))
	for _, row := range rows {
		agents = append(agents, agentOf(row))
	}
	return agents, nil
}

// Absent answers the keys of the agents that should be connected and are not among connected:
// not revoked, and not forgotten since their last connection. It reads them page by page, all.
func (r *AgentRepository) Absent(ctx context.Context, connected []uuid.UUID) ([]uuid.UUID, error) {
	queries := sqlc.New(r.transactions.database(ctx))
	// a NULL array would leave out every agent
	asked := sqlc.ListAbsentAgentsParams{Connected: append([]uuid.UUID{}, connected...), PageSize: r.absentPage}
	absent := []uuid.UUID{}
	for {
		page, err := queries.ListAbsentAgents(ctx, asked)
		if err != nil {
			return nil, fmt.Errorf("list the absent agents: %w", mapError(err))
		}
		absent = append(absent, page...)
		if len(page) < int(r.absentPage) {
			return absent, nil
		}
		asked.After = page[len(page)-1]
	}
}

// Reconciled ends the forgotten treatment of the agent's session (B85) for the forget of
// forgottenAt: its forgotten hello's runs were given up, and its later hellos are ordinary ones. A
// newer forget stays.
func (r *AgentRepository) Reconciled(ctx context.Context, key, session uuid.UUID, forgottenAt time.Time) error {
	change := Change{Operation: "reconcileForgottenAgent", Parameters: map[string]any{"agent": key, "session": session, "forgottenAt": forgottenAt}}
	err := r.transactions.write(ctx, change, func(ctx context.Context, queries *sqlc.Queries) error {
		cleared, err := queries.ClearForgottenSession(ctx, sqlc.ClearForgottenSessionParams{KeyID: key, Session: &session, ForgottenAt: &forgottenAt})
		if err == nil && cleared == 0 {
			return errNoChange
		}
		return err
	})
	if err != nil {
		return fmt.Errorf("reconcile the forgotten session of agent %s: %w", key, mapError(err))
	}
	return nil
}

// agentOf is an agent of the record.
func agentOf(row sqlc.ListAgentsRow) model.Agent {
	return model.Agent{
		KeyID: row.KeyID, Name: row.Name, Session: row.Session, Version: row.Version,
		Limits:   model.AgentLimits{CPUs: row.Cpus, MemoryBytes: row.MemoryBytes, Processes: int(row.Processes)},
		Capacity: int(row.Capacity), Generation: row.Generation, ConnectedAt: row.ConnectedAt, DisconnectedAt: row.DisconnectedAt,
		ForgottenSession: row.ForgottenSession, ForgottenAt: row.ForgottenAt, Pulling: row.Pulling,
	}
}

package repository_test

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/secret"
	"github.com/govengers/builder/internal/testapplication"
)

// The reconciliation of the agents keeps exactly the connections it names, each by its key and
// generation: a row of another generation than the kept one is stale, and its disconnect gets its
// audit row (B82).
func TestTheAgentsWithoutAConnectionAreStaleByKeyAndGeneration(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	ctx := asAdmin(t, repositories.Keys)
	issued, err := secret.Generate(secret.PrefixAPIKey)
	require.NoError(t, err)
	key, err := repositories.Keys.Create(ctx, model.NewAPIKey{Name: "agent", Role: model.RoleAgent}, issued.Hash)
	require.NoError(t, err)
	hello := model.AgentConnection{Session: uuid.New(), Version: "1", Capacity: 1, Limits: model.AgentLimits{CPUs: 1, MemoryBytes: 1, Processes: 1}}
	_, _, err = repositories.Agents.Connect(ctx, key.ID, hello)
	require.NoError(t, err)
	second, _, err := repositories.Agents.Connect(ctx, key.ID, hello)
	require.NoError(t, err)
	require.Equal(t, int64(2), second)

	stale, more, err := repositories.Agents.Stale(ctx, map[uuid.UUID]int64{key.ID: second})
	require.NoError(t, err)
	require.Empty(t, stale, "its current generation is kept")
	require.False(t, more)
	stale, more, err = repositories.Agents.Stale(ctx, map[uuid.UUID]int64{key.ID: 1})
	require.NoError(t, err)
	require.Equal(t, []model.AgentGeneration{{Key: key.ID, Generation: second}}, stale, "a later generation than the kept one is no connection of it")
	require.False(t, more, "a list below its limit leaves none")
	require.NoError(t, repositories.Agents.Disconnect(ctx, key.ID, second))
	agents, err := repositories.Agents.List(ctx)
	require.NoError(t, err)
	require.NotNil(t, agents[0].DisconnectedAt)
	var audited int
	require.NoError(t, pool.QueryRow(t.Context(), "SELECT count(*) FROM livewire_audit WHERE mutation = 'disconnectAgent'").Scan(&audited))
	require.Equal(t, 1, audited)
}

// A revoked or another role's key gets no agent row.
func TestOnlyAnActiveAgentKeyConnects(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	ctx := asAdmin(t, repositories.Keys)
	issued, err := secret.Generate(secret.PrefixAPIKey)
	require.NoError(t, err)
	member, err := repositories.Keys.Create(ctx, model.NewAPIKey{Name: "member", Role: model.RoleMember}, issued.Hash)
	require.NoError(t, err)
	hello := model.AgentConnection{Session: uuid.New(), Version: "1", Capacity: 1, Limits: model.AgentLimits{CPUs: 1, MemoryBytes: 1, Processes: 1}}
	_, _, err = repositories.Agents.Connect(ctx, member.ID, hello)
	require.ErrorIs(t, err, model.ErrNotFound)
}

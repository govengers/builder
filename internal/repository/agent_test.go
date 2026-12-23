package repository_test

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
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

// The agents the fleet expects and misses: not one whose key is revoked, and not one forgotten since its last
// connection; one that came back after a forget is expected again.
func TestTheAbsentAgentsAreNeitherConnectedRevokedNorForgotten(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	ctx := asAdmin(t, repositories.Keys)
	hello := model.AgentConnection{Session: uuid.New(), Version: "1", Capacity: 1, Limits: model.AgentLimits{CPUs: 1, MemoryBytes: 1, Processes: 1}}
	connected := func(name string) uuid.UUID {
		issued, err := secret.Generate(secret.PrefixAPIKey)
		require.NoError(t, err)
		key, err := repositories.Keys.Create(ctx, model.NewAPIKey{Name: name, Role: model.RoleAgent}, issued.Hash)
		require.NoError(t, err)
		_, _, err = repositories.Agents.Connect(ctx, key.ID, hello)
		require.NoError(t, err)
		return key.ID
	}
	staying, revoked, forgotten := connected("staying"), connected("revoked"), connected("forgotten")
	repository.SetAbsentPage(repositories.Agents, 1) // every agent is read, whatever the page holds
	known := func() []uuid.UUID {
		keys, err := repositories.Agents.Absent(ctx, nil)
		require.NoError(t, err)
		return keys
	}
	require.ElementsMatch(t, []uuid.UUID{staying, revoked, forgotten}, known())

	_, err := repositories.Keys.Revoke(ctx, revoked, func(model.APIKey, int) error { return nil })
	require.NoError(t, err)
	_, err = repositories.Agents.Forget(ctx, forgotten)
	require.NoError(t, err)
	require.Equal(t, []uuid.UUID{staying}, known())

	_, _, err = repositories.Agents.Connect(ctx, forgotten, hello)
	require.NoError(t, err)
	require.ElementsMatch(t, []uuid.UUID{staying, forgotten}, known())
	missed, err := repositories.Agents.Absent(ctx, []uuid.UUID{staying})
	require.NoError(t, err)
	require.Equal(t, []uuid.UUID{forgotten}, missed)
}

// The end of a forget's treatment clears only that forget: a delayed clear of an earlier forget
// leaves a later forget of the same session (B85).
func TestAnEarlierForgetsClearLeavesALaterForget(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	ctx := asAdmin(t, repositories.Keys)
	issued, err := secret.Generate(secret.PrefixAPIKey)
	require.NoError(t, err)
	key, err := repositories.Keys.Create(ctx, model.NewAPIKey{Name: "agent", Role: model.RoleAgent}, issued.Hash)
	require.NoError(t, err)
	hello := model.AgentConnection{Session: uuid.New(), Version: "1", Capacity: 1, Limits: model.AgentLimits{CPUs: 1, MemoryBytes: 1, Processes: 1}}
	_, _, err = repositories.Agents.Connect(ctx, key.ID, hello)
	require.NoError(t, err)
	first, err := repositories.Agents.Forget(ctx, key.ID)
	require.NoError(t, err)
	_, forgotten, err := repositories.Agents.Connect(ctx, key.ID, hello)
	require.NoError(t, err)
	require.Equal(t, first.ForgottenAt, forgotten, "the hello names the forget it answers")
	second, err := repositories.Agents.Forget(ctx, key.ID) // the same session, forgotten again
	require.NoError(t, err)
	require.NotEqual(t, first.ForgottenAt, second.ForgottenAt)

	require.NoError(t, repositories.Agents.Reconciled(ctx, key.ID, hello.Session, *first.ForgottenAt)) // delayed
	_, forgotten, err = repositories.Agents.Connect(ctx, key.ID, hello)
	require.NoError(t, err)
	require.Equal(t, second.ForgottenAt, forgotten, "the later forget stands")

	require.NoError(t, repositories.Agents.Reconciled(ctx, key.ID, hello.Session, *second.ForgottenAt))
	_, forgotten, err = repositories.Agents.Connect(ctx, key.ID, hello)
	require.NoError(t, err)
	require.Nil(t, forgotten, "an ordinary session once its forget is reconciled")
}

// The agents' runs that ended since a time are read page after page: none is dropped past a
// page, ties of their ends included (B89).
func TestTheAgentsEndedRunsAreReadPastOnePage(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	first := queuedRun(t, repositories)
	_, err := pool.Exec(t.Context(), `
		INSERT INTO runs (project_id, recipe, command, timeout_seconds, kind, image, state, commit_hash, requested_by, queued_at)
		SELECT project_id, recipe, command, timeout_seconds, kind, image, state, commit_hash, requested_by, queued_at
		FROM runs, generate_series(1, 4) WHERE id = $1`, first.ID)
	require.NoError(t, err)
	// Two pairs end at one time each, and one before the window.
	_, err = pool.Exec(t.Context(), `
		UPDATE runs SET state = 'cancelled', agent_id = requested_by, agent_session = gen_random_uuid(), assignment_fence = 1,
		    cancelled_at = now() - make_interval(secs => (row_number % 3) * 10 + CASE WHEN row_number = 5 THEN 300 ELSE 0 END)
		FROM (SELECT id AS numbered, row_number() OVER (ORDER BY id) AS row_number FROM runs) numbering
		WHERE runs.id = numbering.numbered`)
	require.NoError(t, err)

	ended, err := repositories.Runs.EndedOnAgentsSince(t.Context(), time.Now().Add(-time.Minute), 2)
	require.NoError(t, err)
	require.Len(t, ended, 4, "every run of the window, read two at a time")
	require.True(t, slices.IsSortedFunc(ended, func(left, right model.Run) int {
		if order := left.CancelledAt.Compare(*right.CancelledAt); order != 0 {
			return order
		}
		return strings.Compare(left.ID.String(), right.ID.String())
	}))
}

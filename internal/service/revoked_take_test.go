package service_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/apiclient"
)

// An agent's key is revoked while the take of a run for it is being written: the take fails, and
// the run waits for another agent instead of staying with one that is gone (B82).
func TestARunTakenWhileItsAgentsKeyIsRevokedGoesToAnotherAgent(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	keyID, key := application.IssueAgentKey(t, "agent-1")
	_, commit := project(t, application)
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(testapplication.NewHello())
	agent.Capacity(1, 0, 0)
	run := requestRef(t, application, commit)
	requireQueued(t, application, run)

	// the take stops at its read of the run, its agent chosen and its key not yet held
	holding, err := application.Pool.Begin(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { _ = holding.Rollback(context.WithoutCancel(t.Context())) })
	_, err = holding.Exec(t.Context(), "LOCK TABLE run_files IN ACCESS EXCLUSIVE MODE")
	require.NoError(t, err)
	agent.Capacity(1, 1, 0)
	require.Eventually(t, func() bool {
		var waiting int
		err := application.Pool.QueryRow(context.WithoutCancel(t.Context()), "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'").Scan(&waiting)
		return err == nil && waiting > 0
	}, testapplication.AwaitDeadline, 20*time.Millisecond)
	_, err = application.Client(t, testapplication.AdminKey).RevokeKey(t.Context(), apiclient.RevokeKeyParameters{ID: keyID}, nil)
	require.NoError(t, err)
	require.NoError(t, holding.Rollback(t.Context()))

	_, otherKey := application.IssueAgentKey(t, "agent-2")
	other := application.DialAgent(t, testapplication.AgentDial{Key: otherKey})
	other.Hello(testapplication.NewHello())
	other.Capacity(1, 1, 0)
	var assign protocol.Assign
	other.Read(protocol.TypeAssign, &assign)

	require.Equal(t, run, assign.Assignment)
	stored, err := application.Runs.ByID(t.Context(), run)
	require.NoError(t, err)
	require.Equal(t, model.RunStateRunning, stored.State)
	require.NotEqual(t, keyID, *stored.AgentID)
}

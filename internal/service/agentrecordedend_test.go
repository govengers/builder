package service_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
)

// Codex's finding 2 on the marks: another agent names fence 1 while the assignment's write still
// waits on the queued run's row: the write's registration and delivery happen all the same.
func TestAFenceNamedBeforeItsAssignmentIsWrittenRefusesNothing(t *testing.T) {
	t.Parallel()
	for _, viaHello := range []bool{false, true} {
		t.Run(map[bool]string{true: "hello", false: "finished"}[viaHello], func(t *testing.T) {
			t.Parallel()
			app := onAgents(t)
			ownerID, key := app.IssueAgentKey(t, "agent-1")
			otherID, otherKey := app.IssueAgentKey(t, "agent-2")
			owner := app.DialAgent(t, testapplication.AgentDial{Key: key})
			owner.Hello(testapplication.NewHello())
			other := app.DialAgent(t, testapplication.AgentDial{Key: otherKey})
			_, commit := project(t, app)
			id := requestRef(t, app, commit)
			awaitRun(t, app, id, func(r model.Run) bool { return r.State == model.RunStateQueued })
			holder := connect(t, app.Pool.Config().ConnString())
			locking, err := holder.Begin(t.Context())
			require.NoError(t, err)
			defer func() { _ = locking.Rollback(context.WithoutCancel(t.Context())) }()
			_, err = locking.Exec(t.Context(), "SELECT 1 FROM runs WHERE id=$1 FOR UPDATE", id)
			require.NoError(t, err)
			owner.Capacity(2, 1, 0)
			awaitLockWaiter(t, holder)
			hello := testapplication.NewHello()
			if viaHello {
				hello.Holding = []json.RawMessage{json.RawMessage(`{"assignment":"` + id.String() + `","fence":1}`)}
				other.Hello(hello)
				var end protocol.Settled
				other.Read(protocol.TypeSettled, &end)
			} else {
				other.Hello(hello)
				red := 1
				other.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: id, Fence: 1, Outcome: protocol.Outcome{Verdict: "red", ExitCode: &red}})
				app.Events.AwaitFields(t, map[string]string{"name": "run.agent_finish", "run.id": id.String(), "agent.key": otherID.String()})
			}
			require.NoError(t, locking.Rollback(t.Context()))
			r := awaitRun(t, app, id, func(r model.Run) bool { return r.State == model.RunStateRunning })
			require.Equal(t, ownerID, *r.AgentID)
			var assign protocol.Assign
			owner.Read(protocol.TypeAssign, &assign)
			require.Equal(t, int64(1), assign.Fence)
		})
	}
}

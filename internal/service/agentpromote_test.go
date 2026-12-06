package service_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/apiclient"
)

// The leader's settled lets the agent promote a run's upper layers only when the run finished green
// and its requesting key holds cacheWriter now (B94, B95): not for a key without it, not for a red,
// and a repeated finished gets the same answer; a key's writer revoked applies at once.
func TestASettledPromotesOnlyAGreenRunOfACacheWriter(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	_, commit := project(t, application)
	keys, err := application.Keys.List(t.Context())
	require.NoError(t, err)
	requester := keys[len(keys)-1] // the bootstrap admin key, the one requestRef requests with
	require.Equal(t, "bootstrap", requester.Name)
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(testapplication.NewHello())
	agent.Capacity(2, 1, 0)

	settle := func(verdict string) protocol.Settled {
		t.Helper()
		run := requestRef(t, application, commit)
		var assign protocol.Assign
		agent.Read(protocol.TypeAssign, &assign)
		exit := 0
		if verdict == "red" {
			exit = 1
		}
		finished := protocol.Finished{Type: protocol.TypeFinished, Assignment: run, Fence: assign.Fence, Outcome: protocol.Outcome{Verdict: verdict, ExitCode: &exit}}
		agent.Send(finished)
		var settled protocol.Settled
		agent.Read(protocol.TypeSettled, &settled)
		require.Equal(t, run, settled.Assignment)
		agent.Capacity(2, 1, assign.Seq)
		agent.Send(finished) // repeated: the record moved past it, settled again
		var again protocol.Settled
		agent.Read(protocol.TypeSettled, &again)
		require.Equal(t, settled.Promote, again.Promote, "a repeated settled answers the same")
		return settled
	}

	require.False(t, settle("green").Promote, "a key without cacheWriter")
	_, err = application.Keys.SetCacheWriter(t.Context(), requester.ID, true)
	require.NoError(t, err)
	require.True(t, settle("green").Promote, "a green run of a cache writer")
	require.False(t, settle("red").Promote, "a red run")
	cancelled := requestRef(t, application, commit)
	var assign protocol.Assign
	agent.Read(protocol.TypeAssign, &assign)
	_, err = application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: cancelled}, nil)
	require.NoError(t, err)
	var settled protocol.Settled
	agent.Read(protocol.TypeSettled, &settled)
	require.Equal(t, cancelled, settled.Assignment)
	require.False(t, settled.Promote, "a cancel")
	agent.Capacity(2, 1, assign.Seq)
	_, err = application.Keys.SetCacheWriter(t.Context(), requester.ID, false)
	require.NoError(t, err)
	require.False(t, settle("green").Promote, "the writer taken back applies at once")
}

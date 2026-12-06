package service_test

import (
	"encoding/json"
	"strconv"
	"testing"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/service"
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

// A green run of a cache writer that ended while the leader was paused is settled at the resume
// with promote, as the live settled would be (B81, B94).
func TestASettledAfterAPausePromotes(t *testing.T) {
	t.Parallel()
	application, observer, resumes := pausedLeading(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	_, err := observer.Exec(t.Context(), `UPDATE api_keys SET cache_writer = true WHERE name = 'bootstrap'`)
	require.NoError(t, err)
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(testapplication.NewHello())
	agent.Capacity(1, 1, 0)
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	var assign protocol.Assign
	agent.Read(protocol.TypeAssign, &assign)

	terminateLockSession(t, observer, application.Leader)
	awaitLeaderState(t, application.Leader, leadership.StatePaused)
	_, err = observer.Exec(t.Context(), `UPDATE runs SET state = 'finished', verdict = 'green', exit_code = 0, finished_at = now() WHERE id = $1`, run)
	require.NoError(t, err)
	resumes <- struct{}{}
	awaitLeaderState(t, application.Leader, leadership.StateLeading)

	var settled protocol.Settled
	agent.Read(protocol.TypeSettled, &settled)
	require.Equal(t, protocol.Settled{Type: protocol.TypeSettled, Assignment: run, Fence: assign.Fence, State: "finished", Promote: true}, settled)
}

// An agent that comes back holding the outcome of a green run of a cache writer it ran gets its
// settled with promote in its welcome; another agent holding it gets none (B86, B94).
func TestASettledOfAHellosHeldRunPromotesOnlyItsOwnAgent(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	_, otherKey := application.IssueAgentKey(t, "agent-2")
	_, commit := project(t, application)
	keys, err := application.Keys.List(t.Context())
	require.NoError(t, err)
	_, err = application.Keys.SetCacheWriter(t.Context(), keys[len(keys)-1].ID, true)
	require.NoError(t, err)
	hello := testapplication.NewHello()
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(hello)
	agent.Capacity(2, 1, 0)
	run := requestRef(t, application, commit)
	var assign protocol.Assign
	agent.Read(protocol.TypeAssign, &assign)
	exit := 0
	agent.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: run, Fence: assign.Fence, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit}})
	var settled protocol.Settled
	agent.Read(protocol.TypeSettled, &settled)
	require.True(t, settled.Promote)
	require.NoError(t, agent.Connection.Close())

	held := `{"assignment":"` + run.String() + `","fence":` + strconv.FormatInt(assign.Fence, 10) +
		`,"outcome":{"verdict":"green","exitCode":0,"summary":""},"digest":"","logBytes":0,"stages":{}}`
	back := hello
	back.Holding = []json.RawMessage{json.RawMessage(held)}
	again := application.DialAgent(t, testapplication.AgentDial{Key: key})
	again.Hello(back)
	again.Read(protocol.TypeSettled, &settled)
	require.Equal(t, protocol.Settled{Type: protocol.TypeSettled, Assignment: run, Fence: assign.Fence, State: "finished", Promote: true}, settled)

	stranger := testapplication.NewHello()
	stranger.Holding = []json.RawMessage{json.RawMessage(held)}
	other := application.DialAgent(t, testapplication.AgentDial{Key: otherKey})
	other.Hello(stranger)
	other.Read(protocol.TypeSettled, &settled)
	require.Equal(t, run, settled.Assignment)
	require.False(t, settled.Promote, "an agent that never ran it")
}

// The agent dispatch is refused without its CacheWriters: nil must not mean "never promote", silently (B94).
func TestTheAgentDispatchNeedsItsCacheWriters(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, err := service.NewAgentDispatch(&service.AgentDispatchOptions{
		AgentHub: application.Agents, RunService: application.Runs, Logs: application.Execution.Logs, Emitter: application.Events,
		Stages: application.Execution.Executions, Registerer: prometheus.NewRegistry(),
	})
	require.ErrorContains(t, err, "CacheWriters")
}

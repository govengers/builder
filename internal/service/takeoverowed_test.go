package service_test

import (
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/testapplication"
)

// A build whose log is short is not taken into the run's log before its deadline.
func TestAnOwedBuildLogIsNotTakenEarly(t *testing.T) {
	t.Parallel()
	setup := standbyRuled(t, nil)
	setup.endBuild(t, "compile\n", "green", 0)
	application := setup.application
	require.NoError(t, os.Remove(application.Execution.Logs.Path(setup.build.Assignment)))

	err := newUnitLogsWith(t, application, application.Execution.Mender).Settle(t.Context(), setup.run)

	require.Error(t, err)
	journal, err := setup.runs.UnitJournal(t.Context(), setup.run)
	require.NoError(t, err)
	require.False(t, journal.BuildDone)
}

// A paused server sends no `settled`, though the last bytes arrive over the agent's socket.
func TestAPausedServerSettlesNothing(t *testing.T) {
	t.Parallel()
	application, observer, resumes := pausedLeadingWith(t, testapplication.ExecutionOptions{OnAgents: true, AgentStandbys: true})
	assign, key := loggedRun(t, application, "some bytes")
	id := assign.Assignment
	require.Eventually(t, func() bool {
		look, err := application.Execution.Logs.Look(id, 1, uuid.Nil)
		return err == nil && !look.Claimed
	}, 3*time.Second, 10*time.Millisecond)
	require.NoError(t, os.Truncate(application.Execution.Logs.Path(id), 4))
	hello := testapplication.NewHello()
	hello.Holding = []json.RawMessage{holding(assign, 10)}
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(hello)
	var resend protocol.Resend
	agent.Read(protocol.TypeResend, &resend)
	require.Equal(t, int64(4), resend.Offset)
	terminateLockSession(t, observer, application.Leader)
	awaitLeaderState(t, application.Leader, leadership.StatePaused)

	agent.SendLog(protocol.LogBytes{Assignment: id, Fence: assign.Fence, Offset: 4, Data: []byte(" bytes")})
	_, err := agent.Next(time.Second)

	require.ErrorIs(t, err, testapplication.ErrNoFrame)
	resumes <- struct{}{} // the resume closes the connection (B162)
	awaitLeaderState(t, application.Leader, leadership.StateLeading)
	again := application.DialAgent(t, testapplication.AgentDial{Key: key})
	again.Hello(hello)
	var settled protocol.Settled
	again.Read(protocol.TypeSettled, &settled)
	require.Equal(t, id, settled.Assignment)
}

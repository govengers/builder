package service_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/testapplication"
)

// What a resume would have told an agent is not sent once a failed confirmation followed: the
// record may have changed in between, and the agent joins anew after the confirmed one (B162).
func TestASettlementOfAFailedResumeIsNotSent(t *testing.T) {
	t.Parallel()
	var confirmations atomic.Int32
	failed := make(chan struct{})
	application, observer, resumes := pausedLeadingWith(t, testapplication.ExecutionOptions{OnAgents: true, AgentStandbys: true, Confirm: func(context.Context) error {
		if confirmations.Add(1) == 2 {
			close(failed)
			return errors.New("unconfirmed")
		}
		return nil
	}})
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
	select {
	case <-failed:
	case <-time.After(10 * time.Second):
		t.Fatal("no attempt")
	}
	_, err = observer.Exec(t.Context(), `UPDATE runs SET state='running', verdict=NULL, exit_code=NULL, finished_at=NULL WHERE id=$1`, run)
	require.NoError(t, err)
	resumes <- struct{}{}
	awaitLeaderState(t, application.Leader, leadership.StateLeading)
	var state string
	require.NoError(t, observer.QueryRow(t.Context(), "select state from runs where id=$1", run).Scan(&state))
	require.Equal(t, "running", state)

	// the confirmed resume has the agent join anew: no frame of a `settled` comes before the close
	for {
		frame, err := agent.Next(20 * time.Second)
		if err != nil {
			var closed *websocket.CloseError
			require.ErrorAs(t, err, &closed)
			require.Equal(t, protocol.CloseNotLeader, closed.Code)
			return
		}
		require.NotContains(t, string(frame), "settled")
	}
}

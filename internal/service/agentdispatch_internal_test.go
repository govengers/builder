package service

import (
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// A run the record ends while its assignment is being written is marked, and the write that ends
// after it learns so: its assign is never sent (B83).
func TestARunEndedDuringItsAssignmentsWriteIsNeverSent(t *testing.T) {
	t.Parallel()
	key, run := uuid.New(), uuid.New()
	dispatch := &AgentDispatch{
		agents: map[uuid.UUID]*dispatchedAgent{}, running: map[uuid.UUID]assignment{}, writing: map[uuid.UUID]uuid.UUID{run: key},
		inflight: map[uuid.UUID]int{key: 1}, drained: make(chan struct{}), ended: map[uuid.UUID]bool{}, verdicts: map[uuid.UUID]*pendingVerdict{}, endedMeanwhile: map[uuid.UUID]bool{},
	}
	agent := &dispatchedAgent{key: key, pending: 1}
	drained := dispatch.drained

	dispatch.Withdraw(run, model.RunStateCancelled)
	dispatch.mutex.Lock()
	ended := dispatch.written(agent, run)
	dispatch.mutex.Unlock()

	require.True(t, ended, "the write sends no assign")
	require.Empty(t, dispatch.ended, "the mark goes with the write")
	require.Zero(t, dispatch.inflight[key])
	require.Zero(t, agent.pending)
	select {
	case <-drained: // a welcome that waits for the agent's writes goes on
	default:
		t.Fatal("the end of the write was not announced")
	}
}

// brokenConnection fails every send and records its close.
type brokenConnection struct{ code int }

func (*brokenConnection) Send(any) error             { return errors.New("broken pipe") }
func (c *brokenConnection) Close(code int, _ string) { c.code = code }

// An assign that cannot be sent closes the connection, so the agent dials again and its welcome
// delivers the run (B83).
func TestAnAssignThatCannotBeSentClosesTheConnection(t *testing.T) {
	t.Parallel()
	connection := &brokenConnection{}
	agent := &dispatchedAgent{key: uuid.New(), connection: connection, delivered: map[uuid.UUID]bool{}, opened: true}
	dispatch := &AgentDispatch{agents: map[uuid.UUID]*dispatchedAgent{agent.key: agent}}

	dispatch.mutex.Lock()
	seq := dispatch.sendAssign(agent, model.Run{ID: uuid.New(), AssignmentFence: 1})

	require.Equal(t, int64(1), seq)
	require.Equal(t, closeInternalError, connection.code)
}

// recordingConnection records the frames sent to it.
type recordingConnection struct{ frames []any }

func (c *recordingConnection) Send(frame any) error { c.frames = append(c.frames, frame); return nil }
func (*recordingConnection) Close(int, string)      {}

// newDispatchOf is a dispatch with one connected agent whose welcome went out.
func newDispatchOf(connection AgentConnection) (*AgentDispatch, *dispatchedAgent) {
	agent := &dispatchedAgent{key: uuid.New(), connection: connection, delivered: map[uuid.UUID]bool{}, opened: true}
	return &AgentDispatch{
		agents: map[uuid.UUID]*dispatchedAgent{agent.key: agent}, running: map[uuid.UUID]assignment{}, writing: map[uuid.UUID]uuid.UUID{},
		inflight: map[uuid.UUID]int{}, drained: make(chan struct{}), ended: map[uuid.UUID]bool{}, endedMeanwhile: map[uuid.UUID]bool{},
		verdicts: map[uuid.UUID]*pendingVerdict{},
	}, agent
}

// A resume that found an assignment's commit while its write was in flight records the run as the
// agent's but leaves its delivery to the write: the write still sends assign (B81, B83).
func TestAnAssignmentAResumeFoundInFlightIsStillSentByItsWrite(t *testing.T) {
	t.Parallel()
	connection := &recordingConnection{}
	dispatch, agent := newDispatchOf(connection)
	run := model.Run{ID: uuid.New(), AssignmentFence: 1}
	dispatch.writing[run.ID], dispatch.inflight[agent.key], agent.pending = agent.key, 1, 1
	dispatch.running[run.ID] = assignment{agent: agent.key, fence: 1} // the resume's read of the record

	outcome, seq := dispatch.afterWrite(agent, waitingRun{run: run.ID}, &run, nil)

	require.Equal(t, assignSent, outcome)
	require.Equal(t, int64(1), seq)
	require.Len(t, connection.frames, 1)
}

// Frames for a connection wait until its welcome went out, in their order (B82, B83).
func TestNothingIsSentBeforeTheWelcome(t *testing.T) {
	t.Parallel()
	connection := &recordingConnection{}
	agent := &dispatchedAgent{key: uuid.New(), connection: connection, delivered: map[uuid.UUID]bool{}}
	first, second := uuid.New(), uuid.New()

	agent.settle(first, 1, model.RunStateCancelled)
	agent.settle(second, 1, model.RunStateFinished)
	require.Empty(t, connection.frames, "before the welcome")
	agent.open()

	require.Len(t, connection.frames, 2)
	require.Equal(t, first, connection.frames[0].(protocol.Settled).Run)
	require.Equal(t, second, connection.frames[1].(protocol.Settled).Run)
}

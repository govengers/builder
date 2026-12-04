package service

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// A run the record ends while its assignment is being written is marked, and the write that ends
// after it learns so: its assign is never sent (B83).
func TestARunEndedDuringItsAssignmentsWriteIsNeverSent(t *testing.T) {
	t.Parallel()
	key, run := uuid.New(), uuid.New()
	dispatch := &AgentDispatch{
		agents: map[uuid.UUID]*dispatchedAgent{}, running: map[uuid.UUID]assignment{}, writing: map[uuid.UUID]uuid.UUID{run: key},
		inflight: map[uuid.UUID]int{key: 1}, drained: make(chan struct{}), ended: map[uuid.UUID]bool{}, verdicts: map[uuid.UUID]pendingVerdict{},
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

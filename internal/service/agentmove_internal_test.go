package service

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// A follower part goes to another agent only where that one passes files between agents.
func TestAFollowerMovesOnlyToAnAgentThatPassesFiles(t *testing.T) {
	t.Parallel()
	first, other := uuid.New(), &dispatchedAgent{key: uuid.New(), scope: model.NewAgentScope(nil, nil), free: 1}
	dispatch := &AgentDispatch{agents: map[uuid.UUID]*dispatchedAgent{other.key: other}, hub: &AgentHub{pool: &agentPool{}}}
	run := model.Run{ProjectID: uuid.New(), Image: "example.com/sandbox:1"}
	follower := run
	follower.Files.Needs = []string{"build"}

	require.True(t, dispatch.anotherMayTake(first, run))
	require.False(t, dispatch.anotherMayTake(first, follower))
	other.partFiles = true
	require.True(t, dispatch.anotherMayTake(first, follower))
}

// A report proves that its command never started only with a step, no byte of a log and no stage of
// a claimed sandbox, its handoff or its command.
func TestWhatProvesThatACommandNeverStarted(t *testing.T) {
	t.Parallel()
	step := &model.Unprepared{Stage: model.PreparationContainer}
	require.True(t, neverStarted(protocol.Finished{Unprepared: step, Stages: []byte(`{"image":1}`)}))
	for name, finished := range map[string]protocol.Finished{
		"no step":   {},
		"log bytes": {Unprepared: step, LogBytes: 1},
		"a claim":   {Unprepared: step, Stages: []byte(`{"claim":1}`)},
		"a handoff": {Unprepared: step, Stages: []byte(`{"handoff":1}`)},
		"a command": {Unprepared: step, Stages: []byte(`{"command":1}`)},
		"no stages": {Unprepared: step, Stages: []byte(`[`)},
	} {
		require.False(t, neverStarted(finished), name)
	}
}

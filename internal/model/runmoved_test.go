package model_test

import (
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// A command run moves off an agent once, queued again with its assignment given up at a higher
// fence; a run that moved, one of another fence or agent and one that is not running stay.
func TestARunMovesOffItsAgentOnce(t *testing.T) {
	t.Parallel()
	id, agent := uuid.New(), uuid.New()
	running := model.Run{
		ID: id, State: model.RunStateRunning, AgentName: "agent-1",
		Assignment: &model.Assignment{ID: id, Kind: model.AssignmentKindCommand, Agent: agent, Fence: 1, State: model.AssignmentStateAssigned},
	}
	require.True(t, running.MayMove(agent, 1))
	require.False(t, running.MayMove(agent, 2), "another fence")
	require.False(t, running.MayMove(uuid.New(), 1), "another agent")
	unit := running
	other := *running.Assignment
	other.ID, other.Kind = uuid.New(), model.AssignmentKindUnit
	unit.Assignment = &other
	require.False(t, unit.MayMove(agent, 1), "a unit is no command run")

	queued, err := running.MoveOff(model.Moved{Agent: agent, Reason: "no network"}, 1)
	require.NoError(t, err)
	require.Equal(t, model.RunStateQueued, queued.State)
	require.Equal(t, int64(2), queued.Fence())
	require.Equal(t, model.AssignmentStateGivenUp, queued.Assignment.State)
	require.Equal(t, &model.Moved{Agent: agent, Name: "agent-1", Reason: "no network"}, queued.Moved())
	require.Nil(t, running.Moved(), "the run moved is a copy")
	_, err = queued.MoveOff(model.Moved{Agent: agent}, 2)
	require.ErrorIs(t, err, model.ErrConflict, "a queued run is nobody's")

	again := queued
	again.State = model.RunStateRunning
	given := *queued.Assignment
	given.State = model.AssignmentStateAssigned
	again.Assignment = &given
	require.False(t, again.MayMove(agent, 2), "once")
}

// Both agents' reasons fit the summary's bound, however long each is.
func TestBothReasons(t *testing.T) {
	t.Parallel()
	require.Equal(t, "second; first on agent-1: first", model.BothReasons("second", model.Moved{Name: "agent-1", Reason: "first"}))
	long := model.BothReasons(strings.Repeat("s", 600), model.Moved{Name: "agent-1", Reason: strings.Repeat("f", 600)})
	require.Contains(t, long, "; first on agent-1: ffff")
	require.Equal(t, long, model.SummaryLine(long), "it is a summary as it is")
}

// A failure that lies in a project's files or in its directory is not the host's.
func TestHostsFault(t *testing.T) {
	t.Parallel()
	for stage, hosts := range map[model.PreparationStage]bool{
		model.PreparationImage: true, model.PreparationDirectory: true, model.PreparationCache: false, model.PreparationNetwork: true,
		model.PreparationCheckout: true, model.PreparationMismatch: false, model.PreparationInputs: true,
		model.PreparationChangedInput: false, model.PreparationContainer: true,
	} {
		require.Equal(t, hosts, model.Unprepared{Stage: stage}.HostsFault(), stage)
	}
}

// A move raises the fence by two, which takes nothing from the reassignments of a moved image.
func TestAMovedRunKeepsItsReassignmentsOfAMovedImage(t *testing.T) {
	t.Parallel()
	id, agent := uuid.New(), uuid.New()
	run := model.Run{
		ID: id, State: model.RunStateRunning,
		Assignment: &model.Assignment{
			ID: id, Kind: model.AssignmentKindCommand, Agent: agent, Fence: 3, State: model.AssignmentStateAssigned,
			Moved: &model.Moved{Name: "agent-1"},
		},
	}
	for range model.MaximumReassignments {
		next, err := run.ImageMoved(agent, run.Fence(), imageDigest)
		require.NoError(t, err)
		require.Equal(t, model.RunStateRunning, next.State, "at fence %d", run.Fence())
		run = next
	}
	ended, err := run.ImageMoved(agent, run.Fence(), imageDigest)
	require.NoError(t, err)
	require.Equal(t, model.SummaryImagesMoved, ended.Summary)
}

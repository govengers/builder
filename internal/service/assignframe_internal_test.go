package service

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// An assign of a server with standbys says how old the record's assignment is, a run's from its
// start and a unit's from its row, and never a negative age where the database's clock is ahead;
// without standbys it says none.
func TestAnAssignSaysHowOldItsAssignmentIsWhereThereAreStandbys(t *testing.T) {
	t.Parallel()
	started := time.Now().Add(-time.Minute)
	standbys := &AgentDispatch{hub: &AgentHub{standbys: true}}
	alone := &AgentDispatch{hub: &AgentHub{}}
	unit := model.Assignment{Kind: model.AssignmentKindBuild, Payload: []byte(`{}`), AssignedAt: time.Now().Add(-time.Minute)}

	assert.Zero(t, standbys.assignFrame(model.Run{}, 1, 0).AssignedSeconds)
	assert.InDelta(t, 60, standbys.assignFrame(model.Run{StartedAt: &started}, 1, 0).AssignedSeconds, 5)
	assert.Zero(t, alone.assignFrame(model.Run{StartedAt: &started}, 1, 0).AssignedSeconds)
	for dispatch, seconds := range map[*AgentDispatch]float64{standbys: 60, alone: 0} {
		frame, err := dispatch.unitFrame(model.Run{StartedAt: &started}, unit, 1, 0)
		require.NoError(t, err)
		assert.InDelta(t, seconds, frame.AssignedSeconds, 5)
	}
	unit.AssignedAt = time.Now().Add(time.Minute)
	frame, err := standbys.unitFrame(model.Run{}, unit, 1, 0)
	require.NoError(t, err)
	assert.Zero(t, frame.AssignedSeconds)
}

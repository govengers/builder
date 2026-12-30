package service

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// The same of a part that goes last which the agent already runs.
func TestARunningNeededPartThatGoesLastPushesNoOrdinaryRunAway(t *testing.T) {
	t.Parallel()
	dispatch, agent := newDispatchOf(t, &recordingConnection{})
	run := model.Run{ID: uuid.New(), Last: true, Files: model.PartFiles{Prepares: true}, Assignment: &model.Assignment{Session: agent.session}}
	dispatch.commands = map[uuid.UUID]model.Run{run.ID: run}
	dispatch.running[run.ID] = dispatched{agent: agent.key}

	dispatch.mutex.Lock()
	defer dispatch.mutex.Unlock()
	require.Empty(t, dispatch.placesApart())
}

// A run that goes last and may not be taken now does not count as having waited for its image.
func TestARunThatGoesLastWaitsForNoImageOutsideALook(t *testing.T) {
	t.Parallel()
	dispatch, _, reached := newWalk(t, 1)
	run := waitingFor("p", true)

	require.Zero(t, walk(dispatch, reached, nil, run))
	require.False(t, dispatch.queue.waiting[0].waitedForImage)

	dispatch.queue.remove(run.run)
	require.Zero(t, walk(dispatch, reached, freshLook("p"), run))
	require.False(t, dispatch.queue.waiting[0].waitedForImage)
}

package service

import (
	"os"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// An end may leave a unit waiting that a call of the source on its way has not seen: every agent
// with such a call is asked again, not only the one whose assignment ended (B143).
func TestAnEndHasEveryOfferOnItsWayAskedAgain(t *testing.T) {
	t.Parallel()
	dispatch, agent, _ := servingDispatch(t, &recordingConnection{})
	unit := heldUnitOf(agent, uuid.New())
	dispatch.units[unit.ID], dispatch.running[unit.ID] = unit, dispatched{agent: agent.key, fence: 1}
	another := &dispatchedAgent{key: uuid.New(), delivered: deliveries{}}
	dispatch.agents[another.key] = another
	other := &unitOffer{}
	dispatch.offering[another.key] = other
	run := unitsRunOn(agent)
	dispatch.unitRuns[run.ID] = run
	dispatch.source = emptyHanded{}

	dispatch.unitEnded(finishedAt(unit, 1), agent.key, 1)

	require.True(t, other.again)
}

// An end is remembered by its fence: the unit taken again during a read is not dropped for the
// end of the fence before, and what a read from before says of that fence changes nothing.
func TestALowerFenceNeverChangesATakenAgainUnit(t *testing.T) {
	t.Parallel()
	dispatch, agent, _ := servingDispatch(t, &recordingConnection{})
	first := heldUnitOf(agent, uuid.New())
	again := first
	again.Fence = 2
	dispatch.units[first.ID], dispatch.running[first.ID] = first, dispatched{agent: agent.key, fence: 1}
	defer dispatch.beginRead()()
	dispatch.unitEnded(finishedAt(first, 1), agent.key, 1)

	dispatch.mutex.Lock()
	defer dispatch.mutex.Unlock()
	dispatch.takeUnitAssignments([]model.Assignment{first}, nil)
	require.NotContains(t, dispatch.units, first.ID, "ended since the read")
	dispatch.takeUnitAssignments([]model.Assignment{again}, nil)
	require.Equal(t, int64(2), dispatch.units[first.ID].Fence)
	dispatch.takeUnit(first, nil)
	require.Equal(t, int64(2), dispatch.units[first.ID].Fence)
	require.Equal(t, int64(2), dispatch.running[first.ID].fence)
}

// A unit taken again starts its log anew: neither the old fence's copy nor its bytes stay.
func TestAUnitTakenAgainStartsItsLogAnew(t *testing.T) {
	t.Parallel()
	dispatch, agent, _ := servingDispatch(t, &recordingConnection{})
	unit := heldUnitOf(agent, uuid.New())
	dispatch.running[unit.ID] = dispatched{agent: agent.key, fence: 1}
	copier := dispatch.copierOf(agent.key, unit.ID, 1)
	_, err := copier.Append(0, []byte("old"))
	require.NoError(t, err)

	require.NoError(t, dispatch.resetLog(unit.ID))

	require.Zero(t, dispatch.copySize(unit.ID))
	require.Nil(t, dispatch.copierOf(agent.key, unit.ID, 1), "the old fence writes it no more")
	_, err = os.Stat(dispatch.logs.Path(unit.ID))
	require.ErrorIs(t, err, os.ErrNotExist)
}

// finishedAt is the row of unit ended at fence.
func finishedAt(unit model.Assignment, fence int64) model.Assignment {
	unit.Fence, unit.State = fence, model.AssignmentStateFinished
	return unit
}

package service

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// armedDelays records the delays the dispatch arms, by order.
func armedDelays(dispatch *AgentDispatch) *[]time.Duration {
	var delays []time.Duration
	dispatch.afterFunc = func(delay time.Duration, _ func()) func() bool {
		delays = append(delays, delay)
		return func() bool { return true }
	}
	return &delays
}

// heldUnitOf is a unit's assignment of run held by the agent under fence 1.
func heldUnitOf(agent *dispatchedAgent, run uuid.UUID) model.Assignment {
	return model.Assignment{ID: uuid.New(), Run: run, Kind: model.AssignmentKindUnit, Agent: agent.key, Fence: 1, AssignedAt: time.Now(), State: model.AssignmentStateAssigned}
}

// A unit's end settles and forgets it only for the agent and fence the dispatch has (B83): an end
// of another agent or an older fence leaves it held.
func TestAUnitsEndForgetsOnlyItsOwnFence(t *testing.T) {
	t.Parallel()
	connection := &recordingConnection{}
	dispatch, agent := newDispatchOf(t, connection)
	unit := heldUnitOf(agent, uuid.New())
	unit.Fence = 2
	dispatch.units[unit.ID], dispatch.running[unit.ID] = unit, dispatched{agent: agent.key, fence: 2}

	dispatch.unitEnded(unit.ID, agent.key, 1)
	dispatch.unitEnded(unit.ID, uuid.New(), 2)
	require.Contains(t, dispatch.units, unit.ID, "another fence's or agent's end")
	dispatch.unitEnded(unit.ID, agent.key, 2)
	require.NotContains(t, dispatch.units, unit.ID)
	require.NotContains(t, dispatch.running, unit.ID)
}

// A unit that ends while a welcome is prepared is not taken back from the welcome's earlier read
// of the record (B86), like an M3 run that ends then.
func TestAUnitEndedWhileAWelcomeIsPreparedIsNotTakenBack(t *testing.T) {
	t.Parallel()
	dispatch, agent := newDispatchOf(t, &recordingConnection{})
	run := model.Run{ID: uuid.New(), State: model.RunStateRunning, AgentID: &agent.key}
	unit := heldUnitOf(agent, run.ID)
	dispatch.mutex.Lock()
	dispatch.takeUnitAssignments([]model.Assignment{unit}, []model.Run{run})
	dispatch.mutex.Unlock()

	end := dispatch.beginRead() // the welcome's read of the record: the unit is held
	dispatch.unitEnded(unit.ID, agent.key, 1)
	dispatch.redeliver(agent, model.AgentConnection{}, nil, []model.Assignment{unit}, helloActions{})
	end()

	require.NotContains(t, dispatch.units, unit.ID)
	require.NotContains(t, dispatch.running, unit.ID)
	require.Empty(t, dispatch.endedMeanwhile, "cleared once no read is taken up")
}

// A welcome takes the agent's held units as the dispatch's, each with its backstop.
func TestAWelcomeTakesTheAgentsUnits(t *testing.T) {
	t.Parallel()
	dispatch, agent := newDispatchOf(t, &recordingConnection{})
	delays := armedDelays(dispatch)
	run := model.Run{ID: uuid.New(), State: model.RunStateRunning, AgentID: &agent.key, Recipe: model.Recipe{Timeout: time.Hour}}
	unit := heldUnitOf(agent, run.ID)

	dispatch.redeliver(agent, model.AgentConnection{}, nil, []model.Assignment{unit}, helloActions{})

	require.Equal(t, unit, dispatch.units[unit.ID])
	require.Equal(t, dispatched{agent: agent.key, fence: 1}, dispatch.running[unit.ID])
	require.True(t, agent.delivered[unit.ID])
	require.Len(t, *delays, 1, "its give-up, as its run is not among the running")
}

// A held unit whose run is not running any more is given up at once at the take: nothing else
// would end it. One of a running run gets its backstop from its own assignment.
func TestAHeldUnitOfAnEndedRunIsGivenUpAtTheTake(t *testing.T) {
	t.Parallel()
	dispatch, agent := newDispatchOf(t, &recordingConnection{})
	delays := armedDelays(dispatch)
	ended := heldUnitOf(agent, uuid.New())

	dispatch.mutex.Lock()
	dispatch.takeUnitAssignments([]model.Assignment{ended}, nil)
	dispatch.mutex.Unlock()

	require.Equal(t, []time.Duration{0}, *delays)
	require.Contains(t, dispatch.backstops, ended.ID)
}

// A unit taken while its agent is not connected arms the agent's grace (B85): a lost agent's
// units end.
func TestAUnitOfAnAbsentAgentArmsItsGrace(t *testing.T) {
	t.Parallel()
	dispatch, agent := newDispatchOf(t, &recordingConnection{})
	dispatch.hub = &AgentHub{grace: time.Minute, pool: newAgentPool(nil, time.Minute)}
	run := model.Run{ID: uuid.New(), State: model.RunStateRunning, Recipe: model.Recipe{Timeout: time.Hour}}
	absent := heldUnitOf(&dispatchedAgent{key: uuid.New()}, run.ID)
	present := heldUnitOf(agent, run.ID)

	dispatch.mutex.Lock()
	dispatch.takeUnitAssignments([]model.Assignment{absent, present}, []model.Run{run})
	dispatch.mutex.Unlock()

	require.Contains(t, dispatch.graces, absent.Agent)
	require.NotContains(t, dispatch.graces, agent.key)
}

// An ended unit the dispatch still had at a pause is settled from its assignment's row: the record
// has no run of its id (B83, B86).
func TestAUnitEndedInAPauseIsSettledFromItsAssignment(t *testing.T) {
	t.Parallel()
	connection := &recordingConnection{}
	dispatch, agent := newDispatchOf(t, connection)
	dispatch.attemptTimeout = time.Second
	unit := heldUnitOf(agent, uuid.New())
	dispatch.settling[unit.ID] = dispatched{agent: agent.key, fence: 1}
	dispatch.readRun = func(context.Context, uuid.UUID) (*model.Run, error) { return nil, model.ErrNotFound }
	dispatch.readAssignment = func(context.Context, uuid.UUID) (*model.Assignment, error) {
		ended := unit
		ended.State = model.AssignmentStateGivenUp
		return &ended, nil
	}

	require.Empty(t, dispatch.settleEnded(context.Background()))
	require.Equal(t, []any{protocol.Settled{Type: protocol.TypeSettled, Assignment: unit.ID, Fence: 1, State: "finished"}}, connection.frames)
}

// The runs the agents execute are runs: a unit's assignment counts as its run, once.
func TestTheUnitsOfARunExecuteAsTheRun(t *testing.T) {
	t.Parallel()
	dispatch, agent := newDispatchOf(t, &recordingConnection{})
	run := uuid.New()
	for range 2 {
		unit := heldUnitOf(agent, run)
		dispatch.units[unit.ID], dispatch.running[unit.ID] = unit, dispatched{agent: agent.key, fence: 1}
	}
	dispatch.running[run] = dispatched{agent: agent.key}

	require.Equal(t, []uuid.UUID{run}, dispatch.Executing())
}

// A unit that ends while a resume reads the record is not taken back by the resume (B81).
func TestAUnitEndedWhileAResumeReadsIsNotTakenBack(t *testing.T) {
	t.Parallel()
	dispatch, agent := newDispatchOf(t, &recordingConnection{})
	run := model.Run{ID: uuid.New(), State: model.RunStateRunning, AgentID: &agent.key}
	unit := heldUnitOf(agent, run.ID)
	dispatch.mutex.Lock()
	dispatch.takeUnitAssignments([]model.Assignment{unit}, []model.Run{run})
	dispatch.mutex.Unlock()

	end := dispatch.beginRead() // the resume's read: the unit is held
	dispatch.unitEnded(unit.ID, agent.key, 1)
	dispatch.mutex.Lock()
	dispatch.takeUnitAssignments([]model.Assignment{unit}, []model.Run{run})
	dispatch.mutex.Unlock()
	end()

	require.NotContains(t, dispatch.units, unit.ID)
}

// An agent holds the projects of the assignments it owns, a unit's by its run's project, and no
// other (B134).
func TestAnAgentHoldsTheProjectsOfItsAssignments(t *testing.T) {
	t.Parallel()
	project, run, key := uuid.New(), uuid.New(), uuid.New()
	dispatch, _ := newDispatchOf(t, &recordingConnection{})
	armedDelays(dispatch) // no real timer of a unit's backstop
	command := model.Run{ID: uuid.New(), ProjectID: project}
	dispatch.running[command.ID] = dispatched{agent: key, fence: 1}
	dispatch.track(command)

	require.True(t, dispatch.Holds(key, project))
	require.False(t, dispatch.Holds(uuid.New(), project), "another agent")
	require.False(t, dispatch.Holds(key, uuid.New()), "another project")

	delete(dispatch.running, command.ID)
	require.False(t, dispatch.Holds(key, project), "its assignment ended")

	other := uuid.New()
	dispatch.takeUnit(model.Assignment{ID: uuid.New(), Run: run, Agent: key, Fence: 1}, map[uuid.UUID]model.Run{run: {ID: run, ProjectID: other}})
	require.True(t, dispatch.Holds(key, other), "a unit's assignment, by its run")
}

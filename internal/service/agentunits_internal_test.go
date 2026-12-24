package service

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"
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

	dispatch.unitEnded(finishedAt(unit, 1), agent.key, 1)
	dispatch.unitEnded(finishedAt(unit, 2), uuid.New(), 2)
	require.Contains(t, dispatch.units, unit.ID, "another fence's or agent's end")
	dispatch.unitEnded(finishedAt(unit, 2), agent.key, 2)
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
	dispatch.unitEnded(finishedAt(unit, 1), agent.key, 1)
	dispatch.redeliver(agent, model.AgentConnection{Scope: model.NewAgentScope(nil, nil)}, nil, []model.Assignment{unit}, helloActions{})
	end()

	require.NotContains(t, dispatch.units, unit.ID)
	require.NotContains(t, dispatch.running, unit.ID)
	require.Empty(t, dispatch.endedMeanwhile, "cleared once no read is taken up")
}

// A welcome takes the agent's held units as the dispatch's, each with its backstop, and delivers
// again the one its session does not hold.
func TestAWelcomeTakesTheAgentsUnits(t *testing.T) {
	t.Parallel()
	dispatch, agent := newDispatchOf(t, &recordingConnection{})
	delays := armedDelays(dispatch)
	run := model.Run{
		ID: uuid.New(), State: model.RunStateRunning, AgentID: &agent.key,
		Recipe: model.Recipe{Timeout: time.Hour, Units: &model.Units{Timeout: 10 * time.Minute}},
	}
	unit := heldUnitOf(agent, run.ID)
	unit.Payload = json.RawMessage(`{"build":"` + uuid.NewString() + `","binary":{"index":1,"sha256":"` + strings.Repeat("a", 64) + `"},"directory":".","flags":[],"timeoutSeconds":60}`)

	frames := dispatch.redeliver(agent, model.AgentConnection{Scope: model.NewAgentScope(nil, nil)}, []model.Run{run}, []model.Assignment{unit}, helloActions{})

	require.Equal(t, unit, dispatch.units[unit.ID])
	require.Equal(t, dispatched{agent: agent.key, fence: 1}, dispatch.running[unit.ID])
	require.Len(t, frames, 1)
	require.Equal(t, unit.ID, frames[0].Assignment)
	require.True(t, agent.delivered.has(unit.ID, unit.Fence))
	require.Len(t, *delays, 1, "its backstop")
	require.Positive(t, (*delays)[0])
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
	absent := heldUnitOf(&dispatchedAgent{scope: model.NewAgentScope(nil, nil), key: uuid.New()}, run.ID)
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
	dispatch.unitEnded(finishedAt(unit, 1), agent.key, 1)
	dispatch.mutex.Lock()
	dispatch.takeUnitAssignments([]model.Assignment{unit}, []model.Run{run})
	dispatch.mutex.Unlock()
	end()

	require.NotContains(t, dispatch.units, unit.ID)
}

// recordOf drives a resume's reads of the record: the running runs and the held units.
func recordOf(dispatch *AgentDispatch, running func() []model.Run, units func() []model.Assignment) {
	pool := newAgentPool(nil, 0)
	if dispatch.hub != nil {
		pool = dispatch.hub.pool
	}
	dispatch.hub = &AgentHub{grace: time.Minute, checking: map[uuid.UUID]bool{}, checked: make(chan struct{}, 1), pool: pool}
	dispatch.runningRuns = func(context.Context) ([]model.Run, error) { return running(), nil }
	dispatch.heldUnits = func(context.Context) ([]model.Assignment, error) { return units(), nil }
}

// Resumed counts its own read of the record (B81): a unit that ends while it reads is not taken
// back from what it read.
func TestAResumeTakesNoUnitBackThatEndedWhileItRead(t *testing.T) {
	t.Parallel()
	dispatch, agent := newDispatchOf(t, &recordingConnection{})
	run := model.Run{ID: uuid.New(), State: model.RunStateRunning, AgentID: &agent.key, Recipe: model.Recipe{Units: &model.Units{}}}
	unit := heldUnitOf(agent, run.ID)
	dispatch.units[unit.ID], dispatch.running[unit.ID] = unit, dispatched{agent: agent.key, fence: 1}
	recordOf(dispatch, func() []model.Run { return []model.Run{run} }, func() []model.Assignment {
		dispatch.unitEnded(finishedAt(unit, 1), agent.key, 1)
		return []model.Assignment{unit}
	})

	require.Empty(t, dispatch.Resumed(context.Background()))

	require.NotContains(t, dispatch.units, unit.ID)
	require.NotContains(t, dispatch.running, unit.ID)
}

// A units run assigned between a resume's two reads of the record leaves no unit without its run:
// nothing is given up.
func TestARunAssignedWhileTheRecordIsReadKeepsItsUnits(t *testing.T) {
	t.Parallel()
	dispatch, agent := newDispatchOf(t, &recordingConnection{})
	delays := armedDelays(dispatch)
	run := model.Run{ID: uuid.New(), State: model.RunStateRunning, AgentID: &agent.key, Recipe: model.Recipe{Units: &model.Units{}}}
	reads := 0
	assigned := func() bool { reads++; return reads > 1 } // the run is assigned after the first read
	recordOf(dispatch, func() []model.Run {
		if !assigned() {
			return nil
		}
		return []model.Run{run}
	}, func() []model.Assignment {
		if !assigned() {
			return nil
		}
		return []model.Assignment{heldUnitOf(agent, run.ID)}
	})

	require.Empty(t, dispatch.Resumed(context.Background()))

	require.NotContains(t, *delays, time.Duration(0), "no unit given up at once")
}

// A unit the record holds and the dispatch does not is given up as a unit, its assignment alone,
// never as a run (B85).
func TestAGiveUpOfAUnitTheDispatchDoesNotHoldIsTheUnits(t *testing.T) {
	t.Parallel()
	dispatch, agent := newDispatchOf(t, &recordingConnection{})
	dispatch.hub, dispatch.attemptTimeout = &AgentHub{}, time.Second
	dispatch.emitter = wideevent.EmitterFunc(func(*wideevent.Event) {})
	metrics, err := newDispatchMetrics(prometheus.NewRegistry(), "builder")
	require.NoError(t, err)
	dispatch.metrics = metrics
	var given []uuid.UUID
	dispatch.giveUpUnit = func(_ context.Context, id uuid.UUID, _ model.GiveUp, _ func(context.Context, model.Assignment) error) (*model.Assignment, error) {
		given = append(given, id)
		return &model.Assignment{ID: id, Agent: agent.key, Fence: 1, State: model.AssignmentStateGivenUp}, nil
	}
	unit := uuid.New()

	require.True(t, dispatch.giveUp(context.Background(), runEnd{run: unit, agent: agent.key, fence: 1, summary: model.SummaryLostAgent, unit: true}))

	require.Equal(t, []uuid.UUID{unit}, given)
}

// fencedLeader marks the contexts its fence hands out.
type fencedLeader struct{ AgentLeadership }

type fenceMark struct{}

func (fencedLeader) FenceContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithValue(ctx, fenceMark{}, true), func() {}
}

// A released's sandbox is written under the leadership's fence (B81, B90).
func TestAReleasedIsWrittenUnderTheFence(t *testing.T) {
	t.Parallel()
	dispatch, agent := newDispatchOf(t, &recordingConnection{})
	dispatch.hub, dispatch.attemptTimeout = &AgentHub{leader: fencedLeader{}}, time.Second
	fenced := false
	dispatch.recordSandbox = func(ctx context.Context, _, _ uuid.UUID, _ int64, _ string) (bool, error) {
		fenced = ctx.Value(fenceMark{}) != nil
		return true, nil
	}

	require.NoError(t, dispatch.recordRelease(context.Background(), agentReleased{key: agent.key, released: protocol.Released{Assignment: uuid.New(), Fence: 1, Sandbox: "s"}}))

	require.True(t, fenced)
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

// A build and each unit of a units run occupy a slot: each counts for the run's project (B139).
func TestEveryAssignmentOfAUnitsRunCountsForItsProject(t *testing.T) {
	t.Parallel()
	dispatch, agent := newDispatchOf(t, &recordingConnection{})
	run := model.Run{ID: uuid.New(), ProjectID: uuid.New(), State: model.RunStateRunning, AgentID: &agent.key, Recipe: model.Recipe{Units: &model.Units{}}}

	dispatch.mutex.Lock()
	defer dispatch.mutex.Unlock()
	for _, unit := range []model.Assignment{heldUnitOf(agent, run.ID), heldUnitOf(agent, run.ID)} {
		dispatch.takeUnit(unit, map[uuid.UUID]model.Run{run.ID: run})
	}

	require.Equal(t, map[uuid.UUID]int{run.ProjectID: 2}, dispatch.executingByProject())
}

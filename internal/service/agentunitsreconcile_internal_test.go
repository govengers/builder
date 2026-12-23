package service

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// unitPayload is a unit's assignment's payload as its row keeps it.
func unitPayload() json.RawMessage {
	return json.RawMessage(`{"build":"` + uuid.NewString() + `","binary":{"index":1,"sha256":"` + strings.Repeat("a", 64) + `"},"directory":".","flags":[],"timeoutSeconds":60}`)
}

// unitsRunOn is a running units run on the agent.
func unitsRunOn(agent *dispatchedAgent) model.Run {
	return model.Run{ID: uuid.New(), State: model.RunStateRunning, AgentID: &agent.key, ImageDigest: "sha256:known", Recipe: model.Recipe{Units: &model.Units{}}}
}

// A resume sends the unit whose commit's answer was lost in the pause: its agent is connected and
// never got it (B81, B83).
func TestAResumeSendsAUnitItsAgentNeverGot(t *testing.T) {
	t.Parallel()
	connection := &recordingConnection{}
	dispatch, agent := newDispatchOf(t, connection)
	run := unitsRunOn(agent)
	unit := heldUnitOf(agent, run.ID)
	unit.Payload = unitPayload()
	recordOf(dispatch, func() []model.Run { return []model.Run{run} }, func() []model.Assignment { return []model.Assignment{unit} })

	require.Empty(t, dispatch.Resumed(context.Background()))
	require.Empty(t, dispatch.Resumed(context.Background()))

	require.Len(t, connection.frames, 1, "sent once")
	frame, ok := connection.frames[0].(protocol.Assign)
	require.True(t, ok)
	require.Equal(t, unit.ID, frame.Assignment)
}

// A build whose verdict committed just before a pause is settled at the resume, while its run
// runs: its binaries are the server's (B81, B144).
func TestAResumeSettlesTheEndedBuildOfARunningRun(t *testing.T) {
	t.Parallel()
	connection := &recordingConnection{}
	dispatch, agent := newDispatchOf(t, connection)
	dispatch.attemptTimeout = time.Second
	run := unitsRunOn(agent)
	build := heldUnitOf(agent, run.ID)
	build.Kind = model.AssignmentKindBuild
	dispatch.units[build.ID], dispatch.running[build.ID], dispatch.unitRuns[run.ID] = build, dispatched{agent: agent.key, fence: 1}, run
	build.State = model.AssignmentStateFinished
	run.Assignment = &build
	running := []model.Run{run}
	recordOf(dispatch, func() []model.Run { return running }, func() []model.Assignment { return nil })
	dispatch.readRun = func(_ context.Context, id uuid.UUID) (*model.Run, error) {
		if id != run.ID {
			return nil, model.ErrNotFound
		}
		return &model.Run{ID: run.ID, State: model.RunStateFinished}, nil
	}
	dispatch.readAssignment = func(context.Context, uuid.UUID) (*model.Assignment, error) { return &build, nil }

	require.Empty(t, dispatch.Resumed(context.Background()))
	require.Equal(t, []any{protocol.Settled{Type: protocol.TypeSettled, Assignment: build.ID, Fence: 1, State: "finished"}}, connection.frames)
}

// knownRun is what a fake source reads of the run of the units it hands out: the digest they go
// out at.
var knownRun = model.Run{ImageDigest: "sha256:known"}

// twoUnits is a source that hands out two units, once.
type twoUnits struct {
	UnitsSource
	run   uuid.UUID
	calls chan struct{}
}

func (twoUnits) Waiting(context.Context, []uuid.UUID) ([]model.WaitingUnits, error) {
	return []model.WaitingUnits{{Units: 2}}, nil
}

func (s twoUnits) Next(ctx context.Context, _ uuid.UUID, _ map[uuid.UUID]bool, _ map[uuid.UUID]int, create func(context.Context, NewAssignment) (model.Assignment, error)) error {
	s.calls <- struct{}{}
	for range 2 {
		if _, err := create(ctx, NewAssignment{Of: knownRun, Run: s.run, Attempt: 1, Payload: protocol.UnitAssignment{TimeoutSeconds: 60}}); err != nil {
			return err
		}
	}
	return nil
}

// A lost commit answer whose read-back fails too is read again until the record answers: the unit
// is taken and sent without a pause or a reconnect (B83).
func TestAReadBackThatFailsIsTriedAgain(t *testing.T) {
	t.Parallel()
	dispatch, agent := newDispatchOf(t, &recordingConnection{})
	dispatch.attemptTimeout = time.Second
	unit := heldUnitOf(agent, uuid.New())
	reads := 0
	dispatch.readAssignment = func(context.Context, uuid.UUID) (*model.Assignment, error) {
		if reads++; reads == 1 {
			return nil, errors.New("the database is away")
		}
		return &unit, nil
	}

	require.Equal(t, []model.Assignment{unit}, dispatch.committed(context.Background(), []model.Assignment{unit}))
}

// countingConnection hands every frame to sent.
type countingConnection struct{ sent func(frame any) }

func (c countingConnection) Send(frame any) error { c.sent(frame); return nil }
func (countingConnection) Close(int, string)      {}

// A slot the source was offered stays reserved until the assignment that takes it is counted: a
// count of the agent's slots between two sends offers nothing (B84, B123).
func TestACountBetweenTwoSendsOffersNoSlotTwice(t *testing.T) {
	t.Parallel()
	var dispatch *AgentDispatch
	var agent *dispatchedAgent
	free := make(chan int, 2)
	dispatch, agent = newDispatchOf(t, countingConnection{sent: func(any) {
		dispatch.counted(agent.key, 0, protocol.CapacityReport{Runs: 2, Free: 2})
		dispatch.mutex.Lock()
		defer dispatch.mutex.Unlock()
		free <- agent.freeSlots()
	}})
	run := unitsRunOn(agent)
	run.ImageDigest = "sha256:known"
	source := twoUnits{run: run.ID, calls: make(chan struct{}, 8)}
	dispatch.ctx, dispatch.hub, dispatch.attemptTimeout = t.Context(), hubHolding(agent), time.Second
	dispatch.emitter = wideevent.EmitterFunc(func(*wideevent.Event) {})
	dispatch.source, dispatch.unitRuns[run.ID] = source, run
	dispatch.createAssignment = func(_ context.Context, assignment model.Assignment) (*model.Assignment, error) {
		assignment.AssignedAt = time.Now()
		return &assignment, nil
	}
	agent.runs, agent.free = 2, 2

	dispatch.assign()

	require.Equal(t, 0, <-free, "the second unit's slot is still reserved")
	require.Equal(t, 0, <-free)
	require.Len(t, source.calls, 1)
}

// A unit a write made the dispatch's while a resume read the record, which did not show it yet, is
// kept (B81).
func TestAResumeKeepsAUnitTakenWhileItRead(t *testing.T) {
	t.Parallel()
	dispatch, agent := newDispatchOf(t, &recordingConnection{})
	run := unitsRunOn(agent)
	unit := heldUnitOf(agent, run.ID)
	unit.Payload = unitPayload()
	dispatch.unitRuns[run.ID] = run
	recordOf(dispatch, func() []model.Run { return []model.Run{run} }, func() []model.Assignment {
		dispatch.mutex.Lock()
		defer dispatch.mutex.Unlock()
		dispatch.takeUnit(unit, dispatch.unitRuns)
		return nil
	})

	require.Empty(t, dispatch.Resumed(context.Background()))

	require.Contains(t, dispatch.units, unit.ID)
	require.Contains(t, dispatch.backstops, unit.ID)
}

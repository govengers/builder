package service

import (
	"context"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// Every way an assign goes out asks whether the run's files are here (B166): a new assignment, a
// moved image's, a unit's offer, a resume and a welcome. A withheld one takes its slot and goes
// out once, as soon as the run may.
func TestNoAssignGoesOutWhileItsRunsFilesAreNotProven(t *testing.T) {
	t.Parallel()
	writers := []struct {
		name    string
		command bool
		fence   int64
		give    func(fixture *given)
	}{
		{"a run", true, 1, func(fixture *given) { fixture.afterItsWrite(fixture.commandRun(1)) }},
		{"a build", false, 1, func(fixture *given) { fixture.afterItsWrite(fixture.buildRun(1)) }},
		{"a run whose image moved", true, 2, func(fixture *given) { fixture.movedImage(fixture.commandRun(1), fixture.commandRun(2)) }},
		{"a build whose image moved", false, 2, func(fixture *given) { fixture.movedImage(fixture.buildRun(1), fixture.buildRun(2)) }},
		{"a unit", false, 1, func(fixture *given) { fixture.handedOut(uuid.Nil) }},
		{"a unit taken again", false, 2, func(fixture *given) { fixture.handedOut(fixture.id) }},
	}
	for _, writer := range writers {
		t.Run(writer.name, func(t *testing.T) {
			t.Parallel()
			fixture := newGiven(t)
			fixture.id, fixture.run, fixture.fence, fixture.command = uuid.New(), uuid.New(), writer.fence, writer.command
			var proven atomic.Bool
			dispatch := fixture.dispatch
			dispatch.assignable = func(run, _ uuid.UUID) bool {
				owner := fixture.run
				if writer.command {
					owner = fixture.id
				}
				assert.Equal(t, owner, run, "asked for the assignment's run")
				return proven.Load()
			}

			dispatch.mutex.Lock()
			before := fixture.agent.seq
			dispatch.mutex.Unlock()

			writer.give(fixture)
			require.NotContains(t, fixture.sent(), writer.fence, "given")
			dispatch.mutex.Lock()
			assert.Equal(t, before, fixture.agent.seq, "no seq is taken for what is not sent")
			dispatch.mutex.Unlock()
			fixture.resume(t)
			require.NotContains(t, fixture.sent(), writer.fence, "resumed")
			dispatch.mutex.Lock()
			fixture.agent.delivered = deliveries{}
			dispatch.mutex.Unlock()
			frames := dispatch.redeliver(fixture.agent, model.AgentConnection{Scope: model.NewAgentScope(nil, nil), Session: fixture.agent.session}, fixture.running, fixture.units, helloActions{})
			require.Empty(t, frames, "a welcome")
			dispatch.mutex.Lock()
			assert.Equal(t, fixture.agent.free-1, fixture.agent.freeSlots(), "it takes its slot")
			dispatch.mutex.Unlock()

			proven.Store(true)
			dispatch.Reconsider()
			dispatch.Reconsider()

			fixture.assertGiven(t, false)
		})
	}
}

// A held back assignment whose run ends takes its slot no longer.
func TestARunCancelledWhileHeldBackFreesItsSlot(t *testing.T) {
	t.Parallel()
	fixture := newGiven(t)
	fixture.id, fixture.fence, fixture.command = uuid.New(), 1, true
	dispatch := fixture.dispatch
	dispatch.assignable = func(uuid.UUID, uuid.UUID) bool { return false }
	fixture.afterItsWrite(fixture.commandRun(1))
	dispatch.mutex.Lock()
	require.Equal(t, fixture.agent.free-1, fixture.agent.freeSlots())
	dispatch.mutex.Unlock()

	dispatch.Withdraw(model.Run{ID: fixture.id, State: model.RunStateCancelled})

	dispatch.mutex.Lock()
	defer dispatch.mutex.Unlock()
	require.Equal(t, fixture.agent.free, fixture.agent.freeSlots())
}

// A draining agent is not told that it is drained while a run of its is held back: it gets the run
// first, and is told by the look after.
func TestADrainingAgentIsNotDrainedWhileARunIsHeldBack(t *testing.T) {
	t.Parallel()
	fixture := newGiven(t)
	fixture.id, fixture.fence, fixture.command = uuid.New(), 1, true
	var proven atomic.Bool
	dispatch := fixture.dispatch
	dispatch.assignable = func(uuid.UUID, uuid.UUID) bool { return proven.Load() }
	fixture.afterItsWrite(fixture.commandRun(1))
	dispatch.runningOf = func(context.Context, uuid.UUID) ([]model.Run, error) { return slices.Clone(fixture.running), nil }
	dispatch.mutex.Lock()
	fixture.agent.welcomed, fixture.agent.draining = true, true
	writes, pauses := fixture.agent.writes, dispatch.pauses
	dispatch.mutex.Unlock()

	done, err := dispatch.answerDrain(t.Context(), fixture.agent, writes, pauses)

	require.NoError(t, err)
	require.True(t, done, "nothing to look at again before the catch-up's wake")
	require.NotContains(t, fixture.frameTypes(), protocol.TypeDrained)
	require.Empty(t, fixture.sent())

	proven.Store(true)
	dispatch.Reconsider()

	require.Eventually(t, func() bool { return slices.Contains(fixture.frameTypes(), protocol.TypeDrained) }, 10*time.Second, 10*time.Millisecond)
	require.Equal(t, []int64{1}, fixture.sent(), "once, before it")
}

// The last held back run of a draining agent ending, after the look that found it, is looked at
// again: nothing else would tell the agent.
func TestADrainingAgentIsDrainedWhenItsLastHeldBackRunEnds(t *testing.T) {
	t.Parallel()
	fixture := newGiven(t)
	fixture.id, fixture.fence, fixture.command = uuid.New(), 1, true
	dispatch := fixture.dispatch
	dispatch.assignable = func(uuid.UUID, uuid.UUID) bool { return false }
	fixture.afterItsWrite(fixture.commandRun(1))
	var ended atomic.Bool
	dispatch.runningOf = func(context.Context, uuid.UUID) ([]model.Run, error) {
		if ended.Load() {
			return nil, nil
		}
		return slices.Clone(fixture.running), nil
	}
	dispatch.mutex.Lock()
	fixture.agent.welcomed, fixture.agent.draining = true, true
	writes, pauses := fixture.agent.writes, dispatch.pauses
	dispatch.mutex.Unlock()
	done, err := dispatch.answerDrain(t.Context(), fixture.agent, writes, pauses)
	require.NoError(t, err)
	require.True(t, done)

	ended.Store(true)
	dispatch.Withdraw(model.Run{ID: fixture.id, State: model.RunStateCancelled})

	require.Eventually(t, func() bool { return slices.Contains(fixture.frameTypes(), protocol.TypeDrained) }, 10*time.Second, 10*time.Millisecond)
}

// frameTypes are the types of the frames the agent's connection got.
func (fixture *given) frameTypes() []string {
	fixture.agent.sending.Lock()
	defer fixture.agent.sending.Unlock()
	var types []string
	for _, frame := range fixture.connection.frames {
		switch sent := frame.(type) {
		case protocol.Assign:
			types = append(types, sent.Type)
		case protocol.Drained:
			types = append(types, sent.Type)
		}
	}
	return types
}

// An agent that holds a run without proof is told to come again for its project's objects (B166);
// another project's, and another agent's, are served.
func TestAnAgentHoldingAnUnprovenRunIsToldSo(t *testing.T) {
	t.Parallel()
	fixture := newGiven(t)
	fixture.id, fixture.fence, fixture.command = uuid.New(), 1, true
	var proven atomic.Bool
	dispatch := fixture.dispatch
	dispatch.assignable = func(uuid.UUID, uuid.UUID) bool { return proven.Load() }
	fixture.afterItsWrite(fixture.commandRun(1))
	dispatch.mutex.Lock()
	agent, project := dispatch.running[fixture.id].agent, dispatch.tracks[fixture.id].project
	dispatch.mutex.Unlock()

	require.True(t, dispatch.Unproven(agent, project))
	require.False(t, dispatch.Unproven(uuid.New(), project))
	require.False(t, dispatch.Unproven(agent, uuid.New()))
	proven.Store(true)
	require.False(t, dispatch.Unproven(agent, project))
}

// shareSource is a source with units of one project waiting, which counts what it is asked.
type shareSource struct {
	UnitsSource
	project uuid.UUID
	asked   atomic.Int32
}

func (s *shareSource) Waiting(context.Context, []uuid.UUID) ([]model.WaitingUnits, error) {
	return []model.WaitingUnits{{Project: s.project, Units: 1, Since: time.Now().Add(-time.Minute)}}, nil
}

func (s *shareSource) Next(context.Context, uuid.UUID, map[uuid.UUID]bool, map[uuid.UUID]int, func(context.Context, NewAssignment) (model.Assignment, error)) error {
	s.asked.Add(1)
	return nil
}

// An older queued run the catch-up holds back wins no slot in the share: the last one goes to
// another project's waiting unit.
func TestARunHeldBackWinsNoSlotInTheShare(t *testing.T) {
	t.Parallel()
	dispatch, agent, _ := servingDispatch(t, &recordingConnection{})
	agent.runs, agent.free = 1, 1
	run := unitsRunOn(agent)
	run.ProjectID, run.Image, run.ImageDigest = uuid.New(), "example.com/sandbox:1", "sha256:"+strings.Repeat("a", 64)
	other := uuid.New()
	digests := map[string]string{run.Image: run.ImageDigest}
	dispatch.hub.pool.report(agent.key, protocol.Pool{Projects: []protocol.PoolProject{{Project: run.ProjectID, Digests: digests}, {Project: other, Digests: digests}}})
	dispatch.unitRuns[run.ID] = run
	source := &shareSource{project: run.ProjectID}
	dispatch.source = source
	held := uuid.New()
	dispatch.assignable = func(id, _ uuid.UUID) bool { return id != held }
	dispatch.queue.add(waitingRun{run: held, project: other, image: run.Image, queuedAt: time.Now().Add(-2 * time.Minute), offered: time.Now().Add(-time.Minute)})

	dispatch.Reconsider()

	require.Eventually(t, func() bool { return source.asked.Load() > 0 }, 5*time.Second, 5*time.Millisecond)
}

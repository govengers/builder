package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// pullingDispatch is a waitingDispatch whose only agent lost the run's image and pulls it again,
// with a waiting deadline of pullWait from the run's queueing; source records the armed waits' delays.
func pullingDispatch(t *testing.T, pullWait time.Duration) (*AgentDispatch, *dispatchedAgent, *waits) {
	t.Helper()
	dispatch, agent, source := waitingDispatch(t)
	dispatch.afterFunc = func(delay time.Duration, work func()) func() bool {
		source.delays = append(source.delays, delay)
		source.armed = append(source.armed, work)
		return func() bool { return true }
	}
	dispatch.imageWait, dispatch.pullWait = 75*time.Second, pullWait
	for id, run := range dispatch.unitRuns {
		run.QueuedAt = new(time.Now())
		dispatch.unitRuns[id], source.run = run, run
	}
	pulls(dispatch, agent, protocol.PullPulling, 0)
	dispatch.assign()
	return dispatch, agent, source
}

// pulls reports that the agent lacks the image and where its pull of it stands.
func pulls(dispatch *AgentDispatch, agent *dispatchedAgent, state string, failures int) {
	dispatch.hub.pool.report(agent.key, protocol.Pool{Pulls: []protocol.PoolPull{{Image: "", State: state, Failures: failures}}})
}

// runLatest runs the newest armed wait.
func runLatest(source *waits) { source.armed[len(source.armed)-1]() }

// A pull that runs past two deadlines ends nothing, and the agent that has the image then takes
// the run (B145).
func TestAPullPastTwoDeadlinesEndsNoRun(t *testing.T) {
	t.Parallel()
	dispatch, agent, source := pullingDispatch(t, time.Hour)

	runLatest(source)
	runLatest(source)
	runLatest(source)

	require.Len(t, source.armed, 4)
	require.Empty(t, source.ends)

	dispatch.hub.pool.report(agent.key, knownPool())

	require.Equal(t, uuid.Nil, source.fire(t), "served: nothing ends")
	require.Empty(t, dispatch.unserved)
}

// After a failed pull the usual two deadlines judge (B145).
func TestAFailedPullLeavesTheUsualTwoDeadlines(t *testing.T) {
	t.Parallel()
	dispatch, agent, source := pullingDispatch(t, time.Hour)
	runLatest(source)
	pulls(dispatch, agent, protocol.PullRetrying, pullFailuresWaited)

	require.NotEqual(t, uuid.Nil, source.fire(t))
	require.Equal(t, []time.Duration{75 * time.Second, 75 * time.Second}, source.delays[:2])
}

// An agent that goes away in the middle of its pull, or may no longer take the run, stretches
// nothing (B145, B158).
func TestALostPullerStretchesNoWait(t *testing.T) {
	t.Parallel()
	for name, lose := range map[string]func(*AgentDispatch, *dispatchedAgent){
		"gone": func(dispatch *AgentDispatch, agent *dispatchedAgent) {
			delete(dispatch.agents, agent.key)
			dispatch.hub.pool.forget(agent.key)
		},
		"draining": func(_ *AgentDispatch, agent *dispatchedAgent) { agent.draining = true },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dispatch, agent, source := pullingDispatch(t, time.Hour)
			runLatest(source)
			lose(dispatch, agent)

			require.NotEqual(t, uuid.Nil, source.fire(t))
		})
	}
}

// A pull only lengthens: two whole waits come first, also where the pull deadline is nearer, and
// a pull that never ends stops at the pull deadline, with the wait clamped to it (B145).
func TestAPullThatNeverEndsStopsAtThePullDeadline(t *testing.T) {
	t.Parallel()
	dispatch, _, source := pullingDispatch(t, time.Hour)
	queuedAgo := func(age time.Duration) {
		for id, run := range dispatch.unitRuns {
			run.QueuedAt = new(time.Now().Add(-age))
			dispatch.unitRuns[id], source.run = run, run
		}
	}
	queuedAgo(time.Hour - 30*time.Second)

	runLatest(source)

	require.Equal(t, 75*time.Second, source.delays[1], "never shorter than without the pull")

	runLatest(source)

	require.InDelta(t, float64(30*time.Second), float64(source.delays[2]), float64(5*time.Second))
	queuedAgo(time.Hour)

	require.NotEqual(t, uuid.Nil, source.fire(t))
}

// Agents that pull the image by turns, the next one before the last is through, are never seen with
// none of them pulling: they are looked at all at once (B145).
func TestAPullThatMovesToAnotherAgentIsNeverMissed(t *testing.T) {
	t.Parallel()
	dispatch, one, source := pullingDispatch(t, time.Hour)
	other := &dispatchedAgent{scope: model.NewAgentScope(nil, nil), key: uuid.New()}
	dispatch.agents[other.key] = other
	run, hub := dispatch.unitRuns[source.run.ID], dispatch.hub
	report := func(agent *dispatchedAgent, pool protocol.Pool) {
		hub.mutex.Lock()
		defer hub.mutex.Unlock()
		hub.pool.report(agent.key, pool)
	}
	pulling := protocol.Pool{Pulls: []protocol.PoolPull{{Image: run.Image, State: protocol.PullPulling}}}
	ended, moves := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(moves)
		for last, next := one, other; ; last, next = next, last {
			select {
			case <-ended:
				return
			default:
			}
			report(next, pulling)
			report(last, protocol.Pool{})
		}
	}()

	missed := 0
	for range 20_000 {
		if dispatch.pullLeft(run) == 0 {
			missed++
		}
	}
	close(ended)
	<-moves

	require.Zero(t, missed)
}

// Without a waiting deadline a pull stretches nothing (B145).
func TestAPullWithoutAWaitingDeadlineStretchesNothing(t *testing.T) {
	t.Parallel()
	_, _, source := pullingDispatch(t, 0)

	source.expire(t)

	require.NotEqual(t, uuid.Nil, source.fire(t))
}

// An agent that does not take the run's project, or takes no more work, is not eligible however
// it holds the image (B147, B158), and the run's end says which of the two it was.
func TestAnAgentThatTakesNoWorkOfTheProjectServesNoUnitsRun(t *testing.T) {
	t.Parallel()
	for name, narrow := range map[string]struct {
		agent   func(*dispatchedAgent)
		summary func(project string) string
	}{
		"other project": {func(agent *dispatchedAgent) { agent.scope = only("other") }, model.SummaryNoAgentTakes},
		"draining":      {func(agent *dispatchedAgent) { agent.draining = true }, model.SummaryAgentsDraining},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dispatch, agent, source := waitingDispatch(t)
			narrow.agent(agent)

			dispatch.assign()

			require.Len(t, source.armed, 1)
			require.Empty(t, dispatch.takeableRuns(agent.key))
			source.expire(t)
			require.NotEqual(t, uuid.Nil, source.fire(t))
			require.Equal(t, narrow.summary(source.run.Project), source.summary)
		})
	}
}

// An agent without room takes no new work, and takes it again once it says it has room: unlike a
// drain it goes back. A report that says nothing of room means room.
func TestAnAgentWithoutRoomTakesNoNewWork(t *testing.T) {
	t.Parallel()
	dispatch, agent, source := waitingDispatch(t)
	run := source.run
	count := func(free int, noRoom bool) []uuid.UUID {
		dispatch.counted(agent.key, agent.generation, protocol.CapacityReport{Runs: 1, Free: free, NoRoom: noRoom})
		dispatch.mutex.Lock()
		defer dispatch.mutex.Unlock()
		return dispatch.workersOn(run.Project)
	}

	require.Empty(t, count(1, true))
	require.Zero(t, dispatch.agents[agent.key].free, "no free slot, whatever the report says beside it")
	require.Equal(t, []uuid.UUID{agent.key}, count(0, false))
}

// A units run that only missing room keeps from an agent waits as long as that lasts: no deadline
// runs, whether the agent holds the run's image or lost it, which it cannot pull now (B172).
func TestAUnitsRunWaitsForAnAgentWithoutRoom(t *testing.T) {
	t.Parallel()
	for name, reports := range map[string]protocol.Pool{
		"with the image":     knownPool(),
		"without the image":  {},
		"its pull suspended": {Pulls: []protocol.PoolPull{{State: protocol.PullQueued}}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dispatch, agent, source := waitingDispatch(t)
			agent.noRoom = true
			dispatch.hub.pool.report(agent.key, reports)

			dispatch.assign()

			require.Empty(t, source.armed)
			require.Empty(t, dispatch.takeableRuns(agent.key))
		})
	}
}

// An agent that will never take the run keeps it from no deadline by having no room.
func TestOnlyAnAgentThatTakesTheRunKeepsItWaitingForRoom(t *testing.T) {
	t.Parallel()
	for name, narrow := range map[string]struct {
		change  func(*AgentDispatch, *dispatchedAgent, model.Run)
		summary func(project string) string
	}{
		"draining":      {func(_ *AgentDispatch, agent *dispatchedAgent, _ model.Run) { agent.draining = true }, model.SummaryAgentsDraining},
		"other project": {func(_ *AgentDispatch, agent *dispatchedAgent, _ model.Run) { agent.scope = only("other") }, model.SummaryNoAgentTakes},
		"other policy": {func(dispatch *AgentDispatch, _ *dispatchedAgent, run model.Run) {
			run.ExecutionPolicy = "another agent's"
			dispatch.unitRuns[run.ID] = run
		}, func(string) string { return model.SummaryNoAgent }},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dispatch, agent, source := waitingDispatch(t)
			agent.noRoom = true
			narrow.change(dispatch, agent, source.run)
			source.run = dispatch.unitRuns[source.run.ID]

			dispatch.assign()

			require.Len(t, source.armed, 1)
			source.expire(t)
			require.Equal(t, source.run.ID, source.fire(t))
			require.Equal(t, narrow.summary(source.run.Project), source.summary)
		})
	}
}

// An agent that comes back without room takes back a wait that runs already, the last one too: the
// old deadline ends nothing, and once the agent is gone again the run has both its waits (B172).
func TestAnAgentWithoutRoomTakesARunningWaitBack(t *testing.T) {
	t.Parallel()
	dispatch, agent, source := waitingDispatch(t)
	comes, goes := comesAndGoes(dispatch, agent)
	goes()
	source.expire(t)
	last := source.armed[len(source.armed)-1]

	agent.noRoom = true
	comes()
	require.Empty(t, dispatch.unserved)
	goes()
	last()

	require.Empty(t, source.ends)
	require.Len(t, source.armed, 3, "a first wait anew")

	agent.noRoom, dispatch.holding = false, true // nothing is assigned meanwhile
	dispatch.agents[agent.key] = agent
	dispatch.counted(agent.key, agent.generation, protocol.CapacityReport{Runs: 1, NoRoom: true})
	require.Empty(t, dispatch.unserved, "a report does it as well as a hello")
	dispatch.holding = false
	goes()

	source.expire(t)
	require.Equal(t, source.run.ID, source.fire(t))
}

// A report that says both, no room and draining, takes no wait back: the agent takes nothing any
// more (B153).
func TestAReportOfADrainWithoutRoomTakesNoWaitBack(t *testing.T) {
	t.Parallel()
	dispatch, agent, source := waitingDispatch(t)
	comes, goes := comesAndGoes(dispatch, agent)
	goes()
	source.expire(t)
	run := dispatch.unitRuns[source.run.ID]
	run.ImageDigest = "sha256:another" // so the agent serves it neither way
	dispatch.unitRuns[run.ID], source.run = run, run
	comes()

	dispatch.counted(agent.key, agent.generation, protocol.CapacityReport{Runs: 1, NoRoom: true, Draining: true})

	require.Len(t, source.armed, 2)
	require.Equal(t, run.ID, source.fire(t))
}

// The hello alone takes the wait back: the agent may be gone again before it reports or anything is
// assigned (B172).
func TestAHelloWithoutRoomTakesARunningWaitBack(t *testing.T) {
	t.Parallel()
	dispatch, agent, source := waitingDispatch(t)
	gone := errors.New("the record is away")
	dispatch.runningOf = func(context.Context, uuid.UUID) ([]model.Run, error) { return nil, gone }
	_, goes := comesAndGoes(dispatch, agent)
	goes()
	source.expire(t)
	last := source.armed[len(source.armed)-1]

	_, err := dispatch.Connected(t.Context(), agent.key, agent.generation, model.AgentConnection{Scope: model.NewAgentScope(nil, nil), NoRoom: true}, &recordingConnection{})
	require.ErrorIs(t, err, gone, "its welcome fails with the record")
	goes()
	last()

	require.Empty(t, source.ends)
}

// An agent pulls nothing while it has no room, so the time a pull may take counts from when it has
// room again, however long ago the run was queued (B145, B172).
func TestAPullDeadlineCountsFromTheAgentsRoom(t *testing.T) {
	t.Parallel()
	dispatch, agent, source := pullingDispatch(t, time.Hour)
	for id, run := range dispatch.unitRuns {
		run.QueuedAt = new(time.Now().Add(-3 * time.Hour))
		dispatch.unitRuns[id], source.run = run, run
	}
	count := func(noRoom bool) {
		dispatch.counted(agent.key, agent.generation, protocol.CapacityReport{Runs: 1, NoRoom: noRoom})
	}
	count(true)
	require.Empty(t, dispatch.unserved)

	count(false)
	runLatest(source)
	runLatest(source)

	require.Len(t, dispatch.unserved, 1, "the pull goes on")
	require.Empty(t, source.ends)
}
